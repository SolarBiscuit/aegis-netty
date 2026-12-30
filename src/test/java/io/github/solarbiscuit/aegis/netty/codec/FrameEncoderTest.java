package io.github.solarbiscuit.aegis.netty.codec;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.ByteBufAllocator;
import io.netty.buffer.ByteBufUtil;
import io.netty.buffer.UnpooledByteBufAllocator;
import io.netty.channel.ChannelFuture;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelOutboundHandlerAdapter;
import io.netty.channel.ChannelPromise;
import io.netty.channel.embedded.EmbeddedChannel;
import io.netty.handler.codec.EncoderException;
import io.netty.util.IllegalReferenceCountException;
import io.netty.util.ReferenceCountUtil;

class FrameEncoderTest {
    private static final SizeLimits LIMITS = SizeLimits.fixed(3_000_000, 0);

    private final UnpooledByteBufAllocator alloc = Buffers.counting();

    private ByteBuf packet(byte[] data, boolean headroom) {
        ByteBuf buf = this.alloc.ioBuffer();
        return (headroom ? Headroom.reserve(buf) : buf).writeBytes(data);
    }

    @Test
    void theLengthIsInFrontWithAndWithoutHeadroom() {
        EmbeddedChannel channel = Buffers.channel(this.alloc, new FrameEncoder(LIMITS));
        for (int length : new int[] {0, 1, 127, 128, 16_383, 16_384, 2_097_151, 2_097_152, 3_000_000}) {
            byte[] data = Buffers.random(length);
            for (boolean headroom : new boolean[] {true, false}) {
                assertTrue(channel.writeOutbound(packet(data, headroom)));
                assertArrayEquals(Buffers.join(Buffers.varInt(length), data), Buffers.sent(channel), length + " bytes, headroom " + headroom);
            }
        }
        assertFalse(channel.finish());
        Buffers.assertAllReleased(this.alloc);
    }

    @Test
    void withHeadroomThePacketsOwnBufferGoesOut() {
        EmbeddedChannel channel = Buffers.channel(this.alloc, new FrameEncoder(LIMITS));
        ByteBuf packet = packet(Buffers.random(200), true);
        channel.writeOutbound(packet);
        assertSame(packet, channel.readOutbound());
        assertNull(channel.readOutbound(), "one buffer, one write");
        assertTrue(packet.release());
    }

    /** A mod that encodes a packet once and sends it to many players. */
    @Test
    void c3_oneBufferForManyConnections() {
        byte[] data = Buffers.random(500);
        ByteBuf shared = packet(data, true);
        for (int i = 0; i < 3; i++) {
            EmbeddedChannel channel = Buffers.channel(this.alloc, new FrameEncoder(LIMITS));
            channel.writeOutbound(shared.retainedDuplicate());
            assertArrayEquals(Buffers.join(Buffers.varInt(500), data), Buffers.sent(channel));
        }
        assertArrayEquals(data, ByteBufUtil.getBytes(shared));
        assertTrue(shared.release());
        Buffers.assertAllReleased(this.alloc);
    }

    @Test
    void c2_aPacketAboveTheLimitFailsAndIsReleased() {
        EmbeddedChannel channel = Buffers.channel(this.alloc, new FrameEncoder(SizeLimits.fixed(100, 0)));
        ChannelFuture sent = channel.write(packet(Buffers.random(101), true));
        assertTrue(sent.cause() instanceof EncoderException, () -> "" + sent.cause());
        assertTrue(sent.cause().getMessage().contains("101 bytes, the limit is 100"), sent.cause().getMessage());
        assertNull(channel.readOutbound());
        Buffers.assertAllReleased(this.alloc);
        assertTrue(channel.writeOutbound(packet(Buffers.random(100), true)), "the connection goes on");
        channel.finishAndReleaseAll();
        Buffers.assertAllReleased(this.alloc);
    }

    /** In both directions, so that people know what to change. */
    @Test
    void aLimitCanSayWhereItComesFrom() {
        SizeLimits limits = new SizeLimits() {
            @Override
            public int maxFrame(io.netty.channel.Channel channel) {
                return 100;
            }

            @Override
            public int maxPacket(io.netty.channel.Channel channel) {
                return 100;
            }

            @Override
            public String note(io.netty.channel.Channel channel) {
                return " (setting x)";
            }
        };
        EmbeddedChannel channel = Buffers.channel(this.alloc, new FrameEncoder(limits), new FrameDecoder(limits, (ch, offence, detail) -> assertEquals("101 bytes, limit 100 (setting x)", detail)));
        assertEquals("Cannot send a frame of 101 bytes, the limit is 100 (setting x)", channel.write(packet(Buffers.random(101), true)).cause().getMessage());
        RejectedDataException e = assertThrows(RejectedDataException.class, () -> channel.writeInbound(this.alloc.directBuffer().writeByte(101)));
        assertEquals("Bad frame: 101 bytes, limit 100 (setting x)", e.getMessage());
        channel.finishAndReleaseAll();
        Buffers.assertAllReleased(this.alloc);
    }

    @Test
    void c2_noMemoryForTheLengthFailsThePacketAndReleasesIt() {
        EmbeddedChannel channel = Buffers.channel(Buffers.full(), new FrameEncoder(LIMITS));
        ChannelFuture sent = channel.write(packet(Buffers.random(10), false));
        assertTrue(sent.cause() instanceof OutOfMemoryError, () -> "" + sent.cause());
        assertNull(channel.readOutbound());
        Buffers.assertAllReleased(this.alloc);
    }

    /** For example when the encryption behind the encoder has no memory for the few bytes of the length. */
    @Test
    void c2_aPacketNeverGoesOutWithoutItsLength() {
        int[] writes = {0};
        EmbeddedChannel channel = Buffers.channel(this.alloc, new ChannelOutboundHandlerAdapter() {
            @Override
            public void write(ChannelHandlerContext ctx, Object msg, ChannelPromise promise) {
                if (writes[0]++ == 0) {
                    ReferenceCountUtil.release(msg);
                    promise.setFailure(new IllegalStateException("test"));
                } else {
                    ctx.write(msg, promise);
                }
            }
        }, new FrameEncoder(LIMITS));
        ChannelFuture sent = channel.write(packet(Buffers.random(10), false));
        assertTrue(sent.cause() instanceof IllegalStateException, () -> "" + sent.cause());
        assertEquals(1, writes[0]);
        Buffers.assertAllReleased(this.alloc);
    }

    /** The pool of Netty 4.1.142 gives such a buffer to whoever asks next: the encoder, for the length. */
    @Test
    void aReleasedPacketIsNotSent() {
        for (ByteBufAllocator alloc : Buffers.allocators()) {
            EmbeddedChannel channel = Buffers.channel(alloc, new FrameEncoder(LIMITS));
            ByteBuf packet = alloc.ioBuffer().writeBytes(Buffers.random(10));
            packet.release();
            ChannelFuture sent = channel.write(packet);
            assertTrue(sent.cause() instanceof IllegalReferenceCountException, () -> packet + ": " + sent.cause());
            channel.flushOutbound();
            assertNull(channel.readOutbound());
            channel.finish();
        }
    }

    @Test
    void c1_otherMessagesPassThrough() {
        EmbeddedChannel channel = Buffers.channel(this.alloc, new FrameEncoder(LIMITS));
        Object message = new Object();
        channel.writeOutbound(message);
        assertSame(message, channel.readOutbound());
    }

    @Test
    void whatOneSideWritesTheOtherReads() {
        EmbeddedChannel out = Buffers.channel(this.alloc, new FrameEncoder(LIMITS));
        EmbeddedChannel in = Buffers.channel(this.alloc, new FrameDecoder(LIMITS, (c, o, d) -> { }));
        for (int length = 1; length < 40_000; length += 1 + length / 9) {
            out.writeOutbound(packet(Buffers.random(length), length % 2 == 0));
            in.writeInbound(this.alloc.directBuffer().writeBytes(Buffers.sent(out)));
            ByteBuf frame = in.readInbound();
            assertArrayEquals(Buffers.random(length), ByteBufUtil.getBytes(frame));
            frame.release();
        }
        out.finishAndReleaseAll();
        in.finishAndReleaseAll();
        Buffers.assertAllReleased(this.alloc);
    }
}
