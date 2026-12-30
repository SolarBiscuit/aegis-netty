package io.github.solarbiscuit.aegis.netty.compression;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Random;
import java.util.zip.Deflater;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import io.github.solarbiscuit.aegis.deflate.NativeCounters;
import io.github.solarbiscuit.aegis.netty.codec.Buffers;
import io.github.solarbiscuit.aegis.netty.codec.FrameDecoder;
import io.github.solarbiscuit.aegis.netty.codec.FrameEncoder;
import io.github.solarbiscuit.aegis.netty.codec.RejectedDataException;
import io.github.solarbiscuit.aegis.netty.codec.SizeLimits;
import io.github.solarbiscuit.aegis.netty.guard.Offence;
import io.github.solarbiscuit.aegis.netty.guard.OffenceListener;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.ByteBufAllocator;
import io.netty.buffer.ByteBufUtil;
import io.netty.buffer.Unpooled;
import io.netty.buffer.UnpooledByteBufAllocator;
import io.netty.channel.embedded.EmbeddedChannel;

class CompressionDecoderTest {
    private static final int MAX = 1 << 23;
    private static final SizeLimits LIMITS = SizeLimits.fixed(MAX, MAX);

    private final UnpooledByteBufAllocator alloc = Buffers.counting();
    private final List<Offence> offences = new ArrayList<>();
    private final OffenceListener listener = (channel, offence, detail) -> this.offences.add(offence);

    @AfterEach
    void nothingIsLeft() {
        Buffers.assertAllReleased(this.alloc);
        assertEquals(0, NativeCounters.live());
    }

    private CompressionDecoder decoder() {
        return new CompressionDecoder(LIMITS, this.listener, 256, true);
    }

    private static byte[] zlib(byte[] data, int level) {
        Deflater deflater = new Deflater(level);
        deflater.setInput(data);
        deflater.finish();
        byte[] out = new byte[data.length + data.length / 1000 + 100];
        int size = deflater.deflate(out);
        deflater.end();
        return Arrays.copyOf(out, size);
    }

    private static byte[] frame(int claimed, byte[] rest) {
        return Buffers.join(Buffers.varInt(claimed), rest);
    }

    private static byte[] receive(EmbeddedChannel channel, ByteBuf frame) {
        channel.writeInbound(frame);
        ByteBuf packet = channel.readInbound();
        byte[] bytes = ByteBufUtil.getBytes(packet);
        packet.release();
        return bytes;
    }

    /** One frame on a new connection. */
    private RejectedDataException refused(CompressionDecoder decoder, byte[] frame) {
        this.offences.clear();
        EmbeddedChannel channel = Buffers.channel(this.alloc, decoder);
        RejectedDataException e = assertThrows(RejectedDataException.class, () -> channel.writeInbound(Unpooled.wrappedBuffer(frame)));
        assertEquals(List.of(e.offence()), this.offences);
        assertNull(channel.readInbound());
        channel.finish();
        return e;
    }

    @Test
    void everyKindOfBufferIsDecompressed() {
        for (ByteBufAllocator alloc : Buffers.allocators()) {
            everyKindOfBufferIsDecompressed(alloc, decoder());
            everyKindOfBufferIsDecompressed(alloc, new CompressionDecoder(LIMITS, this.listener, 256, true, false));
        }
    }

    private static void everyKindOfBufferIsDecompressed(ByteBufAllocator alloc, CompressionDecoder decoder) {
        EmbeddedChannel channel = Buffers.channel(alloc, decoder);
        for (int length : new int[] {256, 5000, 70_000, MAX}) {
            byte[] data = CompressionEncoderTest.sample(length);
            byte[] frame = frame(length, zlib(data, 6));
            for (ByteBuf in : CompressionEncoderTest.kinds(alloc, frame)) {
                assertArrayEquals(data, receive(channel, in), () -> length + " bytes from " + in);
                assertEquals(0, in.refCnt());
            }
        }
        channel.finish();
    }

    /** The two directions of a connection share a context only if both may use native code, or neither. */
    @Test
    void nativeCodeCanBeTurnedOffForEachDirection() {
        for (int i = 0; i < 4; i++) {
            boolean sending = (i & 1) == 0;
            boolean receiving = (i & 2) == 0;
            EmbeddedChannel channel = Buffers.channel(this.alloc, new CompressionEncoder(6, 256, sending), new CompressionDecoder(LIMITS, this.listener, 256, true, receiving));
            byte[] data = CompressionEncoderTest.sample(1000);
            channel.writeOutbound(this.alloc.directBuffer().writeBytes(data));
            assertArrayEquals(data, receive(channel, this.alloc.directBuffer().writeBytes(Buffers.sent(channel))));
            assertEquals(sending == receiving ? 1 : 2, NativeCounters.live());
            channel.finish();
        }
    }

    @Test
    void anUncompressedPacketIsPassedOnWithoutACopy() {
        EmbeddedChannel channel = Buffers.channel(this.alloc, decoder());
        for (int length : new int[] {0, 1, 5000}) {
            byte[] data = Buffers.random(length);
            for (ByteBuf in : CompressionEncoderTest.kinds(this.alloc, frame(0, data))) {
                int at = in.readerIndex();
                channel.writeInbound(in);
                ByteBuf packet = channel.readInbound();
                assertArrayEquals(data, ByteBufUtil.getBytes(packet));
                assertEquals(0, packet.readerIndex(), "some code reads from index 0");
                if (length > 0 && !in.isReadOnly()) {
                    in.setByte(at + 1, 42);
                    assertEquals(42, packet.getByte(0), "the same memory");
                }
                assertTrue(packet.release());
                assertEquals(0, in.refCnt());
            }
        }
        assertEquals(0, NativeCounters.live(), "no context needed");
    }

    @Test
    void whatOneSideWritesTheOtherReads() {
        EmbeddedChannel out = Buffers.channel(this.alloc, new FrameEncoder(LIMITS), new CompressionEncoder(6, 256));
        EmbeddedChannel in = Buffers.channel(this.alloc, new FrameDecoder(LIMITS, this.listener), decoder());
        for (int length = 1; length < 400_000; length += 1 + length / 9) {
            byte[] data = CompressionEncoderTest.sample(length);
            out.writeOutbound(this.alloc.directBuffer().writeBytes(data));
            assertArrayEquals(data, receive(in, this.alloc.directBuffer().writeBytes(Buffers.sent(out))));
        }
        out.finish();
        in.finish();
        assertEquals(List.of(), this.offences);
    }

    /** The allocator has no memory at all, so every one of these would fail differently if something was allocated first. */
    @Test
    void c5_wrongSizesAreRefusedBeforeAnythingIsAllocated() {
        byte[] stream = zlib(new byte[1000], 6);
        Object[][] cases = {
                {Offence.BAD_COMPRESSION, Buffers.bytes(0x80)}, // the size does not end
                {Offence.BAD_COMPRESSION, Buffers.bytes(0xFF, 0xFF, 0xFF, 0xFF)},
                {Offence.BAD_COMPRESSION, Buffers.join(Buffers.bytes(0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 1), stream)}, // six bytes
                // The eleventh byte would count as 1024 if the bits went round in circles.
                {Offence.BAD_COMPRESSION, Buffers.join(Buffers.bytes(0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x10), zlib(new byte[1024], 6))},
                {Offence.BAD_COMPRESSION, frame(-1, stream)},
                {Offence.BAD_COMPRESSION, frame(Integer.MIN_VALUE, stream)},
                {Offence.BAD_COMPRESSION, Buffers.join(Buffers.bytes(0x80, 0x80, 0x80, 0x80, 0x10), stream)}, // 2^32: not 0
                {Offence.BAD_COMPRESSION, frame(255, stream)}, // below the threshold
                {Offence.BAD_COMPRESSION, frame(1000, new byte[0])},
                {Offence.BAD_COMPRESSION, frame(1000, new byte[1])},
                {Offence.COMPRESSION_BOMB, frame(MAX + 1, new byte[MAX])},
                {Offence.COMPRESSION_BOMB, frame(Integer.MAX_VALUE, stream)},
                {Offence.COMPRESSION_BOMB, frame(stream.length * 1032 + 1, stream)}, // more than deflate can do
                {Offence.PRESET_DICTIONARY, frame(1000, Buffers.join(Buffers.bytes(0x78, 0xBB), stream))},
        };
        for (Object[] c : cases) {
            this.offences.clear();
            EmbeddedChannel channel = Buffers.channel(Buffers.full(), decoder());
            byte[] bytes = (byte[]) c[1];
            Throwable thrown = null;
            try { // not assertThrows: JUnit stops everything when it sees an OutOfMemoryError
                channel.writeInbound(Unpooled.wrappedBuffer(bytes));
            } catch (Throwable t) {
                thrown = t;
            }
            assertEquals(RejectedDataException.class, thrown == null ? null : thrown.getClass(), "" + c[0]);
            RejectedDataException e = (RejectedDataException) thrown;
            assertEquals(c[0], e.offence(), e.getMessage());
            assertEquals(List.of(c[0]), this.offences);
            assertEquals(0, e.getStackTrace().length);
            channel.finish();
        }
    }

    @Test
    void c5_theLimitIsAskedForEveryPacket() {
        int[] limit = {1000};
        SizeLimits limits = new SizeLimits() {
            @Override
            public int maxFrame(io.netty.channel.Channel channel) {
                return MAX;
            }

            @Override
            public int maxPacket(io.netty.channel.Channel channel) {
                return limit[0];
            }

            @Override
            public String note(io.netty.channel.Channel channel) {
                return " (setting x)";
            }
        };
        EmbeddedChannel channel = Buffers.channel(this.alloc, new CompressionDecoder(limits, this.listener, 256, true));
        assertEquals(1000, receive(channel, Unpooled.wrappedBuffer(frame(1000, zlib(new byte[1000], 6)))).length, "exactly the limit");
        limit[0] = 999;
        RejectedDataException e = assertThrows(RejectedDataException.class, () -> channel.writeInbound(Unpooled.wrappedBuffer(frame(1000, zlib(new byte[1000], 6)))));
        assertEquals("Bad compressed packet: a size of 1000 bytes, limit 999 (setting x)", e.getMessage());
        assertEquals(List.of(Offence.COMPRESSION_BOMB), this.offences);
        channel.finish();
    }

    /** Nothing compresses better than zeros, so the check for impossible sizes must let these through. */
    @Test
    void theBestCompressionThereIsIsAccepted() {
        EmbeddedChannel channel = Buffers.channel(this.alloc, decoder());
        for (int length : new int[] {256, 10_000, 1_000_000, MAX}) {
            byte[] stream = zlib(new byte[length], 9);
            assertArrayEquals(new byte[length], receive(channel, Unpooled.wrappedBuffer(frame(length, stream))), length + " from " + stream.length);
        }
        channel.finish();
    }

    @Test
    void theSizeHasToBeExact() {
        byte[] data = CompressionEncoderTest.sample(1000);
        for (int claimed : new int[] {256, 999, 1001, 5000}) {
            assertEquals(Offence.BAD_COMPRESSION, refused(decoder(), frame(claimed, zlib(data, 6))).offence(), "claimed " + claimed);
        }
    }

    @Test
    void damagedStreamsAreRefused() {
        Random random = new Random(3);
        byte[] data = CompressionEncoderTest.sample(3000);
        byte[] good = frame(data.length, zlib(data, 6));
        for (int i = 0; i < 3000; i++) {
            byte[] bad = good.clone();
            if (i % 3 == 0) {
                bad = Arrays.copyOf(bad, 2 + random.nextInt(bad.length - 2)); // cut off
            } else {
                for (int n = 1 + random.nextInt(3); n > 0; n--) {
                    bad[2 + random.nextInt(bad.length - 2)] ^= (byte) (1 << random.nextInt(8));
                }
            }
            if (Arrays.equals(bad, good)) {
                continue;
            }
            byte[] frame = bad;
            EmbeddedChannel channel = Buffers.channel(this.alloc, decoder());
            try {
                channel.writeInbound(this.alloc.directBuffer().writeBytes(frame));
                // The two bytes in front of the stream have bits that do not matter.
                ByteBuf packet = channel.readInbound();
                assertArrayEquals(data, ByteBufUtil.getBytes(packet), "accepted, so it has to be right");
                packet.release();
            } catch (RejectedDataException e) {
                assertNull(channel.readInbound());
            }
            channel.finish();
        }
        assertTrue(this.offences.size() > 2900, () -> this.offences.size() + " of 3000 refused");
    }

    @Test
    void bytesAfterTheStreamAreARefusalOnlyIfWanted() {
        byte[] data = CompressionEncoderTest.sample(1000);
        byte[] more = Buffers.join(frame(1000, zlib(data, 6)), new byte[] {1});
        CompressionDecoder decoder = decoder();
        EmbeddedChannel channel = Buffers.channel(this.alloc, decoder);
        assertArrayEquals(data, receive(channel, Unpooled.wrappedBuffer(more)), "as in Minecraft");
        decoder.setRefuseTrailingBytes(true);
        assertArrayEquals(data, receive(channel, Unpooled.wrappedBuffer(more, 0, more.length - 1)));
        channel.finish();

        CompressionDecoder strict = decoder();
        strict.setRefuseTrailingBytes(true);
        strict.setThreshold(500, true); // leaves the other setting alone
        assertTrue(refused(strict, more).getMessage().contains("1 bytes after"));
    }

    @Test
    void c6_oneOffencePerConnection() {
        EmbeddedChannel channel = Buffers.channel(this.alloc, decoder());
        byte[] good = frame(1000, zlib(new byte[1000], 6));
        assertThrows(RejectedDataException.class, () -> channel.writeInbound(Unpooled.wrappedBuffer(frame(-1, new byte[5]))));
        for (byte[] next : new byte[][] {frame(-1, new byte[5]), good, frame(0, good)}) {
            ByteBuf in = this.alloc.directBuffer().writeBytes(next);
            assertFalse(channel.writeInbound(in));
            assertEquals(0, in.refCnt());
        }
        assertEquals(1, this.offences.size());
        channel.finish();
    }

    @Test
    void c8_noMemoryIsNobodysFault() {
        EmbeddedChannel channel = Buffers.channel(Buffers.full(), decoder());
        ByteBuf in = this.alloc.directBuffer().writeBytes(frame(1000, zlib(new byte[1000], 6)));
        assertThrows(OutOfMemoryError.class, () -> channel.writeInbound(in));
        assertEquals(0, in.refCnt());
        assertEquals(List.of(), this.offences);
        channel.finish();
    }

    @Test
    void c2_dataAfterTheConnectionClosedIsDropped() {
        boolean[] closed = {false};
        // Closing an EmbeddedChannel for real would also remove the handler.
        EmbeddedChannel channel = new EmbeddedChannel(decoder()) {
            @Override
            public boolean isActive() {
                return !closed[0] && super.isActive();
            }
        };
        closed[0] = true;
        ByteBuf in = this.alloc.directBuffer().writeBytes(frame(0, new byte[100]));
        channel.pipeline().fireChannelRead(in);
        assertNull(channel.readInbound());
        assertEquals(0, in.refCnt());
    }

    @Test
    void c10_theThresholdCanChange() {
        byte[] small = frame(100, zlib(new byte[100], 6));
        CompressionDecoder decoder = decoder();
        EmbeddedChannel channel = Buffers.channel(this.alloc, decoder);
        decoder.setThreshold(100, true);
        assertEquals(100, receive(channel, Unpooled.wrappedBuffer(small)).length, "exactly the threshold");
        decoder.setThreshold(256, false);
        assertEquals(100, receive(channel, Unpooled.wrappedBuffer(small)).length, "not checked, as on a client");
        decoder.setThreshold(256, true);
        assertThrows(RejectedDataException.class, () -> channel.writeInbound(Unpooled.wrappedBuffer(small)));
        channel.finish();
        assertThrows(IllegalArgumentException.class, () -> decoder.setThreshold(-1, true));
        assertThrows(IllegalArgumentException.class, () -> new CompressionDecoder(LIMITS, this.listener, -1, true));
    }

    @Test
    void c1_otherMessagesPassThrough() {
        EmbeddedChannel channel = Buffers.channel(this.alloc, decoder());
        Object message = new Object();
        channel.writeInbound(message);
        assertSame(message, channel.readInbound());
    }
}
