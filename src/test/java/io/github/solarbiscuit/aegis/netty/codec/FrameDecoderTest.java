package io.github.solarbiscuit.aegis.netty.codec;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.List;

import org.junit.jupiter.api.Test;

import io.github.solarbiscuit.aegis.netty.guard.Offence;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.ByteBufAllocator;
import io.netty.buffer.ByteBufUtil;
import io.netty.buffer.UnpooledByteBufAllocator;
import io.netty.buffer.UnpooledHeapByteBuf;
import io.netty.channel.Channel;
import io.netty.channel.embedded.EmbeddedChannel;

class FrameDecoderTest {
    private static final SizeLimits TWO_MIB = SizeLimits.fixed((1 << 21) - 1, 1 << 23);

    private final UnpooledByteBufAllocator alloc = Buffers.counting();
    private final List<String> offences = new ArrayList<>();

    private EmbeddedChannel decoder(SizeLimits limits) {
        return Buffers.channel(this.alloc, new FrameDecoder(limits, (channel, offence, detail) -> this.offences.add(offence + ": " + detail)));
    }

    private static ByteBuf direct(ByteBufAllocator alloc, byte[] data, int from, int to) {
        return alloc.directBuffer(Math.max(1, to - from)).writeBytes(data, from, to - from);
    }

    private void receive(EmbeddedChannel channel, byte[] data) {
        channel.writeInbound(direct(this.alloc, data, 0, data.length));
    }

    private static byte[] frame(byte[] data) {
        return Buffers.join(Buffers.varInt(data.length), data);
    }

    private static List<byte[]> received(EmbeddedChannel channel) {
        List<byte[]> out = new ArrayList<>();
        ByteBuf frame;
        while ((frame = channel.readInbound()) != null) {
            out.add(ByteBufUtil.getBytes(frame));
            frame.release();
        }
        return out;
    }

    private void end(EmbeddedChannel channel) {
        channel.finishAndReleaseAll();
        Buffers.assertAllReleased(this.alloc);
    }

    private static void assertFrames(List<byte[]> expected, List<byte[]> actual, String what) {
        assertEquals(expected.size(), actual.size(), what);
        for (int i = 0; i < expected.size(); i++) {
            assertArrayEquals(expected.get(i), actual.get(i), what);
        }
    }

    /** Frames of every length of header, empty ones in between, and lengths with more bytes than necessary. */
    @Test
    void framesCutAtEveryByte() {
        List<byte[]> frames = List.of(Buffers.random(1), Buffers.random(127), Buffers.random(128), Buffers.random(300), Buffers.random(5), Buffers.random(3));
        byte[] stream = Buffers.join(Buffers.bytes(0, 0, 0), frame(frames.get(0)), frame(frames.get(1)), Buffers.bytes(0), frame(frames.get(2)),
                Buffers.bytes(0x80, 0x80, 0x00), frame(frames.get(3)), Buffers.bytes(0x85, 0x80, 0x00), frames.get(4),
                Buffers.bytes(0x83, 0x80, 0x80, 0x80, 0x00), frames.get(5), Buffers.bytes(0, 0));
        for (int cut = 0; cut <= stream.length; cut++) {
            EmbeddedChannel channel = decoder(TWO_MIB);
            channel.writeInbound(direct(this.alloc, stream, 0, cut));
            channel.writeInbound(direct(this.alloc, stream, cut, stream.length));
            assertFrames(frames, received(channel), "cut at " + cut);
            end(channel);
        }
        EmbeddedChannel channel = decoder(TWO_MIB);
        for (int i = 0; i < stream.length; i++) {
            channel.writeInbound(direct(this.alloc, stream, i, i + 1));
        }
        assertFrames(frames, received(channel), "byte by byte");
        end(channel);
        assertEquals(List.of(), this.offences);
    }

    /** Frames are parts of the receive buffer. They have to stay as they are while more data arrives. */
    @Test
    void framesThatAreKeptDoNotChange() {
        for (ByteBufAllocator each : Buffers.allocators()) {
            EmbeddedChannel channel = Buffers.channel(each, new FrameDecoder(TWO_MIB, (c, o, d) -> { }));
            List<byte[]> sent = new ArrayList<>();
            byte[] stream = new byte[0];
            for (int i = 1; i <= 400; i++) {
                sent.add(Buffers.random(i * 7 % 900 + 1));
                stream = Buffers.join(stream, frame(sent.get(i - 1)));
            }
            for (int from = 0; from < stream.length; from += 1000) {
                channel.writeInbound(direct(each, stream, from, Math.min(stream.length, from + 1000)));
            }
            assertFrames(sent, received(channel), each.toString()); // all of them are held until here
            channel.finishAndReleaseAll();
        }
    }

    @Test
    void aFrameIsNotCopied() {
        EmbeddedChannel channel = decoder(TWO_MIB);
        ByteBuf data = this.alloc.directBuffer().writeBytes(frame(Buffers.random(100)));
        channel.writeInbound(data);
        ByteBuf frame = channel.readInbound();
        data.setByte(1, 77);
        assertEquals(77, frame.getByte(0));
        frame.release();
        end(channel);
    }

    @Test
    void aLongRunOfEmptyFramesIsSkippedInOneStep() {
        int[] single = {0};
        ByteBuf data = new UnpooledHeapByteBuf(this.alloc, 1 << 20, 1 << 21) {
            @Override
            public byte getByte(int index) {
                single[0]++;
                return super.getByte(index);
            }
        };
        data.writeZero(1 << 20).writeBytes(frame(Buffers.random(9)));
        EmbeddedChannel channel = decoder(TWO_MIB);
        channel.writeInbound(data);
        assertFrames(List.of(Buffers.random(9)), received(channel), "after a million empty frames");
        assertTrue(single[0] < 20, "a client could keep the thread busy with zeros: looked at " + single[0] + " of them one by one");
        end(channel);
    }

    @Test
    void c5_c6_wrongLengthsAreRefusedBeforeTheDataArrives() {
        refuses(Buffers.bytes(0x80, 0x80, 0x80, 0x80, 0x80), Offence.BAD_FRAME, "a length of more than 5 bytes");
        refuses(Buffers.bytes(0xFF, 0xFF, 0xFF, 0xFF, 0x0F), Offence.BAD_FRAME, "length 4294967295");
        refuses(Buffers.bytes(0x81, 0x80, 0x80, 0x80, 0x10), Offence.BAD_FRAME, "length 4294967297"); // 1, if the top bits are dropped
        refuses(Buffers.varInt(1 << 21), Offence.OVERSIZED_FRAME, "2097152 bytes, limit 2097151");
        refuses(Buffers.varInt(Integer.MAX_VALUE), Offence.OVERSIZED_FRAME, "2147483647 bytes, limit 2097151");
    }

    private void refuses(byte[] start, Offence offence, String detail) {
        this.offences.clear();
        EmbeddedChannel channel = decoder(TWO_MIB);
        byte[] good = Buffers.random(20);
        RejectedDataException e = assertThrows(RejectedDataException.class, () -> receive(channel, Buffers.join(frame(good), start, new byte[] {1, 1, 1, 1})));
        assertSame(offence, e.offence());
        assertTrue(e.getMessage().contains(detail), e.getMessage());
        assertEquals(0, e.getStackTrace().length);
        assertFrames(List.of(good), received(channel), "what came before is still good");
        // Whatever follows, right or wrong, is thrown away.
        receive(channel, frame(good));
        receive(channel, start);
        assertNull(channel.readInbound());
        assertEquals(List.of(offence + ": " + detail), this.offences, "one offence per connection");
        end(channel);
    }

    /** What is left of the buffer would otherwise stay in memory until the connection is closed. */
    @Test
    void c6_theRestIsDroppedAtOnce() {
        ByteBuf data = this.alloc.directBuffer().writeBytes(Buffers.join(Buffers.varInt(-1), new byte[1000]));
        FrameReader reader = new FrameReader(TWO_MIB, (channel, offence, detail) -> assertFalse(data.isReadable(), "before the listener is told"));
        assertThrows(RejectedDataException.class, () -> reader.read(new EmbeddedChannel(), data));
        assertFalse(data.isReadable());
        data.release();
        Buffers.assertAllReleased(this.alloc);
    }

    @Test
    void theLargestFrameIsAccepted() {
        EmbeddedChannel channel = decoder(TWO_MIB);
        byte[] data = Buffers.random((1 << 21) - 1);
        receive(channel, frame(data));
        assertFrames(List.of(data), received(channel), "2 MiB - 1");
        end(channel);
    }

    @Test
    void c10_theLimitMayChangeWhileTheConnectionIsOpen() {
        int[] limit = {10};
        EmbeddedChannel channel = decoder(new SizeLimits() {
            @Override
            public int maxFrame(Channel c) {
                return limit[0];
            }

            @Override
            public int maxPacket(Channel c) {
                throw new AssertionError("not a question for framing");
            }
        });
        receive(channel, frame(Buffers.random(10)));
        limit[0] = 5000;
        receive(channel, frame(Buffers.random(5000)));
        assertEquals(2, received(channel).size());
        limit[0] = 10;
        assertThrows(RejectedDataException.class, () -> receive(channel, frame(Buffers.random(11))));
        end(channel);
    }

    @Test
    void c2_dataAfterTheConnectionClosedIsDropped() {
        FrameReader reader = new FrameReader(TWO_MIB, (channel, offence, detail) -> this.offences.add(detail));
        EmbeddedChannel channel = new EmbeddedChannel();
        ByteBuf data = this.alloc.directBuffer().writeBytes(Buffers.join(frame(Buffers.random(5)), frame(Buffers.random(6)), Buffers.varInt(-1)));
        ByteBuf first = reader.read(channel, data);
        assertEquals(5, first.readableBytes());
        channel.close();
        assertNull(reader.read(channel, data));
        assertFalse(data.isReadable());
        assertEquals(List.of(), this.offences);
        first.release();
        data.release();
        Buffers.assertAllReleased(this.alloc);
    }

    @Test
    void c1_otherMessagesPassThrough() {
        EmbeddedChannel channel = decoder(TWO_MIB);
        Object message = new Object();
        channel.writeInbound(message);
        assertSame(message, channel.readInbound());
        assertFalse(channel.finish());
    }

    @Test
    void limitsCannotBeNegative() {
        assertThrows(IllegalArgumentException.class, () -> SizeLimits.fixed(-1, 0));
        assertThrows(IllegalArgumentException.class, () -> SizeLimits.fixed(0, -1));
        assertEquals(7, SizeLimits.fixed(5, 7).maxPacket(null));
    }
}
