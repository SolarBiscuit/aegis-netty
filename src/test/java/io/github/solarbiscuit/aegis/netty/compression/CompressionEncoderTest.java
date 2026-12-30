package io.github.solarbiscuit.aegis.netty.compression;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.zip.Inflater;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import io.github.solarbiscuit.aegis.deflate.Deflate;
import io.github.solarbiscuit.aegis.deflate.DeflateContext;
import io.github.solarbiscuit.aegis.deflate.NativeCounters;
import io.github.solarbiscuit.aegis.netty.codec.Buffers;
import io.github.solarbiscuit.aegis.netty.codec.Headroom;
import io.github.solarbiscuit.aegis.netty.codec.VarInts;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.ByteBufAllocator;
import io.netty.buffer.ByteBufUtil;
import io.netty.buffer.Unpooled;
import io.netty.buffer.UnpooledByteBufAllocator;
import io.netty.buffer.UnpooledHeapByteBuf;
import io.netty.channel.ChannelFuture;
import io.netty.channel.embedded.EmbeddedChannel;
import io.netty.util.IllegalReferenceCountException;

class CompressionEncoderTest {
    private final UnpooledByteBufAllocator alloc = Buffers.counting();

    @AfterEach
    void nothingIsLeft() {
        Buffers.assertAllReleased(this.alloc);
        assertEquals(0, NativeCounters.live());
    }

    /** The same data in every kind of buffer that a mod could send. Released by whoever gets them. */
    static List<ByteBuf> kinds(ByteBufAllocator alloc, byte[] data) {
        int half = data.length / 2;
        List<ByteBuf> all = new ArrayList<>();
        all.add(alloc.directBuffer().writeBytes(data));
        all.add(alloc.heapBuffer().writeBytes(data));
        all.add(Headroom.reserve(alloc.directBuffer(data.length + Headroom.BYTES)).writeBytes(data));
        all.add(alloc.directBuffer().writeBytes(new byte[7]).writeBytes(data).skipBytes(7));
        all.add(alloc.heapBuffer().writeBytes(new byte[7]).writeBytes(data).skipBytes(7));
        all.add(alloc.directBuffer().writeBytes(data).asReadOnly());
        all.add(alloc.heapBuffer().writeBytes(data).asReadOnly());
        all.add(alloc.directBuffer().writeZero(3).writeBytes(data).writeZero(3).slice(3, data.length));
        all.add(alloc.heapBuffer().writeZero(3).writeBytes(data).writeZero(3).slice(3, data.length));
        all.add(Unpooled.wrappedBuffer(data.clone()));
        all.add(Unpooled.wrappedBuffer(java.nio.ByteBuffer.wrap(data.clone()).asReadOnlyBuffer()));
        all.add(alloc.compositeBuffer().addComponent(true, alloc.directBuffer().writeBytes(data)));
        all.add(alloc.compositeBuffer().addComponent(true, alloc.directBuffer().writeBytes(data, 0, half))
                .addComponent(true, alloc.heapBuffer().writeBytes(data, half, data.length - half)));
        return all;
    }

    static byte[] sample(int length) {
        byte[] data = Buffers.random(length);
        for (int i = 0; i < length; i++) {
            data[i] = i % 7 < 4 ? (byte) (i / 50) : data[i]; // compressible, but not trivially
        }
        return data;
    }

    /** The receiving side as the protocol describes it, with the JDK alone. */
    static byte[] unpack(byte[] frame) throws Exception {
        ByteBuf in = Unpooled.wrappedBuffer(frame);
        int size = VarInts.read(in);
        if (size == 0) {
            return ByteBufUtil.getBytes(in);
        }
        Inflater inflater = new Inflater();
        inflater.setInput(ByteBufUtil.getBytes(in));
        byte[] out = new byte[size + 1];
        assertEquals(size, inflater.inflate(out), "the size in front");
        assertTrue(inflater.finished() || inflater.inflate(out, size, 1) == 0 && inflater.finished());
        assertEquals(0, inflater.getRemaining());
        inflater.end();
        return java.util.Arrays.copyOf(out, size);
    }

    @Test
    void everyKindOfBufferIsCompressedCorrectly() throws Exception {
        for (ByteBufAllocator alloc : Buffers.allocators()) {
            everyKindOfBufferIsCompressedCorrectly(alloc, new CompressionEncoder(6, 256));
            everyKindOfBufferIsCompressedCorrectly(alloc, new CompressionEncoder(6, 256, false));
        }
    }

    private static void everyKindOfBufferIsCompressedCorrectly(ByteBufAllocator alloc, CompressionEncoder encoder) throws Exception {
        EmbeddedChannel channel = Buffers.channel(alloc, encoder);
        for (int length : new int[] {1, 255, 256, 5000, 70_000}) {
            byte[] data = sample(length);
            for (ByteBuf packet : kinds(alloc, data)) {
                String kind = length + " bytes in " + packet;
                assertTrue(channel.writeOutbound(packet));
                ByteBuf out = channel.readOutbound();
                assertNull(channel.readOutbound(), "one buffer");
                assertEquals(length < 256, out.getByte(out.readerIndex()) == 0, kind);
                assertArrayEquals(data, unpack(ByteBufUtil.getBytes(out)), kind);
                assertTrue(out.release());
                assertEquals(0, packet.refCnt(), kind);
            }
        }
        channel.finishAndReleaseAll();
    }

    /** The streams of libdeflate and java.util.zip differ, so this shows which of them did the work. */
    @Test
    void withoutNativeCodeTheBytesAreJavas() {
        byte[] data = sample(5000);
        byte[] expected = new byte[Deflate.zlibBound(data.length)];
        try (DeflateContext context = Deflate.javaBackend().createContext(6)) {
            expected = java.util.Arrays.copyOf(expected, context.zlibCompress(data, 0, data.length, expected, 0, expected.length));
        }
        EmbeddedChannel channel = Buffers.channel(this.alloc, new CompressionEncoder(6, 256, false));
        channel.writeOutbound(this.alloc.directBuffer().writeBytes(data));
        ByteBuf sent = Unpooled.wrappedBuffer(Buffers.sent(channel));
        assertEquals(data.length, VarInts.read(sent));
        assertArrayEquals(expected, ByteBufUtil.getBytes(sent));
        channel.finish();
    }

    @Test
    void aSmallPacketIsSentInItsOwnBuffer() {
        EmbeddedChannel channel = Buffers.channel(this.alloc, new CompressionEncoder(6, 256));
        ByteBuf packet = Headroom.reserve(this.alloc.ioBuffer(300)).writeBytes(sample(255));
        channel.writeOutbound(packet);
        assertSame(packet, channel.readOutbound());
        assertEquals(256, packet.readableBytes());
        packet.release();
        assertEquals(0, NativeCounters.live(), "no context for small packets");
    }

    @Test
    void theLengthOfTheFrameFitsInFrontOfWhateverComesOut() {
        EmbeddedChannel channel = Buffers.channel(this.alloc, new CompressionEncoder(6, 256));
        for (int length : new int[] {10, 300, 100_000}) {
            channel.writeOutbound(this.alloc.ioBuffer().writeBytes(sample(length)));
            ByteBuf out = channel.readOutbound();
            assertTrue(Headroom.prependVarInt(out, Integer.MAX_VALUE), length + " bytes");
            out.release();
        }
        channel.finish();
    }

    @Test
    void dataThatCannotBeCompressedFitsToo() throws Exception {
        EmbeddedChannel channel = Buffers.channel(this.alloc, new CompressionEncoder(6, 0));
        for (int length : new int[] {1, 2, 4999, 5000, 5001, 65_535, 65_536, 1_000_000}) {
            channel.writeOutbound(this.alloc.directBuffer().writeBytes(Buffers.random(length)));
            assertArrayEquals(Buffers.random(length), unpack(Buffers.sent(channel)));
        }
        channel.finish();
    }

    /** What waits for a slow client is limited by what is in the buffers, so they must not be much larger than that. */
    @Test
    void aPacketThatWaitsKeepsLittleUnusedMemory() throws Exception {
        EmbeddedChannel channel = Buffers.channel(this.alloc, new CompressionEncoder(6, 256));
        for (int length : new int[] {1000, 1100, 2000, 20_000, 1_000_000}) {
            for (byte[] data : List.of(new byte[length], sample(length), Buffers.random(length))) {
                channel.writeOutbound(this.alloc.directBuffer(length).writeBytes(data));
                ByteBuf out = channel.readOutbound();
                long held = this.alloc.metric().usedDirectMemory() + this.alloc.metric().usedHeapMemory(); // heap if Netty has no Unsafe
                int used = out.writerIndex();
                assertTrue(held < used + 1024 || held < 2 * used, () -> length + " bytes: " + used + " used, " + held + " held");
                if (length == 1000 || 2 * used > length + 100) {
                    assertTrue(held > length, "not worth a copy");
                }
                assertArrayEquals(data, unpack(ByteBufUtil.getBytes(out)));
                out.release();
            }
        }
        channel.finish();
    }

    /** A size of 0 means "not compressed", so an empty packet cannot be sent any other way. */
    @Test
    void anEmptyPacketIsNeverCompressed() {
        EmbeddedChannel channel = Buffers.channel(this.alloc, new CompressionEncoder(6, 0));
        channel.writeOutbound(this.alloc.directBuffer());
        assertArrayEquals(new byte[1], Buffers.sent(channel));
        channel.finish();
    }

    /** Mods encode a packet once and send it to many players, as duplicates or even as the same object. */
    @Test
    void c3_oneBufferForManyConnectionsOnManyThreads() throws Exception {
        for (int length : new int[] {200, 20_000}) {
            byte[] data = sample(length);
            for (ByteBuf shared : kinds(this.alloc, data)) {
                ExecutorService threads = Executors.newFixedThreadPool(4);
                List<Future<Void>> results = new ArrayList<>();
                for (int t = 0; t < 4; t++) {
                    boolean duplicate = t % 2 == 0;
                    results.add(threads.submit((Callable<Void>) () -> {
                        EmbeddedChannel channel = Buffers.channel(this.alloc, new CompressionEncoder(1, 256));
                        for (int i = 0; i < 40; i++) {
                            channel.writeOutbound(duplicate ? shared.retainedDuplicate() : shared.retain());
                            assertArrayEquals(data, unpack(Buffers.sent(channel)), () -> "" + shared);
                        }
                        channel.finish();
                        return null;
                    }));
                }
                for (Future<Void> r : results) {
                    r.get();
                }
                threads.shutdown();
                assertArrayEquals(data, ByteBufUtil.getBytes(shared), "unchanged: " + shared);
                assertTrue(shared.release(), "every connection gave back exactly its share");
            }
        }
    }

    /** Netty 4.1.82 gets this wrong when it copies such a buffer itself. */
    @Test
    void c3_smallReadOnlyBufferForManyConnectionsOnManyThreads() throws Exception {
        byte[] data = sample(200);
        ByteBuf shared = Unpooled.wrappedBuffer(java.nio.ByteBuffer.wrap(data.clone()).asReadOnlyBuffer());
        ExecutorService threads = Executors.newFixedThreadPool(4);
        List<Future<Void>> results = new ArrayList<>();
        for (int t = 0; t < 4; t++) {
            results.add(threads.submit((Callable<Void>) () -> {
                EmbeddedChannel channel = Buffers.channel(this.alloc, new CompressionEncoder(1, 256));
                for (int i = 0; i < 20_000; i++) {
                    channel.writeOutbound(shared.retain());
                    ByteBuf out = channel.readOutbound();
                    assertEquals(Unpooled.wrappedBuffer(data), out.skipBytes(1));
                    out.release();
                }
                channel.finish();
                return null;
            }));
        }
        for (Future<Void> r : results) {
            r.get();
        }
        threads.shutdown();
        assertTrue(shared.release());
    }

    @Test
    void c2_withoutMemoryThePacketFailsAndIsReleased() {
        for (int length : new int[] {100, 1000}) {
            EmbeddedChannel channel = Buffers.channel(Buffers.full(), new CompressionEncoder(6, 256));
            for (ByteBuf packet : kinds(this.alloc, sample(length))) {
                if (length == 100 && Headroom.prependVarInt(packet, 0)) {
                    packet.release();
                    continue; // needs no memory
                }
                ChannelFuture sent = channel.write(packet);
                assertTrue(sent.cause() instanceof OutOfMemoryError, () -> "" + sent.cause());
                assertEquals(0, packet.refCnt());
            }
            assertNull(channel.readOutbound());
            channel.finish();
        }
    }

    @Test
    void c2_aFailureWhileCompressingReleasesBothBuffers() {
        EmbeddedChannel channel = Buffers.channel(this.alloc, new CompressionEncoder(6, 256));
        ByteBuf packet = new UnpooledHeapByteBuf(this.alloc, 1000, 1000) {
            @Override
            public java.nio.ByteBuffer nioBuffer(int index, int length) {
                throw new IllegalStateException("test");
            }
        }.writeBytes(sample(1000));
        ChannelFuture sent = channel.write(packet);
        assertTrue(sent.cause() instanceof IllegalStateException, () -> "" + sent.cause());
        assertEquals(0, packet.refCnt());
        assertNull(channel.readOutbound());
        channel.finish();
    }

    /** The pool of Netty 4.1.142 gives such a buffer to whoever asks next: the encoder, for its output. */
    @Test
    void aReleasedPacketIsNotRead() {
        for (ByteBufAllocator alloc : Buffers.allocators()) {
            EmbeddedChannel channel = Buffers.channel(alloc, new CompressionEncoder(6, 256));
            for (int length : new int[] {10, 1000}) {
                ByteBuf packet = alloc.ioBuffer().writeBytes(sample(length));
                packet.release();
                ChannelFuture sent = channel.write(packet);
                assertTrue(sent.cause() instanceof IllegalReferenceCountException, () -> packet + ": " + sent.cause());
                assertEquals(0, packet.refCnt(), "not used as the output");
            }
            channel.finish();
        }
    }

    @Test
    void c10_theThresholdCanChange() {
        CompressionEncoder encoder = new CompressionEncoder(6, 256);
        EmbeddedChannel channel = Buffers.channel(this.alloc, encoder);
        for (int threshold : new int[] {256, 50, 300}) {
            encoder.setThreshold(threshold);
            assertEquals(threshold, encoder.threshold());
            for (int length : new int[] {threshold - 1, threshold}) {
                channel.writeOutbound(this.alloc.directBuffer().writeBytes(sample(length)));
                assertEquals(length < threshold, Buffers.sent(channel)[0] == 0, length + " bytes, threshold " + threshold);
            }
        }
        channel.finish();
        assertThrows(IllegalArgumentException.class, () -> encoder.setThreshold(-1));
        assertThrows(IllegalArgumentException.class, () -> new CompressionEncoder(6, -1));
        assertThrows(IllegalArgumentException.class, () -> new CompressionEncoder(-1, 0));
        assertThrows(IllegalArgumentException.class, () -> new CompressionEncoder(13, 0));
    }

    @Test
    void c1_otherMessagesPassThrough() {
        EmbeddedChannel channel = Buffers.channel(this.alloc, new CompressionEncoder(6, 0));
        Object message = new Object();
        channel.writeOutbound(message);
        assertSame(message, channel.readOutbound());
    }
}
