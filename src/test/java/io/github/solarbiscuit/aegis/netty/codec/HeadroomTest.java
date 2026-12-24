package io.github.solarbiscuit.aegis.netty.codec;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.ByteBuffer;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.ByteBufAllocator;
import io.netty.buffer.ByteBufUtil;
import io.netty.buffer.Unpooled;
import io.netty.util.ResourceLeakDetector;

class HeadroomTest {
    private static ResourceLeakDetector.Level level;

    @BeforeAll
    static void plainBuffers() {
        level = ResourceLeakDetector.getLevel();
        ResourceLeakDetector.setLevel(ResourceLeakDetector.Level.DISABLED);
    }

    @AfterAll
    static void restore() {
        ResourceLeakDetector.setLevel(level);
    }

    @Test
    void headersGoInFrontAndThePacketStays() {
        for (ByteBufAllocator alloc : Buffers.allocators()) {
            for (ByteBuf fresh : new ByteBuf[] {alloc.ioBuffer(), alloc.heapBuffer(), alloc.directBuffer(16)}) {
                byte[] data = Buffers.random(300);
                ByteBuf packet = Headroom.reserve(fresh).writeBytes(data);
                assertTrue(Headroom.prependVarInt(packet, 0), alloc + ": the zero byte of a packet that is not compressed");
                assertTrue(Headroom.prependVarInt(packet, Integer.MAX_VALUE), alloc + ": the longest length");
                assertArrayEquals(Buffers.join(Buffers.varInt(Integer.MAX_VALUE), Buffers.bytes(0), data), ByteBufUtil.getBytes(packet));
                assertFalse(Headroom.prependVarInt(packet, 0), "no room left");
                assertEquals(0, packet.readerIndex());
                packet.resetReaderIndex();
                assertArrayEquals(data, ByteBufUtil.getBytes(packet), "the mark is at the start of the packet");
                assertTrue(packet.release());
            }
        }
    }

    @Test
    void c3_memoryThatOthersCanSeeIsNeverWritten() {
        for (ByteBufAllocator alloc : Buffers.allocators()) {
            byte[] data = Buffers.random(100);
            ByteBuf shared = alloc.ioBuffer().writeBytes(data);
            ByteBuf composite = alloc.compositeBuffer().addComponent(true, shared.retainedDuplicate());
            for (ByteBuf other : new ByteBuf[] {shared.retainedDuplicate(), shared.retainedSlice(), shared.retainedSlice(10, 80).retainedSlice(),
                    shared.copy().asReadOnly(), composite}) {
                refused(other.skipBytes(10));
            }
            refused(shared.retain().skipBytes(10));
            shared.release();
            assertArrayEquals(data, ByteBufUtil.getBytes(shared, 0, 100), "untouched");
        }
    }

    /** Aegis 0.8.2 wrote into them. */
    @Test
    void c3_wrappedArraysAreNeverWritten() {
        byte[] array = Buffers.random(100);
        refused(Unpooled.wrappedBuffer(array).skipBytes(10));
        refused(Unpooled.wrappedBuffer(array, 10, 50).skipBytes(10));
        ByteBuffer direct = ByteBuffer.allocateDirect(100).put(0, array);
        refused(Unpooled.wrappedBuffer(direct).skipBytes(10));
        assertArrayEquals(Buffers.random(100), array);
        assertEquals(ByteBuffer.wrap(array), direct);
    }

    private static void refused(ByteBuf buf) {
        byte[] before = ByteBufUtil.getBytes(buf);
        int reader = buf.readerIndex();
        assertFalse(Headroom.prependVarInt(buf, 5), () -> buf.toString());
        assertEquals(reader, buf.readerIndex());
        assertArrayEquals(before, ByteBufUtil.getBytes(buf));
    }
}
