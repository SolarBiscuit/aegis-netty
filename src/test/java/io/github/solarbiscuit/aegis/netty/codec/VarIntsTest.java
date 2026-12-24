package io.github.solarbiscuit.aegis.netty.codec;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.util.Random;

import org.junit.jupiter.api.Test;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.ByteBufUtil;
import io.netty.buffer.Unpooled;
import io.netty.handler.codec.DecoderException;

class VarIntsTest {
    @Test
    void theProtocolsOwnExamples() {
        assertArrayEquals(Buffers.bytes(0x00), written(0));
        assertArrayEquals(Buffers.bytes(0x7F), written(127));
        assertArrayEquals(Buffers.bytes(0x80, 0x01), written(128));
        assertArrayEquals(Buffers.bytes(0xDD, 0xC7, 0x01), written(25565));
        assertArrayEquals(Buffers.bytes(0xFF, 0xFF, 0x7F), written(2097151));
        assertArrayEquals(Buffers.bytes(0xFF, 0xFF, 0xFF, 0xFF, 0x07), written(Integer.MAX_VALUE));
        assertArrayEquals(Buffers.bytes(0xFF, 0xFF, 0xFF, 0xFF, 0x0F), written(-1));
        assertArrayEquals(Buffers.bytes(0x80, 0x80, 0x80, 0x80, 0x08), written(Integer.MIN_VALUE));
    }

    @Test
    void everySizeAndManyNumbers() {
        for (int bit = 0; bit < 32; bit++) {
            for (int near = -2; near <= 2; near++) {
                check((1 << bit) + near);
            }
        }
        Random random = new Random(42);
        for (int i = 0; i < 200_000; i++) {
            check(random.nextInt() >>> random.nextInt(32));
        }
    }

    @Test
    void readsNumbersWithMoreBytesThanNecessary() {
        assertEquals(5, VarInts.read(Unpooled.wrappedBuffer(Buffers.bytes(0x85, 0x80, 0x00))));
        assertEquals(0, VarInts.read(Unpooled.wrappedBuffer(Buffers.bytes(0x80, 0x80, 0x80, 0x80, 0x00))));
    }

    @Test
    void refusesNumbersWithoutAnEnd() {
        assertThrows(DecoderException.class, () -> VarInts.read(Unpooled.wrappedBuffer(Buffers.bytes(0x80, 0x80, 0x80, 0x80, 0x80, 0x00))));
        assertThrows(IndexOutOfBoundsException.class, () -> VarInts.read(Unpooled.wrappedBuffer(Buffers.bytes(0x80, 0x80))));
    }

    private static byte[] written(int value) {
        ByteBuf out = Unpooled.buffer();
        VarInts.write(out, value);
        return ByteBufUtil.getBytes(out);
    }

    private static void check(int value) {
        byte[] expected = Buffers.varInt(value);
        assertArrayEquals(expected, written(value), () -> "bytes of " + value);
        assertEquals(expected.length, VarInts.size(value), () -> "size of " + value);
        assertEquals(value, VarInts.read(Unpooled.wrappedBuffer(expected)));
    }
}
