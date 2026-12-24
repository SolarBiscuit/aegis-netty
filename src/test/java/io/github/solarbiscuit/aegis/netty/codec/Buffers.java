package io.github.solarbiscuit.aegis.netty.codec;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.lang.reflect.Proxy;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.ByteBufAllocator;
import io.netty.buffer.ByteBufUtil;
import io.netty.buffer.PooledByteBufAllocator;
import io.netty.buffer.Unpooled;
import io.netty.buffer.UnpooledByteBufAllocator;
import io.netty.channel.ChannelHandler;
import io.netty.channel.embedded.EmbeddedChannel;

/** What several tests need. */
public final class Buffers {
    private Buffers() {
    }

    /** An allocator that knows to the byte what has not been released. */
    public static UnpooledByteBufAllocator counting() {
        return new UnpooledByteBufAllocator(true, true);
    }

    public static void assertAllReleased(UnpooledByteBufAllocator alloc) {
        assertEquals(0, alloc.metric().usedDirectMemory() + alloc.metric().usedHeapMemory(), "bytes that were not released");
    }

    /** Netty's allocators, without leak detection, which would put a wrapper around some buffers. Netty 4.2 has one more, its default. */
    public static List<ByteBufAllocator> allocators() {
        List<ByteBufAllocator> all = new ArrayList<>(List.of(PooledByteBufAllocator.DEFAULT, counting()));
        try {
            all.add((ByteBufAllocator) Class.forName("io.netty.buffer.AdaptiveByteBufAllocator").getConstructor().newInstance());
        } catch (ClassNotFoundException e) {
            // Netty 4.1.82
        } catch (ReflectiveOperationException e) {
            throw new AssertionError(e);
        }
        return all;
    }

    /** An allocator without any memory. */
    public static ByteBufAllocator full() {
        return (ByteBufAllocator) Proxy.newProxyInstance(Buffers.class.getClassLoader(), new Class<?>[] {ByteBufAllocator.class}, (p, method, args) -> {
            throw new OutOfMemoryError("test");
        });
    }

    public static EmbeddedChannel channel(ByteBufAllocator alloc, ChannelHandler... handlers) {
        EmbeddedChannel channel = new EmbeddedChannel(); // the allocator first: a handler may use it when it is added
        channel.config().setAllocator(alloc);
        channel.pipeline().addLast(handlers);
        return channel;
    }

    public static byte[] random(int length) {
        byte[] bytes = new byte[length];
        new Random(length).nextBytes(bytes);
        return bytes;
    }

    /** Everything that has gone out, as one array. */
    public static byte[] sent(EmbeddedChannel channel) {
        ByteBuf all = Unpooled.buffer();
        ByteBuf part;
        while ((part = channel.readOutbound()) != null) {
            all.writeBytes(part);
            part.release();
        }
        return ByteBufUtil.getBytes(all);
    }

    public static byte[] join(byte[]... parts) {
        return ByteBufUtil.getBytes(Unpooled.wrappedBuffer(parts));
    }

    public static byte[] bytes(int... values) {
        byte[] out = new byte[values.length];
        for (int i = 0; i < out.length; i++) {
            out[i] = (byte) values[i];
        }
        return out;
    }

    /** A VarInt as the protocol describes it, in the simplest way, to compare with. */
    public static byte[] varInt(int value) {
        ByteBuf out = Unpooled.buffer();
        while ((value & ~0x7F) != 0) {
            out.writeByte(value & 0x7F | 0x80);
            value >>>= 7;
        }
        out.writeByte(value);
        return ByteBufUtil.getBytes(out);
    }
}
