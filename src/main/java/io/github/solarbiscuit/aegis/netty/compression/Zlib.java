package io.github.solarbiscuit.aegis.netty.compression;

import java.nio.ByteBuffer;
import java.util.zip.DataFormatException;

import io.github.solarbiscuit.aegis.deflate.Deflate;
import io.github.solarbiscuit.aegis.deflate.DeflateContext;
import io.netty.buffer.ByteBuf;

/**
 * Takes Netty's buffers to aegis-deflate: by address if both sides know how ({@code addresses}: the context does), otherwise as {@code ByteBuffer}s. The inputs can be any
 * buffer and stay as they are, because other threads may be sending the same one. The outputs are new buffers from an allocator.
 */
final class Zlib {
    private Zlib() {
    }

    /** Appends the compressed input to the output, which has to have room for {@link Deflate#zlibBound}. */
    static void compress(DeflateContext context, boolean addresses, ByteBuf in, ByteBuf out) {
        int length = in.readableBytes();
        int at = out.writerIndex();
        int room = out.writableBytes();
        int written = byAddress(addresses, in, out)
                ? context.zlibCompressAddress(in.memoryAddress() + in.readerIndex(), length, out.memoryAddress() + at, room)
                : context.zlibCompress(view(in), out.internalNioBuffer(at, room));
        if (written == 0) {
            throw new IllegalStateException(length + " bytes did not fit into " + room);
        }
        out.writerIndex(at + written);
    }

    /**
     * Fills an empty output with the decompressed input.
     *
     * @return how many bytes of the input the stream took
     */
    static int decompress(DeflateContext context, boolean addresses, ByteBuf in, ByteBuf out, int size) throws DataFormatException {
        int used = byAddress(addresses, in, out)
                ? context.zlibDecompressAddress(in.memoryAddress() + in.readerIndex(), in.readableBytes(), out.memoryAddress(), size)
                : context.zlibDecompress(view(in), out.internalNioBuffer(0, size), size);
        out.setIndex(0, size);
        return used;
    }

    /**
     * Appends the input to the output as it is. Netty 4.1.82 cannot copy a wrapped read-only {@code ByteBuffer} on several threads at
     * once: they all move the same position. Later versions can.
     */
    static void copy(ByteBuf in, ByteBuf out) {
        if (in.nioBufferCount() == 1 && !in.hasMemoryAddress() && !in.hasArray()) {
            out.writeBytes(view(in));
        } else {
            out.writeBytes(in, in.readerIndex(), in.readableBytes());
        }
    }

    private static boolean byAddress(boolean addresses, ByteBuf in, ByteBuf out) {
        return addresses && in.hasMemoryAddress() && out.hasMemoryAddress();
    }

    /** With a position of its own, which internalNioBuffer() would not have. Netty makes a copy if the buffer has several parts. */
    private static ByteBuffer view(ByteBuf in) {
        return in.nioBuffer(in.readerIndex(), in.readableBytes());
    }
}
