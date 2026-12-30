package io.github.solarbiscuit.aegis.netty.compression;

import io.github.solarbiscuit.aegis.deflate.Deflate;
import io.github.solarbiscuit.aegis.deflate.DeflateContext;
import io.github.solarbiscuit.aegis.netty.codec.Headroom;
import io.github.solarbiscuit.aegis.netty.codec.VarInts;
import io.netty.buffer.ByteBuf;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelOutboundHandlerAdapter;
import io.netty.channel.ChannelPromise;
import io.netty.util.IllegalReferenceCountException;

/**
 * Compresses outgoing packets. Goes between the packet encoder and the {@code FrameEncoder}. One per connection.
 * <ul>
 * <li>A packet below the threshold only gets a zero byte in front. That goes into its {@link Headroom}, so that nothing is copied.</li>
 * <li>Any other packet is compressed into a new buffer behind its size. That buffer has headroom for the length of the frame.</li>
 * </ul>
 */
public final class CompressionEncoder extends ChannelOutboundHandlerAdapter {
    /** Less than this is not worth a copy. */
    private static final int MIN_UNUSED = 1024;

    private final ContextShare share;
    private volatile int threshold;

    /**
     * Creates the handler for one connection.
     *
     * @param level     0 (store only) to 12 (smallest and slow); 6 is a good balance. Without libdeflate, levels above 9 work like 9
     * @param threshold packets with at least this many bytes are compressed
     */
    public CompressionEncoder(int level, int threshold) {
        this(level, threshold, true);
    }

    /**
     * Creates the handler for one connection, for programs with a setting that turns native code off.
     *
     * @param level      0 (store only) to 12 (smallest and slow); 6 is a good balance. Without libdeflate, levels above 9 work like 9
     * @param threshold  packets with at least this many bytes are compressed
     * @param nativeCode false to use {@code java.util.zip} even where libdeflate runs
     */
    public CompressionEncoder(int level, int threshold, boolean nativeCode) {
        this.share = new ContextShare(level, nativeCode);
        setThreshold(threshold);
    }

    /**
     * The size from which on packets are compressed.
     *
     * @return the size in bytes
     */
    public int threshold() {
        return this.threshold;
    }

    /**
     * Changes the threshold, on any thread and at any time.
     *
     * @param threshold packets with at least this many bytes are compressed
     */
    public void setThreshold(int threshold) {
        this.threshold = CompressionDecoder.checkThreshold(threshold);
    }

    @Override
    public void write(ChannelHandlerContext ctx, Object msg, ChannelPromise promise) throws Exception {
        if (!(msg instanceof ByteBuf packet)) {
            ctx.write(msg, promise);
            return;
        }
        if (packet.refCnt() == 0) {
            // A bug of the caller. Without this, the pool could hand out the same object as the output, and garbage would be sent.
            throw new IllegalReferenceCountException(0);
        }
        ByteBuf out;
        try {
            int length = packet.readableBytes();
            // An empty packet cannot be compressed: its size would be the 0 that means "not compressed".
            if (length >= this.threshold && length > 0) {
                out = compressed(ctx, packet, length);
            } else if (Headroom.prependVarInt(packet, 0)) {
                out = packet;
            } else {
                out = Headroom.reserve(ctx.alloc().ioBuffer(Headroom.BYTES + 1 + length)).writeByte(0);
                Zlib.copy(packet, out);
            }
        } catch (Throwable e) {
            packet.release(); // Netty completes the promise of a handler that throws, but does not release its message
            throw e;
        }
        if (out != packet) {
            packet.release();
        }
        ctx.write(out, promise);
    }

    private ByteBuf compressed(ChannelHandlerContext ctx, ByteBuf packet, int length) throws Exception {
        DeflateContext context = this.share.get(ctx.channel());
        // The worst case, so that nothing is ever compressed twice.
        ByteBuf out = ctx.alloc().ioBuffer(Math.addExact(Headroom.BYTES + VarInts.MAX_BYTES, Deflate.zlibBound(length)));
        try {
            VarInts.write(Headroom.reserve(out), length);
            Zlib.compress(context, this.share.takesAddresses(), packet, out);
            // It may wait a long time for a slow client. The limits for that count what is in a buffer, not how large it is.
            int unused = out.writableBytes();
            if (unused >= MIN_UNUSED && unused >= out.writerIndex()) {
                out.capacity(out.writerIndex());
            }
            return out;
        } catch (Throwable e) {
            out.release();
            throw e;
        }
    }

    @Override
    public void handlerRemoved(ChannelHandlerContext ctx) {
        this.share.end();
    }
}
