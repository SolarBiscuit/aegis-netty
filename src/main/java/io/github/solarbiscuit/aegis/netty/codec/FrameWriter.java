package io.github.solarbiscuit.aegis.netty.codec;

import java.util.Objects;

import io.netty.buffer.ByteBuf;
import io.netty.channel.ChannelFuture;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelPromise;
import io.netty.handler.codec.EncoderException;
import io.netty.util.IllegalReferenceCountException;

/**
 * Puts the length in front of outgoing packets and passes them on. {@link FrameEncoder} is this as a finished handler; this class
 * is for handlers that have to extend something else.
 * <p>
 * The length goes into the packet's {@link Headroom}. A packet without it gets the length as a small buffer in front.
 */
public final class FrameWriter {
    private final SizeLimits limits;

    /**
     * Creates a writer. It can serve any number of connections.
     *
     * @param limits the largest frame that the other side accepts
     */
    public FrameWriter(SizeLimits limits) {
        this.limits = Objects.requireNonNull(limits, "limits");
    }

    /**
     * Writes a packet with its length.
     *
     * @param ctx     the handler that calls this
     * @param packet  the packet; released in any case
     * @param promise completed when the packet is out, or has failed
     * @throws EncoderException if the packet is above the limit. Netty completes the promise of a handler that throws
     */
    public void write(ChannelHandlerContext ctx, ByteBuf packet, ChannelPromise promise) {
        if (packet.refCnt() == 0) {
            // A bug of the caller. Without this, the pool could hand out the same object for the length, and garbage would be sent.
            throw new IllegalReferenceCountException(0);
        }
        ByteBuf header = null;
        try {
            int length = packet.readableBytes();
            int max = this.limits.maxFrame(ctx.channel());
            if (length > max) {
                throw new EncoderException("Cannot send a frame of " + length + " bytes, the limit is " + max + this.limits.note(ctx.channel()));
            }
            if (!Headroom.prependVarInt(packet, length)) {
                header = ctx.alloc().ioBuffer(VarInts.MAX_BYTES);
                VarInts.write(header, length);
            }
        } catch (Throwable e) {
            packet.release(); // Netty does not do it for a handler that throws
            throw e;
        }
        if (header != null) {
            ChannelFuture written = ctx.write(header);
            if (written.isDone() && !written.isSuccess()) {
                // A packet without its length would garble everything after it.
                packet.release();
                promise.tryFailure(written.cause());
                return;
            }
        }
        ctx.write(packet, promise);
    }
}
