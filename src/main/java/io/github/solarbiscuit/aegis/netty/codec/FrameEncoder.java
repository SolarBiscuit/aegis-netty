package io.github.solarbiscuit.aegis.netty.codec;

import io.netty.buffer.ByteBuf;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelOutboundHandlerAdapter;
import io.netty.channel.ChannelPromise;

/** Puts the length in front of outgoing packets. See {@link FrameWriter} for how. */
public final class FrameEncoder extends ChannelOutboundHandlerAdapter {
    private final FrameWriter writer;

    /**
     * Creates the handler for one connection.
     *
     * @param limits the largest frame that the other side accepts
     */
    public FrameEncoder(SizeLimits limits) {
        this.writer = new FrameWriter(limits);
    }

    @Override
    public void write(ChannelHandlerContext ctx, Object msg, ChannelPromise promise) {
        if (msg instanceof ByteBuf packet) {
            this.writer.write(ctx, packet, promise);
        } else {
            ctx.write(msg, promise);
        }
    }
}
