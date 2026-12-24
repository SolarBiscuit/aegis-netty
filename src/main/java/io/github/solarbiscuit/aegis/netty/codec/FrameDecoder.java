package io.github.solarbiscuit.aegis.netty.codec;

import java.util.List;

import io.github.solarbiscuit.aegis.netty.guard.OffenceListener;
import io.netty.buffer.ByteBuf;
import io.netty.channel.ChannelHandlerContext;
import io.netty.handler.codec.ByteToMessageDecoder;

/** Turns received bytes into frames. See {@link FrameReader} for how. */
public final class FrameDecoder extends ByteToMessageDecoder {
    private final FrameReader reader;

    /**
     * Creates the handler for one connection.
     *
     * @param limits   how large a frame may be
     * @param listener is told about wrong data; {@link OffenceListener#NONE} for a client
     */
    public FrameDecoder(SizeLimits limits, OffenceListener listener) {
        this.reader = new FrameReader(limits, listener);
    }

    @Override
    protected void decode(ChannelHandlerContext ctx, ByteBuf in, List<Object> out) {
        ByteBuf frame = this.reader.read(ctx.channel(), in);
        if (frame != null) {
            out.add(frame);
        }
    }
}
