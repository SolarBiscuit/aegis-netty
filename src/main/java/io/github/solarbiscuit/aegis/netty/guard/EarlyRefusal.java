package io.github.solarbiscuit.aegis.netty.guard;

import java.util.Objects;

import io.netty.channel.Channel;
import io.netty.channel.ChannelHandler;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInboundHandlerAdapter;

/**
 * Asks a {@link ConnectionGuard} about each new connection before it gets a pipeline and a Netty thread, so that a flood costs the
 * server about half as much. It belongs to the channel that listens, not to the connections:
 * {@code new ServerBootstrap().handler(new EarlyRefusal(guard))}, or {@code pipeline().addFirst} on a channel that listens already.
 * <p>
 * It calls {@link ConnectionGuard#connected} itself. On a channel that listens already, Netty leaves this handler out until the channel's
 * thread has set it up, and connections that arrive before that are not checked. So call {@code connected} for each connection there as well,
 * for example in {@code channelActive}: those that were checked here are not counted again.
 */
@ChannelHandler.Sharable
public final class EarlyRefusal extends ChannelInboundHandlerAdapter {
    private final ConnectionGuard guard;

    /**
     * A handler for the channel that listens. One can serve several of them.
     *
     * @param guard decides who gets in
     */
    public EarlyRefusal(ConnectionGuard guard) {
        this.guard = Objects.requireNonNull(guard, "guard");
    }

    @Override
    public void channelRead(ChannelHandlerContext ctx, Object msg) {
        if (!(msg instanceof Channel channel)) {
            ctx.fireChannelRead(msg);
        } else if (this.guard.connected(channel)) {
            ctx.fireChannelRead(msg);
            if (!channel.isOpen()) {
                // Netty has dropped it already, for example because a socket option could not be set. It never completes the closeFuture
                // then, so the place has to be given back here.
                this.guard.loggedIn(channel);
            }
        }
    }
}
