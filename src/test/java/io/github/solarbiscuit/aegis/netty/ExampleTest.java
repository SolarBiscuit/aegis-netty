package io.github.solarbiscuit.aegis.netty;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.net.InetAddress;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import io.github.solarbiscuit.aegis.deflate.NativeCounters;
import io.github.solarbiscuit.aegis.netty.codec.FrameDecoder;
import io.github.solarbiscuit.aegis.netty.codec.FrameEncoder;
import io.github.solarbiscuit.aegis.netty.codec.SizeLimits;
import io.github.solarbiscuit.aegis.netty.compression.CompressionDecoder;
import io.github.solarbiscuit.aegis.netty.compression.CompressionEncoder;
import io.github.solarbiscuit.aegis.netty.flush.FlushHandler;
import io.github.solarbiscuit.aegis.netty.guard.AddressBlock;
import io.github.solarbiscuit.aegis.netty.guard.ConnectionGuard;
import io.github.solarbiscuit.aegis.netty.guard.GuardSettings;
import io.github.solarbiscuit.aegis.netty.guard.OffenceListener;
import io.github.solarbiscuit.aegis.netty.guard.SecurityLog;
import io.netty.bootstrap.Bootstrap;
import io.netty.bootstrap.ServerBootstrap;
import io.netty.buffer.ByteBuf;
import io.netty.channel.Channel;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInitializer;
import io.netty.channel.EventLoopGroup;
import io.netty.channel.SimpleChannelInboundHandler;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.channel.socket.nio.NioServerSocketChannel;
import io.netty.channel.socket.nio.NioSocketChannel;

/** The README's example, and all parts together over a real connection. */
@Timeout(20)
class ExampleTest {
    // README begin
    /** A server with all four parts. */
    static ServerBootstrap server(EventLoopGroup group, SecurityLog log) {
        ConnectionGuard guard = new ConnectionGuard(GuardSettings.builder()
                .trusted(List.of(AddressBlock.parse("10.0.0.5"))) // your proxy, if there is one
                .build(), log);
        SizeLimits limits = SizeLimits.fixed(2_097_151, 8_388_608); // bytes of a frame, bytes of a packet

        return new ServerBootstrap().group(group).channel(NioServerSocketChannel.class).childHandler(new ChannelInitializer<Channel>() {
            @Override
            protected void initChannel(Channel channel) {
                if (!guard.connected(channel)) {
                    return; // refused, and already closed
                }
                YourPackets packets = new YourPackets(guard);
                guard.limitLogin(channel, Duration.ofSeconds(30), () -> !packets.loggedIn);
                channel.pipeline().addLast(
                        new FlushHandler(),
                        new FrameDecoder(limits, guard), new FrameEncoder(limits),
                        new CompressionDecoder(limits, guard, 256, true), new CompressionEncoder(6, 256),
                        packets);
            }
        });
    }
    // README end

    /** Sends every packet back. */
    static final class YourPackets extends SimpleChannelInboundHandler<ByteBuf> {
        private final ConnectionGuard guard;
        volatile boolean loggedIn;

        YourPackets(ConnectionGuard guard) {
            this.guard = guard;
        }

        @Override
        protected void channelRead0(ChannelHandlerContext ctx, ByteBuf packet) {
            this.loggedIn = true;
            this.guard.loggedIn(ctx.channel());
            ctx.writeAndFlush(packet.retain());
            this.guard.checkUnsent(ctx.channel());
        }
    }

    @Test
    void allPartsWorkTogether(@TempDir Path dir) throws Exception {
        NioEventLoopGroup group = new NioEventLoopGroup(2);
        SizeLimits limits = SizeLimits.fixed(2_097_151, 8_388_608);
        int packets = 300;
        CompletableFuture<Integer> all = new CompletableFuture<>();
        try (SecurityLog log = new SecurityLog(System.out::println, dir.resolve("security.log"))) {
            Channel server = server(group, log).bind(InetAddress.getLoopbackAddress(), 0).sync().channel();
            FlushHandler flush = new FlushHandler();
            Channel client = new Bootstrap().group(group).channel(NioSocketChannel.class).handler(new ChannelInitializer<Channel>() {
                @Override
                protected void initChannel(Channel channel) {
                    channel.pipeline().addLast(flush, new FrameDecoder(limits, OffenceListener.NONE), new FrameEncoder(limits),
                            new CompressionDecoder(limits, OffenceListener.NONE, 256, true), new CompressionEncoder(6, 256), new SimpleChannelInboundHandler<ByteBuf>() {
                                private int seen;

                                @Override
                                protected void channelRead0(ChannelHandlerContext ctx, ByteBuf packet) {
                                    int length = this.seen * 37 + 4;
                                    if (packet.readableBytes() != length || packet.readInt() != this.seen || packet.getByte(packet.writerIndex() - 1) != (byte) (length > 4 ? 7 : this.seen)) {
                                        all.completeExceptionally(new AssertionError("packet " + this.seen + ": " + packet));
                                    }
                                    if (++this.seen == packets) {
                                        all.complete(this.seen);
                                    }
                                }

                                @Override
                                public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
                                    all.completeExceptionally(cause);
                                }
                            });
                }
            }).connect(server.localAddress()).sync().channel();

            assertTrue(flush.hold());
            for (int i = 0; i < packets; i++) {
                ByteBuf packet = client.alloc().ioBuffer().writeInt(i);
                for (int n = i * 37; n > 0; n--) {
                    packet.writeByte(7);
                }
                flush.beforeSend();
                client.writeAndFlush(packet);
            }
            flush.release();
            assertEquals(packets, all.get(10, TimeUnit.SECONDS));
            client.close().sync();
            server.close().sync();
        } finally {
            group.shutdownGracefully(0, 5, TimeUnit.SECONDS).sync();
        }
        assertEquals(0, NativeCounters.live());
        assertTrue(Files.notExists(dir.resolve("security.log")), "nothing to complain about");
    }
}
