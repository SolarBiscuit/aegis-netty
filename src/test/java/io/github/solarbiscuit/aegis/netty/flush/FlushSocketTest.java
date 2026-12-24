package io.github.solarbiscuit.aegis.netty.flush;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.BufferedInputStream;
import java.io.DataInputStream;
import java.io.EOFException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.Random;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import io.netty.bootstrap.Bootstrap;
import io.netty.buffer.ByteBuf;
import io.netty.channel.Channel;
import io.netty.channel.ChannelInboundHandlerAdapter;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.channel.socket.nio.NioSocketChannel;

/** Over a real connection: whatever threads hold and tick, every packet arrives, in order, and without another push. */
@Timeout(30)
class FlushSocketTest {
    private static final int PACKETS = 20_000;

    @Test
    void c4_everythingArrivesInOrderWhileThreadsHoldAndTick() throws Exception {
        NioEventLoopGroup group = new NioEventLoopGroup(1);
        AtomicBoolean stop = new AtomicBoolean();
        try (ServerSocket server = new ServerSocket(0, 1, InetAddress.getLoopbackAddress())) {
            server.setSoTimeout(5000);
            FlushHandler handler = new FlushHandler();
            Channel channel = new Bootstrap().group(group).channel(NioSocketChannel.class).handler(new ChannelInboundHandlerAdapter())
                    .connect(server.getLocalSocketAddress()).sync().channel();
            channel.pipeline().addFirst(handler);
            Thread ticker = new Thread(() -> {
                while (!stop.get()) {
                    handler.tick(); // far more often than allowed for, and in the middle of holds
                    Thread.onSpinWait();
                }
            });
            Thread holder = new Thread(() -> {
                while (!stop.get()) {
                    if (handler.hold()) { // a second holder, whose begin and end get between the sender's
                        handler.beforeSend();
                        handler.release();
                    }
                    Thread.yield();
                }
            });
            ticker.start();
            holder.start();
            Thread sender = new Thread(() -> {
                Random random = new Random(3);
                for (int i = 0; i < PACKETS; ) {
                    boolean mine = random.nextBoolean() && handler.hold();
                    for (int n = random.nextInt(20); n >= 0 && i < PACKETS; n--, i++) {
                        ByteBuf packet = channel.alloc().ioBuffer(8).writeInt(i).writeInt(~i);
                        handler.beforeSend();
                        channel.writeAndFlush(packet);
                    }
                    if (mine && random.nextInt(10) > 0) { // one in ten is forgotten
                        handler.release();
                    }
                }
            });
            try (Socket client = server.accept(); DataInputStream in = new DataInputStream(new BufferedInputStream(client.getInputStream()))) {
                client.setSoTimeout(10_000);
                sender.start();
                for (int i = 0; i < PACKETS; i++) {
                    assertEquals(i, in.readInt());
                    assertEquals(~i, in.readInt());
                }
                sender.join();
                stop.set(true);
                ticker.join();
                holder.join();

                // The last words before the connection closes, as in a kick message.
                handler.tick();
                assertTrue(handler.hold());
                handler.beforeSend();
                channel.writeAndFlush(channel.alloc().ioBuffer(8).writeInt(77).writeInt(78));
                channel.close().sync();
                assertEquals(77, in.readInt());
                assertEquals(78, in.readInt());
                assertThrows(EOFException.class, in::readInt);
            }
        } finally {
            stop.set(true);
            group.shutdownGracefully(0, 1, TimeUnit.SECONDS).sync();
        }
    }
}
