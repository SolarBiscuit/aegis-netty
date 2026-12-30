package io.github.solarbiscuit.aegis.netty.compression;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.channels.ClosedChannelException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Random;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.Callable;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import io.github.solarbiscuit.aegis.deflate.Deflate;
import io.github.solarbiscuit.aegis.deflate.DeflateBackend;
import io.github.solarbiscuit.aegis.deflate.DeflateContext;
import io.github.solarbiscuit.aegis.deflate.NativeCounters;
import io.github.solarbiscuit.aegis.netty.codec.Buffers;
import io.netty.bootstrap.ServerBootstrap;
import io.netty.buffer.ByteBuf;
import io.netty.channel.Channel;
import io.netty.channel.ChannelFuture;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInboundHandlerAdapter;
import io.netty.channel.ChannelInitializer;
import io.netty.channel.EventLoop;
import io.netty.channel.EventLoopGroup;
import io.netty.channel.embedded.EmbeddedChannel;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.channel.socket.nio.NioServerSocketChannel;
import io.netty.util.concurrent.FastThreadLocal;

/** Contract C7, on real connections and on plain threads like Minecraft's. */
@Timeout(60)
class ContextShareTest {
    private EventLoopGroup group;
    private Channel server;
    private final List<Socket> clients = new ArrayList<>();
    private final BlockingQueue<Channel> accepted = new LinkedBlockingQueue<>();

    @BeforeEach
    void nothingIsLeftFromOtherTests() {
        assertEquals(0, NativeCounters.live());
    }

    @AfterEach
    void stop() throws Exception {
        for (Socket s : this.clients) {
            s.close();
        }
        if (this.group != null) {
            this.group.shutdownGracefully(0, 5, TimeUnit.SECONDS).sync();
            assertTrue(this.group.awaitTermination(10, TimeUnit.SECONDS));
        }
        assertEquals(0, NativeCounters.live(), "contexts that are still open");
    }

    private void start(int threads) throws Exception {
        this.group = new NioEventLoopGroup(threads, (ThreadFactory) Thread::new);
        this.server = new ServerBootstrap().group(this.group).channel(NioServerSocketChannel.class).childHandler(new ChannelInitializer<>() {
            @Override
            protected void initChannel(Channel ch) {
                ch.pipeline().addLast("compress", new CompressionEncoder(6, 64)).addLast(new ChannelInboundHandlerAdapter() {
                    @Override
                    public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
                        ctx.close(); // a reset by the client, on purpose
                    }
                });
                ContextShareTest.this.accepted.add(ch);
            }
        }).bind(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0)).sync().channel();
    }

    private Channel connect() throws Exception {
        this.clients.add(new Socket(InetAddress.getLoopbackAddress(), ((InetSocketAddress) this.server.localAddress()).getPort()));
        Channel ch = this.accepted.poll(10, TimeUnit.SECONDS);
        // The initializer runs before the registration is complete.
        ch.eventLoop().submit(() -> { }).sync();
        return ch;
    }

    private static ChannelFuture send(Channel ch, int size) {
        return ch.writeAndFlush(ch.alloc().buffer().writeBytes(Buffers.random(size)));
    }

    private static <T> T on(EventLoop loop, Callable<T> work) throws Exception {
        return loop.submit(work).get(10, TimeUnit.SECONDS);
    }

    private static int compress(ContextShare share, Channel channel, byte[] data) throws Exception {
        byte[] out = new byte[Deflate.zlibBound(data.length)];
        return share.get(channel).zlibCompress(data, 0, data.length, out, 0, out.length);
    }

    private static void waitForLive(long expected) throws InterruptedException {
        for (int i = 0; i < 1000 && NativeCounters.live() != expected; i++) {
            Thread.sleep(5);
        }
        assertEquals(expected, NativeCounters.live(), "open contexts");
    }

    @Test
    void aHundredConnectionsOnFourThreadsNeedFourContexts() throws Exception {
        start(4);
        List<Channel> all = new ArrayList<>();
        for (int i = 0; i < 100; i++) {
            all.add(connect());
        }
        for (Channel ch : all) {
            send(ch, 10).sync();
        }
        assertEquals(0, NativeCounters.live(), "a packet below the threshold needs no context");
        long before = NativeCounters.created();
        for (Channel ch : all) {
            send(ch, 1000).sync();
        }
        assertEquals(4, NativeCounters.live());
        for (Channel ch : all.subList(1, 100)) {
            ch.close().sync();
        }
        waitForLive(1);
        send(all.get(0), 1000).sync();
        assertEquals(4, NativeCounters.created() - before);
        all.get(0).close().sync();
        waitForLive(0);
    }

    /** However the client leaves, and in the middle of whatever. */
    @Test
    void c7_connectionsThatEndAtRandomMomentsLeaveNothing() throws Exception {
        start(3);
        Random random = new Random(5);
        for (int i = 0; i < 150; i++) {
            Channel ch = connect();
            Socket client = this.clients.get(this.clients.size() - 1);
            for (int n = random.nextInt(4); n > 0; n--) {
                send(ch, random.nextInt(200_000));
            }
            switch (random.nextInt(5)) {
                case 0 -> client.close();
                case 1 -> {
                    client.setSoLinger(true, 0); // a reset
                    client.close();
                }
                case 2 -> ch.close();
                case 3 -> {
                    ch.pipeline().remove("compress");
                    client.close();
                }
                default -> ch.eventLoop().execute(() -> {
                    ch.close();
                    send(ch, 5000);
                });
            }
        }
        waitForLive(0);
    }

    /** Netty never removes such a handler. */
    @Test
    void c7_aHandlerAddedAfterTheEndTakesNothing() throws Exception {
        start(1);
        Channel ch = connect();
        ch.close().sync();
        for (int i = 0; ch.isRegistered() && i < 1000; i++) {
            Thread.sleep(5);
        }
        on(ch.eventLoop(), () -> ch.pipeline().addLast(new CompressionEncoder(6, 64)));
        ByteBuf packet = Buffers.counting().buffer().writeBytes(Buffers.random(1000));
        ChannelFuture sent = on(ch.eventLoop(), () -> ch.writeAndFlush(packet)).await();
        assertTrue(sent.cause() instanceof ClosedChannelException, () -> "" + sent.cause());
        assertEquals(0, packet.refCnt());
        assertEquals(0, NativeCounters.live());
    }

    @Test
    void c7_theEndOfAThreadClosesWhatIsLeft() throws Exception {
        start(2);
        EmbeddedChannel registered = new EmbeddedChannel();
        ContextShare forgotten = new ContextShare(6, true);
        on(this.group.next(), () -> forgotten.get(registered));
        assertEquals(1, NativeCounters.live());
        this.group.shutdownGracefully(0, 5, TimeUnit.SECONDS).sync();
        assertTrue(this.group.awaitTermination(10, TimeUnit.SECONDS));
        waitForLive(0);
        forgotten.end();
        assertEquals(0, NativeCounters.live(), "not closed twice");
    }

    @Test
    void aConnectionThatMovesGetsAContextOnItsNewThread() throws Exception {
        start(2);
        Channel moving = connect();
        send(moving, 1000).sync();
        EventLoop old = moving.eventLoop();
        EventLoop next = this.group.next();
        while (next == old) {
            next = this.group.next();
        }
        moving.deregister().sync();
        next.register(moving).sync();
        assertEquals(1, NativeCounters.live(), "the old one, until the next packet");
        long before = NativeCounters.created();
        send(moving, 1000).sync();
        assertEquals(1, NativeCounters.created() - before);
        assertEquals(1, NativeCounters.live(), "the old one is closed");
        moving.close().sync();
        waitForLive(0);
    }

    @Test
    void eachThreadAndEachLevelHasItsOwn() throws Exception {
        start(2);
        EmbeddedChannel channel = new EmbeddedChannel();
        EventLoop a = this.group.next();
        EventLoop b = this.group.next();
        ContextShare one = new ContextShare(6, true);
        ContextShare two = new ContextShare(6, true);
        ContextShare fast = new ContextShare(1, true);
        DeflateContext first = on(a, () -> one.get(channel));
        assertSame(first, on(a, () -> one.get(channel)));
        assertSame(first, on(a, () -> two.get(channel)));
        assertEquals(1, on(a, () -> fast.get(channel)).level());
        one.end();
        assertSame(first, on(a, () -> two.get(channel)), "one user is left");

        assertNotSame(first, on(b, () -> two.get(channel)), "never the context of another thread");
        assertThrows(IllegalStateException.class, () -> first.zlibCompress(new byte[1], 0, 1, new byte[20], 0, 20), "closed by its last user");

        two.end();
        fast.end();
        assertEquals(0, NativeCounters.live());
        assertThrows(ClosedChannelException.class, () -> two.get(channel), "after the end");
    }

    /** For a setting that turns native code off: it must not affect others in the process, or be affected by them. */
    @Test
    void withoutNativeCodeItIsJavaWhateverOthersUse() throws Exception {
        EmbeddedChannel channel = new EmbeddedChannel();
        ContextShare best = new ContextShare(6, true);
        ContextShare java = new ContextShare(6, false);
        ContextShare alsoJava = new ContextShare(6, false);
        DeflateContext first = best.get(channel);
        DeflateContext second = java.get(channel);
        assertNotSame(first, second);
        assertSame(second, alsoJava.get(channel));
        assertEquals(2, NativeCounters.live());
        assertEquals(Deflate.backend().supportsRawAddresses(), best.takesAddresses());
        assertFalse(java.takesAddresses());

        byte[] data = new byte[5000]; // libdeflate and java.util.zip make different streams of it
        for (int i = 0; i < data.length; i++) {
            data[i] = (byte) (i * i % 61);
        }
        assertArrayEquals(compressed(Deflate.javaBackend(), data), compressed(java.get(channel), data));
        assertArrayEquals(compressed(Deflate.backend(), data), compressed(best.get(channel), data));
        best.end();
        assertSame(second, java.get(channel));
        java.end();
        alsoJava.end();
        assertEquals(0, NativeCounters.live());
    }

    private static byte[] compressed(DeflateBackend backend, byte[] data) {
        try (DeflateContext context = backend.createContext(6)) {
            return compressed(context, data);
        }
    }

    private static byte[] compressed(DeflateContext context, byte[] data) {
        byte[] out = new byte[Deflate.zlibBound(data.length)];
        return Arrays.copyOf(out, context.zlibCompress(data, 0, data.length, out, 0, out.length));
    }

    /** Some programs clear Netty's thread-locals themselves. */
    @Test
    void aThreadThatWasClearedGetsANewContext() throws Exception {
        EmbeddedChannel channel = new EmbeddedChannel();
        ContextShare share = new ContextShare(6, true);
        DeflateContext first = share.get(channel);
        FastThreadLocal.removeAll();
        assertEquals(0, NativeCounters.live());
        assertNotSame(first, share.get(channel));
        assertEquals(1, NativeCounters.live());
        share.end();
        share.end();
    }

    /** Shares come and go on two threads and move between them, while both threads compress. */
    @Test
    void twoThreadsNeverUseOneContext() throws Exception {
        start(2);
        EmbeddedChannel channel = new EmbeddedChannel();
        EventLoop[] loops = {this.group.next(), this.group.next()};
        byte[] data = Buffers.random(3000);
        Random random = new Random(9);
        List<ContextShare> shares = new ArrayList<>();
        for (int i = 0; i < 6000; i++) {
            if (shares.size() < 4) {
                shares.add(new ContextShare(1, true));
            }
            ContextShare share = shares.get(random.nextInt(shares.size()));
            int here = random.nextInt(2);
            var other = loops[1 - here].submit(() -> {
                ContextShare another = new ContextShare(1, true);
                int size = compress(another, channel, data);
                another.end();
                return size;
            });
            assertEquals(on(loops[here], () -> compress(share, channel, data)), other.get(10, TimeUnit.SECONDS));
            if (random.nextInt(3) == 0) {
                shares.remove(share);
                share.end(); // from a third thread, after the work: allowed
            }
        }
        shares.forEach(ContextShare::end);
        assertEquals(0, NativeCounters.live());
    }
}
