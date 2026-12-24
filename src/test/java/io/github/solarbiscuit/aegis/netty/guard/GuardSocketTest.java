package io.github.solarbiscuit.aegis.netty.guard;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.InputStream;
import java.lang.ref.WeakReference;
import java.net.ConnectException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.net.SocketException;
import java.nio.channels.SocketChannel;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import io.netty.bootstrap.ServerBootstrap;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.Channel;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInboundHandlerAdapter;
import io.netty.channel.ChannelInitializer;
import io.netty.channel.ChannelOption;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.channel.socket.nio.NioServerSocketChannel;
import io.netty.channel.socket.nio.NioSocketChannel;

/** Real connections. The server believes that they come from 203.0.113.7, because this computer's own addresses are never limited. */
@Timeout(20)
class GuardSocketTest {
    private static final int MIB = 1 << 20;
    private static final InetSocketAddress FAKE = new InetSocketAddress("203.0.113.7", 50_000);

    /** Accepts connections and gives them the address {@link #FAKE}. */
    public static final class Server extends NioServerSocketChannel {
        @Override
        protected int doReadMessages(List<Object> buf) throws Exception {
            SocketChannel ch = javaChannel().accept();
            if (ch == null) {
                return 0;
            }
            buf.add(new NioSocketChannel(this, ch) {
                @Override
                protected java.net.SocketAddress remoteAddress0() {
                    return FAKE;
                }
            });
            return 1;
        }
    }

    private final List<String> console = Collections.synchronizedList(new ArrayList<>());
    private final BlockingQueue<Channel> accepted = new LinkedBlockingQueue<>();
    private final List<Socket> clients = new ArrayList<>();
    private NioEventLoopGroup group;
    private Channel listener;
    private ConnectionGuard guard;
    /** Refuse before the connection gets a pipeline and a thread. */
    private volatile boolean early;
    private volatile boolean checked;

    @BeforeEach
    void start() throws Exception {
        this.group = new NioEventLoopGroup(1);
        this.guard = new ConnectionGuard(GuardSettings.builder().build(), new SecurityLog(this.console::add, null), ConnectionThrottle.clock(), 20);
        this.listener = new ServerBootstrap().group(this.group).channel(Server.class).handler(new ChannelInboundHandlerAdapter() {
            @Override
            public void channelRead(ChannelHandlerContext ctx, Object msg) {
                if (!GuardSocketTest.this.early || GuardSocketTest.this.guard.connected((Channel) msg)) {
                    ctx.fireChannelRead(msg);
                }
            }
        }).childOption(ChannelOption.SO_SNDBUF, 16 * 1024).childHandler(new ChannelInitializer<Channel>() {
            @Override
            protected void initChannel(Channel ch) {
                if (GuardSocketTest.this.checked && !GuardSocketTest.this.early && !GuardSocketTest.this.guard.connected(ch)) {
                    return;
                }
                GuardSocketTest.this.accepted.add(ch);
            }
        }).bind(InetAddress.getLoopbackAddress(), 0).sync().channel();
    }

    @AfterEach
    void stop() throws Exception {
        for (Socket s : this.clients) {
            s.close();
        }
        for (Channel c : this.accepted) {
            c.close().sync();
        }
        this.listener.close().sync();
        this.group.shutdownGracefully(0, 1, TimeUnit.SECONDS).sync();
    }

    private Socket connect() throws Exception {
        Socket client = new Socket();
        this.clients.add(client);
        client.setReceiveBufferSize(16 * 1024); // before connecting, so that the window is small from the start
        client.setSoTimeout(5000);
        client.connect(this.listener.localAddress());
        return client;
    }

    private void onNetty() throws Exception {
        this.group.submit(() -> {
        }).sync();
    }

    private void flood() throws Exception {
        this.checked = true;
        for (int i = 0; i < 8; i++) {
            connect();
        }
        for (int i = 0; i < 40; i++) {
            // It can come so early that connecting already fails with it.
            SocketException reset = assertThrows(SocketException.class, () -> connect().getInputStream().read(), "reset, not the usual end");
            assertFalse(reset instanceof ConnectException, "the server still listens");
        }
        assertEquals(8, this.accepted.size(), "the others never got a pipeline");
        // The connections that were let in close, and there is room again.
        this.clients.forEach(s -> {
            try {
                s.close();
            } catch (java.io.IOException e) {
                throw new AssertionError(e);
            }
        });
        for (Channel c : this.accepted) {
            assertTrue(c.closeFuture().await(5, TimeUnit.SECONDS));
        }
        this.accepted.clear();
        this.guard.settings(GuardSettings.builder().throttle(1000, Duration.ofSeconds(3), 8).build());
        long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (this.accepted.size() < 8 && System.nanoTime() < end) {
            try {
                connect();
            } catch (SocketException e) {
                // Refused: not every place is free again yet.
            }
            Thread.sleep(5);
        }
        assertEquals(8, this.accepted.size());
    }

    @Test
    void aFloodIsResetAndLeavesNothingBehind() throws Exception {
        flood();
    }

    @Test
    void aFloodCanBeRefusedBeforeItGetsAPipeline() throws Exception {
        this.early = true;
        flood();
    }

    @Test
    void aClientThatOnlyTricklesIsClosedAtItsTime() throws Exception {
        Socket client = connect();
        Channel server = this.accepted.poll(5, TimeUnit.SECONDS);
        this.guard.limitLogin(server, Duration.ofMillis(200), () -> true);
        assertThrows(SocketException.class, () -> {
            for (int i = 0; i < 1000; i++) {
                client.getOutputStream().write(1);
                Thread.sleep(5);
            }
        });
        assertTrue(server.closeFuture().await(5, TimeUnit.SECONDS));
        onNetty();
        assertEquals(1, this.console.size());
        assertTrue(this.console.get(0).contains("PRE_LOGIN_TIMEOUT"));
    }

    /** The timer would keep the connection's objects in memory until its time is up. */
    @Test
    void aClosedConnectionLeavesNoTimer() throws Exception {
        connect().close();
        Channel server = this.accepted.poll(5, TimeUnit.SECONDS);
        WeakReference<Object> whileOpenOrJustClosed = limitLogin(server);
        assertTrue(server.close().await(5, TimeUnit.SECONDS));
        WeakReference<Object> afterwards = limitLogin(server);
        onNetty();
        for (int i = 0; i < 100 && (whileOpenOrJustClosed.get() != null || afterwards.get() != null); i++) {
            System.gc();
            Thread.sleep(10);
        }
        assertEquals(null, whileOpenOrJustClosed.get());
        assertEquals(null, afterwards.get());
    }

    /** With a time limit that never ends; the result shows whether it is still remembered. */
    private WeakReference<Object> limitLogin(Channel channel) {
        Object player = new Object();
        this.guard.limitLogin(channel, Duration.ofHours(1), () -> player.hashCode() != 0);
        return new WeakReference<>(player);
    }

    // Slow readers: a look every 20 ms, closed after 300 ms without a byte.

    private Socket slowClient;
    private Channel slow;

    private void slowReaders(long soft, long hard) throws Exception {
        this.guard.settings(GuardSettings.builder().slowReaders(soft, hard, Duration.ofMillis(300)).build());
        this.slowClient = connect();
        this.slow = this.accepted.take();
        onNetty();
    }

    private ByteBuf send(int packets, int bytes) throws Exception {
        ByteBuf data = Unpooled.directBuffer(bytes).writeZero(bytes);
        for (int i = 0; i < packets; i++) {
            this.slow.write(data.retainedDuplicate());
        }
        this.slow.flush();
        onNetty();
        return data;
    }

    private void read(long bytes, long pauseMillis) throws Exception {
        InputStream in = this.slowClient.getInputStream();
        byte[] chunk = new byte[32 * 1024];
        for (long left = bytes; left > 0; ) {
            int n = in.read(chunk, 0, (int) Math.min(chunk.length, left));
            assertTrue(n > 0, "the connection ended with " + left + " bytes to go: " + this.console);
            left -= n;
            if (pauseMillis > 0) {
                Thread.sleep(pauseMillis);
            }
        }
    }

    @Test
    void aClientThatStopsReadingIsClosedAndItsPacketsAreReleased() throws Exception {
        slowReaders(MIB, 64 * MIB);
        ByteBuf data = send(8, MIB);
        long start = System.nanoTime();
        this.guard.checkUnsent(this.slow);
        this.guard.checkUnsent(this.slow);
        assertTrue(this.guard.isWatching(this.slow));
        assertTrue(this.slow.closeFuture().await(10, TimeUnit.SECONDS), "closed");
        assertTrue(System.nanoTime() - start > 250_000_000, "not too early");
        onNetty();
        assertEquals(1, this.console.size(), this.console::toString);
        assertTrue(this.console.get(0).startsWith("Connection from 203.0.113.7 refused/closed: SLOW_READER - nothing taken for 0 s, "), this.console.get(0));
        assertFalse(this.guard.isWatching(this.slow));
        assertEquals(1, data.refCnt(), "every packet that was not sent is released");
        data.release();
        this.guard.checkUnsent(this.slow); // on a closed connection
    }

    @Test
    void aSlowClientThatKeepsReadingStays() throws Exception {
        slowReaders(MIB, 64 * MIB);
        ByteBuf data = send(8, MIB);
        this.guard.checkUnsent(this.slow);
        for (int i = 0; i < 24; i++) { // with pauses, and all together much longer than a stall may take
            read(MIB / 8, 0);
            Thread.sleep(60);
        }
        assertTrue(this.guard.isWatching(this.slow), "still behind");
        read(5L * MIB, 0);
        for (int i = 0; i < 200 && this.guard.isWatching(this.slow); i++) {
            Thread.sleep(10);
        }
        assertFalse(this.guard.isWatching(this.slow), "caught up");
        assertTrue(this.slow.isOpen());
        assertEquals(List.of(), this.console);
        assertEquals(1, data.refCnt());
        data.release();
    }

    /** A Netty thread that is stuck sends nothing either. That is not the client's fault. */
    @Test
    void aBusyNettyThreadIsNotASlowClient() throws Exception {
        slowReaders(MIB, 64 * MIB);
        ByteBuf data = send(8, MIB);
        this.guard.checkUnsent(this.slow);
        this.group.execute(() -> {
            try {
                Thread.sleep(900);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        });
        read(8L * MIB, 0);
        assertEquals(List.of(), this.console);
        assertTrue(this.slow.isOpen());
        data.release();
    }

    @Test
    void aboveTheHardLimitEvenAReaderIsClosed() throws Exception {
        slowReaders(MIB, 4 * MIB);
        ByteBuf data = send(8, MIB);
        this.guard.checkUnsent(this.slow);
        assertTrue(this.slow.closeFuture().await(250, TimeUnit.MILLISECONDS), "at the first look");
        onNetty();
        assertTrue(this.console.get(0).endsWith(" bytes waiting, limit " + 4 * MIB), this.console.get(0));
        assertEquals(1, data.refCnt());
        data.release();
    }

    @Test
    void littleWaitingDataIsNotWatched() throws Exception {
        slowReaders(16 * MIB, 64 * MIB);
        ByteBuf data = send(8, MIB);
        this.guard.checkUnsent(this.slow);
        assertFalse(this.guard.isWatching(this.slow));
        this.guard.settings(GuardSettings.builder().noSlowReaders().slowReaders(MIB, 64 * MIB, Duration.ofMillis(300)).build());
        this.guard.checkUnsent(this.slow);
        assertTrue(this.guard.isWatching(this.slow));
        this.guard.settings(GuardSettings.builder().slowReaders(MIB, 64 * MIB, Duration.ofMillis(300)).noSlowReaders().build());
        for (int i = 0; i < 200 && this.guard.isWatching(this.slow); i++) {
            Thread.sleep(10);
        }
        assertFalse(this.guard.isWatching(this.slow), "turned off");
        assertTrue(this.slow.isOpen(), "and not closed");
        this.guard.checkUnsent(this.slow);
        assertFalse(this.guard.isWatching(this.slow));
        data.release();
    }

    /** Never limited and never in the file, but a player must not vanish without a word. */
    @Test
    void aTrustedSlowReaderIsMentionedToo() throws Exception {
        slowReaders(MIB, 4 * MIB);
        this.guard.settings(GuardSettings.builder().slowReaders(MIB, 4 * MIB, Duration.ofMillis(300)).trusted(List.of(AddressBlock.parse("203.0.113.0/24"))).build());
        ByteBuf data = send(8, MIB);
        this.guard.checkUnsent(this.slow);
        assertTrue(this.slow.closeFuture().await(5, TimeUnit.SECONDS));
        onNetty();
        assertTrue(this.console.get(0).startsWith("Connection from 203.0.113.7 refused/closed: SLOW_READER - "), this.console::toString);
        data.release();
    }
}
