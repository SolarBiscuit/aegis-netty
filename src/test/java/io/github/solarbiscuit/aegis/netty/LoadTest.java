package io.github.solarbiscuit.aegis.netty;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.BufferedInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.EOFException;
import java.io.IOException;
import java.lang.ref.WeakReference;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.net.SocketAddress;
import java.net.SocketTimeoutException;
import java.nio.ByteBuffer;
import java.nio.channels.SocketChannel;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Queue;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.zip.Deflater;
import java.util.zip.Inflater;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import io.github.solarbiscuit.aegis.deflate.NativeCounters;
import io.github.solarbiscuit.aegis.netty.codec.Buffers;
import io.github.solarbiscuit.aegis.netty.codec.FrameDecoder;
import io.github.solarbiscuit.aegis.netty.codec.FrameEncoder;
import io.github.solarbiscuit.aegis.netty.codec.RejectedDataException;
import io.github.solarbiscuit.aegis.netty.codec.SizeLimits;
import io.github.solarbiscuit.aegis.netty.compression.CompressionDecoder;
import io.github.solarbiscuit.aegis.netty.compression.CompressionEncoder;
import io.github.solarbiscuit.aegis.netty.flush.FlushBatch;
import io.github.solarbiscuit.aegis.netty.flush.FlushHandler;
import io.github.solarbiscuit.aegis.netty.guard.ConnectionGuard;
import io.github.solarbiscuit.aegis.netty.guard.EarlyRefusal;
import io.github.solarbiscuit.aegis.netty.guard.GuardSettings;
import io.github.solarbiscuit.aegis.netty.guard.Offence;
import io.github.solarbiscuit.aegis.netty.guard.SecurityLog;
import io.netty.bootstrap.ServerBootstrap;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.ByteBufAllocator;
import io.netty.buffer.PoolArenaMetric;
import io.netty.buffer.PooledByteBufAllocator;
import io.netty.buffer.UnpooledByteBufAllocator;
import io.netty.channel.Channel;
import io.netty.channel.ChannelFuture;
import io.netty.channel.ChannelFutureListener;
import io.netty.channel.ChannelHandlerAdapter;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInitializer;
import io.netty.channel.ChannelOption;
import io.netty.channel.SimpleChannelInboundHandler;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.channel.socket.nio.NioServerSocketChannel;
import io.netty.channel.socket.nio.NioSocketChannel;
import io.netty.util.concurrent.EventExecutor;

/**
 * All parts together on real connections, most of which misbehave: they stall in the middle of a packet, send garbage, stop reading or are gone at any
 * moment, while a second thread sends bursts. Working clients must not notice, and afterwards nothing may be left.
 * <p>
 * The clients use plain sockets and {@code java.util.zip}, so they do not share a mistake with the library. {@code -Dload.seconds=600} makes a long run,
 * {@code -Dload.seed=...} another one.
 */
@Timeout(value = 1, unit = TimeUnit.HOURS)
class LoadTest {
    private static final int CONNECTIONS = 400;
    private static final int CLIENT_THREADS = 16;
    private static final int THRESHOLD = 256;
    private static final int MAX_FRAME = 200_000;
    private static final int MAX_PACKET = 1 << 20;
    /** Connections that have not logged in, per address. More than there are client threads, so none is refused while places are given back. */
    private static final int PENDING = 32;
    private static final int GOOD_ADDRESSES = 4;
    private static final long SEED = Long.getLong("load.seed", 1);

    // Packets begin with one of these and a number.
    private static final int ECHO = 1;
    private static final int PUSH = 2;
    private static final int FLOOD = 3;
    private static final int KICK = 4;
    private static final int BYE = 5;

    /** One connection as client and server see it. Made by the client before it connects. */
    private static final class Link {
        final InetAddress address;
        final Queue<Offence> offences = new ConcurrentLinkedQueue<>();
        /** The guard has let it in or refused it. */
        final CountDownLatch decided = new CountDownLatch(1);
        final CountDownLatch closed = new CountDownLatch(1);
        volatile boolean refused;
        int port;

        Link(InetAddress address) {
            this.address = address;
        }

        /**
         * Until the server has closed its side. Some systems never tell a server about a client that was gone before it was accepted. Its entry then stays,
         * so that nobody else uses the port: the server could still accept the old connection and take it for the new one.
         */
        void awaitClosed() throws InterruptedException {
            for (int i = 0; i < 300; i++) {
                if (this.closed.await(100, TimeUnit.MILLISECONDS)) {
                    return;
                }
                if (i >= 10 && BY_PORT.get(this.port) == this) {
                    return;
                }
            }
            throw new AssertionError("the server did not close the connection");
        }
    }

    private static final Map<Integer, Link> BY_PORT = new ConcurrentHashMap<>();

    /** Accepts connections and believes that they come from the address in their {@link Link}. */
    public static final class Server extends NioServerSocketChannel {
        @Override
        protected int doReadMessages(List<Object> buf) throws Exception {
            SocketChannel ch = javaChannel().accept();
            if (ch == null) {
                return 0;
            }
            buf.add(new Accepted(this, ch));
            return 1;
        }
    }

    private static final class Accepted extends NioSocketChannel {
        /** Null for a client that was gone before it was accepted: macOS then gives any address and port. */
        final Link link;
        volatile boolean letIn;

        Accepted(Channel parent, SocketChannel socket) {
            super(parent, socket);
            InetAddress real = socket.socket().getInetAddress();
            this.link = real != null && real.isLoopbackAddress() ? BY_PORT.remove(socket.socket().getPort()) : null;
        }

        /** And not the closeFuture, which Netty does not complete when it drops a connection before it has a thread. */
        @Override
        protected void doClose() throws Exception {
            super.doClose();
            if (this.link != null) {
                this.link.refused = !this.letIn;
                this.link.decided.countDown();
                this.link.closed.countDown();
            }
        }

        @Override
        protected SocketAddress remoteAddress0() {
            return this.link == null ? super.remoteAddress0() : new InetSocketAddress(this.link.address, 50_000);
        }
    }

    private final Queue<String> problems = new ConcurrentLinkedQueue<>();
    private final AtomicInteger writes = new AtomicInteger();
    private final AtomicInteger writesDone = new AtomicInteger();
    private final AtomicInteger worked = new AtomicInteger();
    private final AtomicLong pushed = new AtomicLong();
    private final Set<Player> players = ConcurrentHashMap.newKeySet();
    private final Set<Channel> open = ConcurrentHashMap.newKeySet();
    /** Only a part of them, or a long run would collect millions. */
    private final Queue<WeakReference<Channel>> seen = new ConcurrentLinkedQueue<>();
    private SocketAddress server;
    private Channel listener;
    private ConnectionGuard guard;
    /** The guard is asked by {@link EarlyRefusal}, and not in {@code initChannel}. */
    private boolean early;

    // The server.

    private static GuardSettings settings(boolean other) {
        GuardSettings.Builder b = GuardSettings.builder().throttle(1_000_000, Duration.ofSeconds(1), PENDING).banTime(Duration.ofHours(1));
        return (other ? b.slowReaders(1 << 20, 2 << 20, Duration.ofSeconds(20)) : b.slowReaders(3 << 19, 5 << 19, Duration.ofSeconds(30))).build();
    }

    private void initialize(Channel channel) {
        Link link = ((Accepted) channel).link;
        if (link == null) {
            channel.close();
            return;
        }
        this.open.add(channel);
        if (this.seen.size() < 2000) {
            this.seen.add(new WeakReference<>(channel));
        }
        // Netty takes the handlers out a little after the connection has closed, the first one last. Only then has everything been given back.
        channel.pipeline().addFirst(new ChannelHandlerAdapter() {
            @Override
            public void handlerRemoved(ChannelHandlerContext ctx) {
                LoadTest.this.open.remove(channel);
            }
        });
        if (!this.early && !this.guard.connected(channel)) {
            return;
        }
        ((Accepted) channel).letIn = true;
        link.decided.countDown();
        SizeLimits limits = SizeLimits.fixed(MAX_FRAME, MAX_PACKET);
        FlushHandler flush = new FlushHandler();
        Player player = new Player(channel, flush);
        this.guard.limitLogin(channel, Duration.ofHours(1), () -> !player.loggedIn);
        channel.pipeline().addLast(flush, new FrameDecoder(limits, (c, offence, detail) -> {
            link.offences.add(offence);
            this.guard.offence(c, offence, detail);
        }), new FrameEncoder(limits), new CompressionDecoder(limits, (c, offence, detail) -> {
            link.offences.add(offence);
            this.guard.offence(c, offence, detail);
        }, THRESHOLD, true), new CompressionEncoder(6, THRESHOLD), player);
    }

    private final class Player extends SimpleChannelInboundHandler<ByteBuf> {
        private final Channel channel;
        private final FlushHandler flush;
        volatile boolean loggedIn;
        private boolean leaving;
        private int pushes;

        Player(Channel channel, FlushHandler flush) {
            this.channel = channel;
            this.flush = flush;
        }

        @Override
        protected void channelRead0(ChannelHandlerContext ctx, ByteBuf packet) {
            if (!this.loggedIn) {
                this.loggedIn = true;
                LoadTest.this.guard.loggedIn(ctx.channel());
                LoadTest.this.players.add(this);
            }
            switch (packet.getInt(packet.readerIndex())) {
                case ECHO -> send(packet.retain());
                case FLOOD -> {
                    byte[] random = Buffers.random(128 * 1024);
                    for (int i = 0; i < 32; i++) {
                        send(ctx.alloc().buffer().writeBytes(random));
                    }
                }
                case KICK -> {
                    ctx.close();
                    send(packet(ctx.alloc(), PUSH, 0, 5000)); // packets still come for a connection that has just closed
                }
                case BYE -> {
                    this.leaving = true;
                    send(packet(ctx.alloc(), BYE, this.pushes, 600)).addListener(ChannelFutureListener.CLOSE);
                }
                default -> LoadTest.this.problems.add("the server got " + packet);
            }
        }

        /** From the thread that sends bursts, the way that Minecraft does it. */
        void push(int size) {
            this.flush.beforeSend();
            this.channel.eventLoop().execute(() -> {
                if (!this.leaving) {
                    LoadTest.this.pushed.incrementAndGet();
                    send(packet(this.channel.alloc(), PUSH, this.pushes++, size));
                }
            });
        }

        private ChannelFuture send(ByteBuf packet) {
            LoadTest.this.writes.incrementAndGet();
            return this.channel.writeAndFlush(packet).addListener((ChannelFuture f) -> {
                LoadTest.this.writesDone.incrementAndGet();
                if (!f.isSuccess() && !(f.cause() instanceof IOException)) {
                    LoadTest.this.problems.add("a packet failed with " + f.cause());
                }
            });
        }

        @Override
        public void channelInactive(ChannelHandlerContext ctx) {
            LoadTest.this.players.remove(this);
        }

        @Override
        public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
            if (!(cause instanceof RejectedDataException) && !(cause instanceof IOException)) {
                LoadTest.this.problems.add("the server's pipeline: " + cause);
            }
            Link link = ((Accepted) this.channel).link;
            if (cause instanceof RejectedDataException && (link.address.getAddress()[3] & 1) == 0) {
                // Minecraft sends the reason first and closes afterwards. What arrives until then must not count as well.
                ctx.executor().schedule(() -> ctx.close(), 5, TimeUnit.MILLISECONDS);
            } else {
                ctx.close();
            }
        }
    }

    /** The server's tick: bursts for everybody, new settings, a look at the slow ones. */
    private void tick(Random random, FlushBatch batch, int count) {
        batch.release();
        for (Player p : this.players) {
            p.flush.tick();
            this.guard.checkUnsent(p.channel);
            if (random.nextInt(8) > 0) {
                batch.hold(p.flush);
            } else if (random.nextInt(4) == 0) {
                p.flush.hold(); // and forgotten; the next tick ends it
            }
            for (int n = random.nextInt(6); n > 0; n--) {
                p.push(random.nextInt(10) == 0 ? random.nextInt(20_000) : random.nextInt(400));
            }
        }
        batch.release();
        if (count % 16 == 0) {
            this.guard.settings(settings(count % 32 == 0));
        }
    }

    // What the packets contain.

    /** Kind, number, then text that compresses, all of it known from kind, number and size. */
    private static byte[] content(int kind, int number, int size) {
        byte[] bytes = new byte[8 + size];
        ByteBuffer.wrap(bytes).putInt(kind).putInt(number);
        int x = kind * 31 + number * 17 + size;
        for (int i = 8; i < bytes.length; i++) {
            x = x * 1_103_515_245 + 12_345;
            bytes[i] = (byte) ('a' + (x >>> 28));
        }
        return bytes;
    }

    private static ByteBuf packet(ByteBufAllocator alloc, int kind, int number, int size) {
        return alloc.buffer().writeBytes(content(kind, number, size));
    }

    // The clients' side of the protocol, written without the library.

    private static void varInt(ByteArrayOutputStream out, long value) {
        while ((value & ~0x7FL) != 0) {
            out.write((int) (value & 0x7F | 0x80));
            value >>>= 7;
        }
        out.write((int) value);
    }

    private static byte[] zlib(byte[] data) {
        Deflater deflater = new Deflater();
        deflater.setInput(data);
        deflater.finish();
        byte[] out = new byte[data.length + 100];
        int length = deflater.deflate(out);
        deflater.end();
        return Arrays.copyOf(out, length);
    }

    private static byte[] frame(long size, byte[] data) {
        ByteArrayOutputStream inner = new ByteArrayOutputStream();
        varInt(inner, size);
        inner.writeBytes(data);
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        varInt(out, inner.size());
        out.writeBytes(inner.toByteArray());
        return out.toByteArray();
    }

    private static byte[] frame(byte[] packet) {
        return packet.length < THRESHOLD ? frame(0, packet) : frame(packet.length, zlib(packet));
    }

    private static int readVarInt(DataInputStream in) throws IOException {
        int value = 0;
        for (int shift = 0; ; shift += 7) {
            byte b = in.readByte();
            value |= (b & 0x7F) << shift;
            if (b >= 0) {
                return value;
            }
        }
    }

    /** One whole packet. Fails if a single byte on the way is wrong. */
    private static byte[] read(DataInputStream in) throws Exception {
        byte[] frame = new byte[readVarInt(in)];
        in.readFully(frame);
        ByteBuffer buf = ByteBuffer.wrap(frame);
        int size = readVarInt(new DataInputStream(new java.io.ByteArrayInputStream(frame)));
        do {
            // past the size
        } while (buf.get() < 0);
        if (size == 0) {
            return Arrays.copyOfRange(frame, buf.position(), frame.length);
        }
        Inflater inflater = new Inflater();
        try {
            inflater.setInput(buf);
            byte[] packet = new byte[size];
            if (size < THRESHOLD || inflater.inflate(packet) != size || !inflater.finished() || buf.hasRemaining()) {
                throw new AssertionError("compressed data does not have " + size + " bytes");
            }
            return packet;
        } finally {
            inflater.end();
        }
    }

    // The clients.

    private Socket connect(Link link, boolean slow) throws IOException {
        Socket socket;
        while (true) {
            socket = new Socket();
            if (slow) {
                socket.setReceiveBufferSize(16 * 1024);
            }
            socket.bind(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0));
            link.port = socket.getLocalPort();
            if (BY_PORT.putIfAbsent(link.port, link) == null) { // before connecting, or the server could be faster
                break;
            }
            socket.close(); // the port of a client that left before the server has accepted it
        }
        socket.setSoTimeout(30_000);
        socket.setTcpNoDelay(true);
        long start = System.nanoTime();
        try {
            socket.connect(this.server);
        } catch (IOException e) {
            long took = millisSince(start);
            socket.close();
            throw new IOException(e.getMessage() + " after " + took + " ms, " + whyNot(link), e);
        }
        return socket;
    }

    private static long millisSince(long start) {
        return TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
    }

    /** Windows let a connect time out once, and never again in 670,000. This tells a server that is stuck from a system that loses connections. */
    private String whyNot(Link link) {
        String accepted = BY_PORT.get(link.port) == link ? "not accepted by the server" : "accepted by the server";
        long start = System.nanoTime();
        boolean answers = this.listener.eventLoop().submit(() -> { }).awaitUninterruptibly(10, TimeUnit.SECONDS);
        String thread = (answers ? "its thread answers after " : "its thread does not answer for ") + millisSince(start) + " ms";
        start = System.nanoTime();
        String second;
        try (Socket socket = new Socket()) {
            socket.connect(this.server, 10_000);
            second = "works";
        } catch (IOException e) {
            second = "fails too (" + e.getMessage() + ")";
        }
        return accepted + ", " + thread + ", a second connect " + second + " after " + millisSince(start) + " ms";
    }

    /** At random: a normal end, or a reset. */
    private static void leave(Socket socket, Random random) throws IOException {
        if (random.nextBoolean()) {
            socket.setSoLinger(true, 0);
        }
        socket.close();
    }

    private static InetAddress address(int block, int number) throws IOException {
        return InetAddress.getByAddress(new byte[] {(byte) block, (byte) (number >> 16), (byte) (number >> 8), (byte) number});
    }

    private void client(int number) throws Exception {
        Random random = new Random(SEED * 1_000_003 + number);
        InetAddress good = address(100, number % GOOD_ADDRESSES);
        int kind = random.nextInt(20);
        if (kind < 9) {
            works(new Link(good), random);
        } else if (kind < 12) {
            leaves(new Link(good), random);
        } else if (kind < 14) {
            stalls(new Link(good), random);
        } else if (kind < 19) {
            sendsGarbage(address(101, number), random); // an address of its own, because it is banned afterwards
        } else {
            stopsReading(new Link(good));
        }
    }

    /** Must get all answers and all bursts, complete and in order, and then the end of the connection. */
    private void works(Link link, Random random) throws Exception {
        try (Socket socket = connect(link, false)) {
            int packets = 1 + random.nextInt(60);
            int bursts = random.nextInt(9); // it stays for at least this many packets of the bursts, however rarely a system lets the server tick
            int[] sizes = new int[packets];
            ByteArrayOutputStream out = new ByteArrayOutputStream();
            for (int i = 0; i < packets; i++) {
                sizes[i] = random.nextInt(8) == 0 ? random.nextInt(30_000) : random.nextInt(600);
                out.writeBytes(frame(content(ECHO, i, sizes[i])));
                if (random.nextInt(4) == 0) {
                    out.write(0); // an empty frame, which is allowed
                }
            }
            sendInPieces(socket, out.toByteArray(), random);
            DataInputStream in = new DataInputStream(new BufferedInputStream(socket.getInputStream()));
            int echoes = 0;
            int pushes = 0;
            boolean asked = false;
            while (true) {
                if (echoes == packets && pushes >= bursts && !asked) {
                    socket.getOutputStream().write(frame(content(BYE, 0, 0)));
                    asked = true;
                }
                byte[] packet = read(in);
                ByteBuffer head = ByteBuffer.wrap(packet);
                int kind = head.getInt();
                int number = head.getInt();
                if (!Arrays.equals(packet, content(kind, number, packet.length - 8))) {
                    throw new AssertionError("packet " + kind + "/" + number + " has other bytes");
                }
                switch (kind) {
                    case ECHO -> {
                        assertEquals(echoes, number, "answers in order");
                        assertEquals(sizes[echoes++], packet.length - 8);
                    }
                    case PUSH -> assertEquals(pushes++, number, "bursts in order");
                    case BYE -> {
                        assertEquals(packets, echoes);
                        assertEquals(pushes, number, "packets of the bursts");
                        assertEquals(-1, in.read(), "the end");
                        assertEquals(List.of(), List.copyOf(link.offences));
                        this.worked.incrementAndGet();
                        return;
                    }
                    default -> throw new AssertionError("packet of kind " + kind);
                }
            }
        }
    }

    private static void sendInPieces(Socket socket, byte[] bytes, Random random) throws IOException {
        for (int at = 0; at < bytes.length; ) {
            int n = Math.min(bytes.length - at, 1 + random.nextInt(random.nextBoolean() ? 20 : 50_000));
            socket.getOutputStream().write(bytes, at, n);
            at += n;
        }
    }

    /** Gone at any moment, perhaps before the server has accepted it, perhaps thrown out by the server. */
    private void leaves(Link link, Random random) throws Exception {
        Socket socket = connect(link, false);
        try {
            for (int n = random.nextInt(6); n > 0; n--) {
                socket.getOutputStream().write(frame(content(ECHO, n, random.nextInt(50_000))));
            }
            if (random.nextInt(3) == 0) {
                socket.getOutputStream().write(frame(content(KICK, 0, 0)));
            }
            if (random.nextBoolean()) {
                socket.setSoTimeout(1 + random.nextInt(10));
                socket.getInputStream().read(new byte[1000]);
            }
        } catch (IOException e) {
            // The server was faster.
        }
        leave(socket, random);
        link.awaitClosed();
    }

    /** Stops in the middle of a length, a frame or the compressed data, and goes away after a while. */
    private void stalls(Link link, Random random) throws Exception {
        Socket socket = connect(link, false);
        byte[] whole = frame(content(ECHO, 0, 200 + random.nextInt(100_000)));
        socket.getOutputStream().write(whole, 0, random.nextInt(4) == 0 ? 1 : 1 + random.nextInt(whole.length - 1));
        Thread.sleep(random.nextInt(30));
        assertEquals(List.of(), List.copyOf(link.offences), "a slow line is no offence");
        leave(socket, random);
        link.awaitClosed();
    }

    /** Is thrown out for the right reason and only once, and does not get in again. */
    private void sendsGarbage(InetAddress address, Random random) throws Exception {
        Link link = new Link(address);
        byte[] text = content(ECHO, 0, 300 + random.nextInt(20_000));
        byte[] damaged = zlib(text);
        Offence expected;
        byte[] garbage;
        switch (random.nextInt(9)) {
            case 0 -> {
                expected = Offence.BAD_FRAME;
                garbage = Buffers.bytes(0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0x01);
            }
            case 1 -> {
                expected = Offence.BAD_FRAME;
                garbage = Buffers.bytes(0xFF, 0xFF, 0xFF, 0xFF, 0x0F); // -1
            }
            case 2 -> {
                expected = Offence.OVERSIZED_FRAME;
                garbage = Buffers.varInt(MAX_FRAME + 1 + random.nextInt(1 << 30));
            }
            case 3 -> {
                expected = Offence.COMPRESSION_BOMB;
                garbage = frame(MAX_PACKET + 1 + random.nextInt(1 << 30), damaged);
            }
            case 4 -> {
                expected = Offence.COMPRESSION_BOMB;
                garbage = frame(MAX_PACKET, new byte[] {0x78, 0x01, 1, 2, 3});
            }
            case 5 -> {
                expected = Offence.BAD_COMPRESSION;
                damaged[damaged.length - 1 - random.nextInt(4)] ^= 1 << random.nextInt(8); // the checksum
                garbage = frame(text.length, damaged);
            }
            case 6 -> {
                expected = Offence.BAD_COMPRESSION;
                garbage = frame(text.length, Arrays.copyOf(damaged, damaged.length - 1 - random.nextInt(damaged.length / 2)));
            }
            case 7 -> {
                expected = Offence.BAD_COMPRESSION;
                garbage = frame(text.length + (random.nextBoolean() ? 1 : -1), damaged);
            }
            default -> {
                expected = Offence.PRESET_DICTIONARY;
                damaged[1] |= 0x20;
                garbage = frame(text.length, damaged);
            }
        }
        try (Socket socket = connect(link, false)) {
            try {
                for (int n = random.nextInt(4); n > 0; n--) {
                    socket.getOutputStream().write(frame(content(ECHO, n, random.nextInt(2000))));
                }
                for (int i = 0; i < 5; i++) {
                    socket.getOutputStream().write(garbage); // the first is one too many already
                    Thread.sleep(1); // or all of it would arrive as one read, and go with the first
                }
                byte[] rest = new byte[10_000];
                while (socket.getInputStream().read(rest) >= 0) {
                    // the answers to the good packets
                }
            } catch (SocketTimeoutException e) {
                throw new AssertionError("not thrown out for " + expected, e);
            } catch (IOException e) {
                // a reset: the server had not read everything
            }
        }
        link.awaitClosed();
        assertEquals(List.of(expected), List.copyOf(link.offences));

        Link again = new Link(address);
        try (Socket socket = connect(again, false)) {
            assertTrue(again.decided.await(30, TimeUnit.SECONDS), "never accepted");
            assertTrue(again.refused, "a banned address got in");
            assertEquals(-1, socket.getInputStream().read());
        } catch (SocketTimeoutException e) {
            throw new AssertionError("banned, but not refused", e);
        } catch (IOException e) {
            // a reset
        }
        again.awaitClosed();
    }

    /** Asks for more than it takes. */
    private void stopsReading(Link link) throws Exception {
        try (Socket socket = connect(link, true)) {
            socket.getOutputStream().write(frame(content(FLOOD, 0, 0)));
            assertTrue(link.closed.await(30, TimeUnit.SECONDS), "a client that does not read stays connected");
        }
    }

    // The test.

    private void run(ByteBufAllocator alloc) throws Exception {
        long seconds = Long.getLong("load.seconds", 0);
        long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(seconds);
        NioEventLoopGroup group = new NioEventLoopGroup(3);
        try (SecurityLog log = new SecurityLog(line -> { }, null)) {
            this.guard = new ConnectionGuard(settings(false), log);
            Channel listener = new ServerBootstrap().group(group).channel(Server.class).handler(this.early ? new EarlyRefusal(this.guard) : new ChannelHandlerAdapter() { }).option(ChannelOption.SO_BACKLOG, 256)
                    .childOption(ChannelOption.ALLOCATOR, alloc).childOption(ChannelOption.SO_SNDBUF, 64 * 1024).childHandler(new ChannelInitializer<Channel>() {
                        @Override
                        protected void initChannel(Channel channel) {
                            initialize(channel);
                        }
                    }).bind(InetAddress.getLoopbackAddress(), 0).sync().channel();
            this.listener = listener;
            this.server = listener.localAddress();

            AtomicInteger next = new AtomicInteger();
            List<Thread> clients = new ArrayList<>();
            for (int i = 0; i < CLIENT_THREADS; i++) {
                Thread t = new Thread(() -> {
                    int number;
                    while ((number = next.getAndIncrement()) < CONNECTIONS || System.nanoTime() < end) {
                        try {
                            client(number);
                        } catch (Throwable e) {
                            StackTraceElement at = Arrays.stream(e.getStackTrace()).filter(s -> s.getClassName().equals(LoadTest.class.getName())).findFirst().orElse(null);
                            this.problems.add("client " + number + ": " + (e instanceof EOFException ? "the connection ended too early" : e.toString()) + " at " + at);
                        }
                        if (!this.problems.isEmpty()) {
                            return; // the others finish what they do. More clients would only wait for the same thing
                        }
                    }
                }, "client " + i);
                clients.add(t);
                t.start();
            }
            Random random = new Random(SEED);
            FlushBatch batch = new FlushBatch();
            int ticks = 0;
            while (clients.stream().anyMatch(Thread::isAlive)) {
                tick(random, batch, ticks++);
                Thread.sleep(1);
            }
            assertEquals(List.of(), List.copyOf(this.problems), "seed " + SEED);
            assertTrue(this.worked.get() > CONNECTIONS / 4 && this.pushed.get() > CONNECTIONS, this.worked + " clients worked, " + this.pushed + " packets in bursts");

            allClosed(group);
            assertEquals(this.writes.get(), this.writesDone.get(), "every write has an end");
            assertEquals(0, NativeCounters.live(), "contexts after the last connection");
            everyPlaceIsFree(group);
            nothingIsRemembered();
            listener.close().sync();
        } finally {
            group.shutdownGracefully(0, 5, TimeUnit.SECONDS).sync();
            assertTrue(group.awaitTermination(10, TimeUnit.SECONDS));
        }
        if (seconds > 0) {
            System.out.println("load: " + this.worked + " clients worked, " + this.writes + " packets, " + this.pushed + " of them in bursts");
        }
    }

    private void allClosed(NioEventLoopGroup group) throws Exception {
        for (int i = 0; i < 1000 && !this.open.isEmpty(); i++) {
            Thread.sleep(10);
        }
        assertEquals(Set.of(), this.open, "connections that are still open");
        for (EventExecutor thread : group) {
            thread.submit(() -> { }).sync(); // what closing has queued
        }
    }

    /** A connection that still counted as not logged in would take the place of a player. */
    private void everyPlaceIsFree(NioEventLoopGroup group) throws Exception {
        List<Socket> sockets = new ArrayList<>();
        try {
            for (int a = 0; a < GOOD_ADDRESSES; a++) {
                for (int i = 0; i < PENDING; i++) {
                    sockets.add(connect(new Link(address(100, a)), false));
                }
            }
            int all = GOOD_ADDRESSES * PENDING;
            for (int i = 0; i < 500 && this.open.size() < all; i++) {
                Thread.sleep(10);
            }
            assertEquals(all, this.open.stream().filter(Channel::isOpen).count(), "connections that find a place");
        } finally {
            for (Socket s : sockets) {
                s.close();
            }
        }
        allClosed(group);
    }

    /** A closed connection that something still refers to stays in memory with everything it had. */
    private void nothingIsRemembered() throws InterruptedException {
        long left = this.seen.size();
        for (int i = 0; i < 100 && left > 0; i++) {
            System.gc();
            Thread.sleep(10);
            left = this.seen.stream().filter(r -> r.get() != null).count();
        }
        assertEquals(0, left, "closed connections that are still in memory");
    }

    @Test
    void everythingIsReleasedToTheByte() throws Exception {
        UnpooledByteBufAllocator alloc = Buffers.counting();
        run(alloc);
        Buffers.assertAllReleased(alloc);
    }

    /** A pool hands out the same buffer objects again and again, so a buffer that is used after its release gets noticed here (NTY-001). */
    @Test
    void theSameWithBuffersFromAPool() throws Exception {
        PooledByteBufAllocator alloc = new PooledByteBufAllocator(true);
        this.early = true;
        run(alloc);
        List<PoolArenaMetric> arenas = new ArrayList<>(alloc.metric().directArenas());
        arenas.addAll(alloc.metric().heapArenas());
        assertEquals(0, arenas.stream().mapToLong(PoolArenaMetric::numActiveAllocations).sum(), "buffers that were not released");
    }
}
