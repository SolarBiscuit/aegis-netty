package io.github.solarbiscuit.aegis.netty.flush;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.Channel;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelOutboundHandlerAdapter;
import io.netty.channel.ChannelPromise;
import io.netty.channel.DefaultEventLoop;
import io.netty.channel.embedded.EmbeddedChannel;
import io.netty.channel.local.LocalChannel;
import io.netty.util.ReferenceCountUtil;

/**
 * With a real Netty thread that can be kept busy, because what matters is what happens while the packets of a hold are still
 * queued. The test's thread is the one that sends.
 */
@Timeout(20)
class FlushHandlerTest {
    /** The socket: "w10" for 10 bytes, "F" for a flush. */
    private final List<String> socket = Collections.synchronizedList(new ArrayList<>());
    private final FlushHandler handler = new FlushHandler();
    /** Opened again after the test: a failed assertion must not leave the thread stuck. */
    private final List<CountDownLatch> latches = new ArrayList<>();
    /** Runs once, on the thread that queues the next task, just before it is queued. */
    private final AtomicReference<Runnable> beforeQueued = new AtomicReference<>();
    private final DefaultEventLoop netty = new DefaultEventLoop() {
        @Override
        public void execute(Runnable task) {
            Runnable first = FlushHandlerTest.this.beforeQueued.getAndSet(null);
            if (first != null) {
                first.run();
            }
            super.execute(task);
        }
    };
    private final Channel channel = new LocalChannel();

    private final class Socket extends ChannelOutboundHandlerAdapter {
        @Override
        public void write(ChannelHandlerContext ctx, Object msg, ChannelPromise promise) {
            FlushHandlerTest.this.socket.add(msg instanceof ByteBuf ? "w" + ((ByteBuf) msg).readableBytes() : msg.toString());
            ReferenceCountUtil.release(msg);
            promise.setSuccess();
        }

        @Override
        public void flush(ChannelHandlerContext ctx) {
            FlushHandlerTest.this.socket.add("F");
        }

        @Override
        public void close(ChannelHandlerContext ctx, ChannelPromise promise) {
            FlushHandlerTest.this.socket.add("close");
            ctx.close(promise);
        }
    }

    @BeforeEach
    void open() throws Exception {
        this.channel.pipeline().addLast(new Socket(), this.handler);
        this.netty.register(this.channel).sync();
    }

    @AfterEach
    void close() throws Exception {
        this.latches.forEach(CountDownLatch::countDown);
        if (!this.netty.isShuttingDown()) {
            this.channel.close().sync();
        }
        this.netty.shutdownGracefully(0, 1, TimeUnit.SECONDS).sync();
    }

    /** Blocks the Netty thread until the latch is opened. */
    private CountDownLatch busy() throws InterruptedException {
        CountDownLatch latch = new CountDownLatch(1);
        CountDownLatch started = new CountDownLatch(1);
        this.latches.add(latch);
        this.netty.execute(() -> {
            started.countDown();
            try {
                latch.await();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        });
        started.await();
        return latch;
    }

    private void send(int bytes) {
        this.handler.beforeSend();
        this.netty.execute(() -> this.channel.writeAndFlush(Unpooled.wrappedBuffer(new byte[bytes])));
    }

    /** What has reached the socket since the last call, once everything queued is done. */
    private List<String> drain() throws Exception {
        this.netty.submit(() -> {
        }).sync();
        List<String> seen = List.copyOf(this.socket);
        this.socket.clear();
        return seen;
    }

    private static long flushes(List<String> socket) {
        return socket.stream().filter("F"::equals).count();
    }

    private static void onAnotherThread(Runnable what) throws InterruptedException {
        Thread other = new Thread(what);
        other.start();
        other.join();
    }

    @Test
    void aHundredPacketsStillQueuedAtTheEndNeedOneFlush() throws Exception {
        CountDownLatch busy = busy();
        assertTrue(this.handler.hold());
        for (int i = 0; i < 100; i++) {
            send(i);
        }
        this.handler.release();
        busy.countDown();
        List<String> expected = new ArrayList<>();
        for (int i = 0; i < 100; i++) {
            expected.add("w" + i);
        }
        expected.add("F");
        assertEquals(expected, drain(), "C4: in order");
    }

    @Test
    void anIdleConnectionIsNotWoken() throws Exception {
        CountDownLatch busy = busy();
        int before = this.netty.pendingTasks();
        for (int tick = 0; tick < 20; tick++) {
            assertTrue(this.handler.hold());
            this.handler.release();
            this.handler.tick();
        }
        assertEquals(before, this.netty.pendingTasks());
        busy.countDown();
        assertEquals(List.of(), drain());
    }

    @Test
    void aHoldQueuesTwoTasksHoweverManyPackets() throws Exception {
        CountDownLatch busy = busy();
        int before = this.netty.pendingTasks();
        this.handler.hold();
        for (int i = 0; i < 10; i++) {
            send(1);
        }
        this.handler.release();
        this.handler.release();
        assertEquals(before + 12, this.netty.pendingTasks());
        busy.countDown();
    }

    @Test
    void onlyThePacketsOfTheHoldAreHeld() throws Exception {
        CountDownLatch busy = busy();
        send(1);
        this.handler.hold();
        send(2);
        send(3);
        this.handler.release();
        send(4);
        this.handler.hold();
        send(5);
        send(6);
        this.handler.release();
        busy.countDown();
        assertEquals(List.of("w1", "F", "w2", "w3", "F", "w4", "F", "w5", "w6", "F"), drain());
    }

    @Test
    void aHoldInsideAHoldBelongsToTheOuterOne() throws Exception {
        CountDownLatch busy = busy();
        FlushBatch outer = new FlushBatch();
        FlushBatch inner = new FlushBatch();
        outer.hold(this.handler);
        send(1);
        inner.hold(this.handler);
        send(2);
        inner.release();
        send(3);
        outer.release();
        outer.release(); // nothing left in it
        busy.countDown();
        assertEquals(List.of("w1", "w2", "w3", "F"), drain());
    }

    @Test
    void aBatchHoldsAnyNumberOfConnectionsAndForgetsThem() throws Exception {
        FlushBatch batch = new FlushBatch();
        List<FlushHandler> many = new ArrayList<>();
        for (int i = 0; i < 100; i++) {
            many.add(new FlushHandler());
        }
        for (int round = 0; round < 2; round++) {
            many.forEach(batch::hold);
            for (FlushHandler h : many) {
                assertFalse(h.hold(), "held by the batch");
            }
            batch.release();
            for (FlushHandler h : many) {
                assertTrue(h.hold(), "released by the batch");
                h.release();
            }
        }
        assertTrue(many.get(0).hold());
        batch.release();
        assertFalse(many.get(0).hold(), "the batch no longer knows it");
    }

    @Test
    void aLongBurstStartsToArriveBeforeItEnds() throws Exception {
        this.handler.hold();
        send(64 * 1024 - 1);
        assertEquals(List.of("w65535"), drain());
        send(1);
        assertEquals(List.of("w1", "F"), drain(), "64 KiB");
        send(64 * 1024 - 1);
        assertEquals(List.of("w65535"), drain(), "counted from the start again");
        this.handler.release();
        assertEquals(List.of("F"), drain());
        this.handler.hold();
        send(64 * 1024 - 1);
        assertEquals(List.of("w65535"), drain(), "and again after a hold");
        this.handler.release();
        drain();
        this.channel.write(Unpooled.wrappedBuffer(new byte[64 * 1024 - 1]));
        this.handler.hold();
        send(1);
        assertEquals(List.of("w65535", "w1", "F"), drain(), "what was waiting before the hold counts");
        this.handler.release();
    }

    @Test
    void whatIsHeldGoesOutBeforeTheConnectionCloses() throws Exception {
        this.handler.hold();
        send(10);
        this.channel.close().sync();
        this.handler.release();
        this.handler.tick();
        assertEquals(List.of("w10", "F", "close"), drain());
    }

    @Test
    void closingDoesNotSendWhatNobodyFlushed() throws Exception {
        this.handler.hold();
        send(5);
        this.handler.release();
        assertEquals(List.of("w5", "F"), drain());
        this.channel.write(Unpooled.wrappedBuffer(new byte[10]));
        this.channel.close();
        assertEquals(List.of("w10", "close"), drain().subList(0, 2), "as without the handler");
    }

    @Test
    void removingTheHandlerLeavesNothingBehind() throws Exception {
        this.handler.hold();
        send(10);
        drain();
        this.channel.pipeline().remove(this.handler);
        assertEquals(List.of("F"), drain());
        CountDownLatch busy = busy();
        this.handler.release();
        int before = this.netty.pendingTasks();
        this.handler.tick();
        this.handler.tick();
        assertEquals(before, this.netty.pendingTasks(), "tick() has nothing to do any more");
        busy.countDown();
        send(20);
        assertEquals(List.of("w20", "F"), drain());
    }

    @Test
    void aForgottenHoldEndsWithTheNextTick() throws Exception {
        this.handler.hold();
        send(10);
        assertEquals(List.of("w10"), drain());
        onAnotherThread(this.handler::tick);
        assertEquals(List.of("F"), drain());
        send(20);
        assertEquals(List.of("w20", "F"), drain(), "no longer held");
        assertTrue(this.handler.hold(), "and can be held again");
        this.handler.release();
    }

    @Test
    void otherThreadsAreCoveredByAHoldButDoNotStartIt() throws Exception {
        this.handler.hold();
        onAnotherThread(() -> send(1));
        assertEquals(List.of("w1", "F"), drain(), "the hold has sent nothing yet");
        send(2);
        onAnotherThread(() -> {
            assertFalse(this.handler.hold());
            send(3);
        });
        this.handler.release();
        assertEquals(List.of("w2", "w3", "F"), drain());
    }

    @Test
    void aBeginThatIsQueuedAfterTheEndIsUndoneByTheNextTick() throws Exception {
        this.handler.hold();
        this.beforeQueued.set(this.handler::tick); // another thread's tick, just before the begin is queued
        send(10);
        assertEquals(List.of("w10"), drain(), "stuck");
        this.handler.tick();
        assertEquals(List.of("F"), drain());
        send(20);
        assertEquals(List.of("w20", "F"), drain());
    }

    @Test
    void nobodyCanHoldBeforeTheEndIsQueued() throws Exception {
        AtomicReference<Boolean> taken = new AtomicReference<>();
        this.handler.hold();
        send(1);
        this.beforeQueued.set(() -> taken.set(this.handler.hold()));
        this.handler.release();
        assertEquals(false, taken.get(), "its begin would be undone by our end");
        assertTrue(this.handler.hold());
        this.handler.release();
    }

    @Test
    void tickFlushesWhatNobodyFlushed() throws Exception {
        this.handler.tick();
        assertEquals(List.of(), drain(), "nothing was written");
        this.channel.write(Unpooled.wrappedBuffer(new byte[100]));
        assertEquals(List.of("w100"), drain());
        this.handler.tick();
        assertEquals(List.of("F"), drain());
        this.handler.tick();
        assertEquals(List.of(), drain(), "once");
    }

    @Test
    void aHoldOnTheNettyThreadWorksAtOnce() throws Exception {
        this.netty.submit(() -> {
            this.channel.writeAndFlush(Unpooled.wrappedBuffer(new byte[1]));
            this.handler.hold();
            for (int i = 0; i < 3; i++) {
                this.handler.beforeSend();
                this.channel.writeAndFlush(Unpooled.wrappedBuffer(new byte[2]));
            }
            this.handler.release();
            this.channel.writeAndFlush(Unpooled.wrappedBuffer(new byte[3]));
        }).sync();
        assertEquals(List.of("w1", "F", "w2", "w2", "w2", "F", "w3", "F"), drain());
    }

    @Test
    void c1_otherMessagesPassThrough() throws Exception {
        this.handler.hold();
        this.handler.beforeSend();
        this.channel.writeAndFlush("text");
        assertEquals(List.of("text"), drain());
        this.handler.release();
        assertEquals(List.of("F"), drain());
    }

    @Test
    void c2_aFailedWriteIsReportedAsWithoutTheHandler() {
        EmbeddedChannel closed = new EmbeddedChannel(new FlushHandler());
        FlushHandler h = closed.pipeline().get(FlushHandler.class);
        ByteBuf packet = Unpooled.directBuffer().writeInt(1);
        ChannelPromise sent = closed.newPromise();
        h.hold();
        h.beforeSend();
        closed.write(packet, sent);
        closed.unsafe().close(closed.newPromise()); // the connection breaks, the close does not come through the pipeline
        closed.runPendingTasks();
        h.release();
        assertFalse(sent.isSuccess());
        assertTrue(sent.isDone());
        assertEquals(0, packet.refCnt());
        assertNull(closed.readOutbound());
    }

    @Test
    void beforeItIsAddedAndAfterTheNettyThreadHasEnded() throws Exception {
        FlushHandler unused = new FlushHandler();
        assertTrue(unused.hold());
        unused.beforeSend();
        unused.tick();
        assertTrue(unused.hold());

        this.channel.write("text").sync(); // something for tick()
        this.netty.shutdownGracefully(0, 0, TimeUnit.SECONDS).sync();
        assertTrue(this.netty.isShutdown());
        assertTrue(this.handler.hold());
        this.handler.beforeSend();
        this.handler.release();
        this.handler.tick();
    }
}
