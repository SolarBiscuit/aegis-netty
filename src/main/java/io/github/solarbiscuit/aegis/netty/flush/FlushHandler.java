package io.github.solarbiscuit.aegis.netty.flush;

import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.atomic.AtomicReferenceFieldUpdater;

import io.netty.buffer.ByteBuf;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelOutboundHandlerAdapter;
import io.netty.channel.ChannelPromise;
import io.netty.util.concurrent.EventExecutor;

/**
 * Sends a burst of packets with one flush, which is one system call, instead of one per packet.
 * <p>
 * Between {@link #hold()} and {@link #release()} flushes stop here, and the end makes up for them with a single one. Packets are
 * still written at once and in order. When 64 KiB are waiting they are flushed anyway, so that a long burst starts to arrive early.
 * <p>
 * Belongs next to the socket: first in the pipeline, where it sees the bytes as they are sent, and without an executor of its own.
 * One per connection.
 * <pre>{@code
 * boolean mine = handler.hold();         // false: somebody holds it already, who also ends it
 * for (Object packet : packets) {
 *     handler.beforeSend();
 *     channel.writeAndFlush(packet);     // from any thread
 * }
 * if (mine) handler.release();
 * ...
 * handler.tick();                        // now and then, as a safety net
 * }</pre>
 */
public final class FlushHandler extends ChannelOutboundHandlerAdapter {
    // Threads. A packet from another thread is a task that the Netty thread runs later, so a hold has to travel the same way: its
    // begin and its end are tasks around the packets, and the state that stops flushes belongs to the Netty thread alone. With one
    // flag for both, the end of a hold would let go of packets that are still queued, and each would flush by itself.

    private static final int MAX_WAITING = 64 * 1024;
    private static final AtomicReferenceFieldUpdater<FlushHandler, Thread> OWNER =
            AtomicReferenceFieldUpdater.newUpdater(FlushHandler.class, Thread.class, "owner");

    private final Runnable begin = this::begin;
    private final Runnable end = this::end;
    private volatile ChannelHandlerContext ctx;

    // The side that sends.
    /** The thread that holds the connection, or null. */
    private volatile Thread owner;
    /** The begin of this hold is queued. Volatile only for {@link #tick()}, which may run on another thread. */
    private volatile boolean begun;

    // The Netty thread's side.
    private boolean held;
    /** A flush was stopped here and has not been made up for. */
    private boolean pending;
    /** Written since the last flush. */
    private long waiting;
    /** Something was written and not flushed since. Read by {@link #tick()}. */
    private volatile boolean unflushed;

    /** A handler for one connection. */
    public FlushHandler() {
    }

    /**
     * Starts to hold back flushes for the packets that this thread sends. Other threads' packets may be held with them.
     *
     * @return false if the connection is held already. That hold covers this one, and the caller must not release it
     */
    public boolean hold() {
        if (this.owner != null || !OWNER.compareAndSet(this, null, Thread.currentThread())) {
            return false;
        }
        this.begun = false;
        return true;
    }

    /**
     * To be called right before a packet is sent, on the thread that sends it. The first call of a hold makes it take effect, so a
     * connection that is sent nothing is not woken. Does nothing when this thread holds nothing.
     */
    public void beforeSend() {
        if (this.owner == Thread.currentThread() && !this.begun) {
            this.begun = true;
            run(this.begin);
        }
    }

    /** Ends the hold. Everything sent during it goes out with one flush, as soon as the Netty thread has got that far. */
    public void release() {
        if (this.owner == null) {
            return;
        }
        if (this.begun) {
            run(this.end);
        }
        this.owner = null; // last, or the end could get behind the begin of another thread's hold
    }

    /**
     * The safety net, to be called regularly and outside of holds, for example once per tick: ends a hold that was never released,
     * and flushes what was written without a flush. Costs two reads if there is nothing to do.
     */
    public void tick() {
        if (this.owner != null) {
            release();
        } else if (this.unflushed) {
            run(this.end); // also ends a hold whose begin was queued only after another thread had released it
        }
    }

    private void run(Runnable task) {
        ChannelHandlerContext c = this.ctx;
        if (c == null) {
            return; // not in a pipeline yet, so there is nothing to hold
        }
        EventExecutor netty = c.executor();
        if (netty.inEventLoop()) {
            task.run(); // this thread's packets are not queued either
            return;
        }
        try {
            netty.execute(task);
        } catch (RejectedExecutionException e) {
            // The Netty thread has ended: nothing can be sent any more.
        }
    }

    private void begin() {
        this.held = true;
    }

    private void end() {
        this.held = false;
        if (this.unflushed) {
            flushNow(this.ctx);
        }
    }

    private void flushNow(ChannelHandlerContext ctx) {
        this.pending = false;
        this.waiting = 0;
        this.unflushed = false;
        ctx.flush();
    }

    @Override
    public void handlerAdded(ChannelHandlerContext ctx) {
        this.ctx = ctx;
    }

    @Override
    public void write(ChannelHandlerContext ctx, Object msg, ChannelPromise promise) {
        if (msg instanceof ByteBuf) {
            this.waiting += ((ByteBuf) msg).readableBytes();
        }
        if (!this.unflushed) {
            this.unflushed = true;
        }
        ctx.write(msg, promise);
    }

    @Override
    public void flush(ChannelHandlerContext ctx) {
        if (this.held && this.waiting < MAX_WAITING) {
            this.pending = true;
        } else {
            flushNow(ctx);
        }
    }

    @Override
    public void close(ChannelHandlerContext ctx, ChannelPromise promise) {
        if (this.pending) {
            flushNow(ctx); // closing drops what is not flushed
        }
        ctx.close(promise);
    }

    @Override
    public void handlerRemoved(ChannelHandlerContext ctx) {
        if (this.unflushed) {
            flushNow(ctx); // nobody else would, and tick() would try for ever
        }
    }
}
