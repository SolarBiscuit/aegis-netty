package io.github.solarbiscuit.aegis.netty.guard;

import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import io.netty.channel.Channel;
import io.netty.channel.ChannelOutboundBuffer;

/**
 * Watches one connection that has a lot of unsent data, once a second on its Netty thread, until it has caught up. Closes it when
 * nothing at all has left for the stall time, or when the hard limit is passed.
 */
final class SlowReader implements Runnable {
    private final ConnectionGuard guard;
    private final Channel channel;
    private final AtomicBoolean watching = new AtomicBoolean();

    // Netty thread only.
    private int head;
    private long progress;
    private int unchanged;

    SlowReader(ConnectionGuard guard, Channel channel) {
        this.guard = guard;
        this.channel = channel;
    }

    /** Bytes that were written to the connection and that its socket has not taken. For any thread. */
    static long unsent(Channel channel) {
        ChannelOutboundBuffer out = channel.unsafe().outboundBuffer();
        return out == null ? 0 : out.totalPendingWriteBytes(); // null once closed
    }

    void watch() {
        if (!this.watching.get() && this.watching.compareAndSet(false, true)) {
            this.channel.eventLoop().execute(this);
        }
    }

    boolean isWatching() {
        return this.watching.get();
    }

    /** One look. Plans the next one itself, so there is never more than one waiting. */
    @Override
    public void run() {
        GuardSettings s = this.guard.settings();
        ChannelOutboundBuffer out = this.channel.unsafe().outboundBuffer();
        long unsent = out == null ? 0 : out.totalPendingWriteBytes();
        if (unsent <= s.unsentSoft || !s.slowReaders) {
            this.unchanged = 0;
            this.watching.set(false); // caught up, or closed
            return;
        }
        if (unsent > s.unsentHard) {
            close(unsent + " bytes waiting, limit " + s.unsentHard);
            return;
        }
        // The packet that the socket is working on, and how much of it is out. Only its identity, to not keep it in memory.
        Object current = out.current();
        int head = System.identityHashCode(current);
        long progress = out.currentProgress();
        if (current == null || head != this.head || progress != this.progress) {
            this.head = head;
            this.progress = progress;
            this.unchanged = 0;
        } else if (++this.unchanged * this.guard.sampleMillis >= s.stallMillis) {
            // Counted in looks and not in time: a Netty thread that was busy could not send anything either.
            close("nothing taken for " + s.stallMillis / 1000 + " s, " + unsent + " bytes waiting");
            return;
        }
        this.channel.eventLoop().schedule(this, this.guard.sampleMillis, TimeUnit.MILLISECONDS);
    }

    private void close(String detail) {
        this.guard.slowReader(this.channel, detail);
        this.watching.set(false);
    }
}
