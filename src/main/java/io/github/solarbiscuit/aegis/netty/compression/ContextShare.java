package io.github.solarbiscuit.aegis.netty.compression;

import java.nio.channels.ClosedChannelException;
import java.util.concurrent.atomic.AtomicInteger;

import io.github.solarbiscuit.aegis.deflate.Deflate;
import io.github.solarbiscuit.aegis.deflate.DeflateBackend;
import io.github.solarbiscuit.aegis.deflate.DeflateContext;
import io.netty.channel.Channel;
import io.netty.util.concurrent.FastThreadLocal;

/**
 * One handler's share of its thread's compression context.
 * <ul>
 * <li>Each thread has one context per level in use, for all of its handlers. Only that thread works with it. Handlers that must not
 * use native code have contexts of their own.</li>
 * <li>The share is taken when the handler needs the context for the first time. The last handler that gives its share back closes
 * the context, and so does the end of the thread.</li>
 * <li>A connection that moves to another thread gets a share there and gives the old one back.</li>
 * </ul>
 * Belongs to the handler, and like it is used by one thread at a time.
 */
final class ContextShare {
    /** One slot per level, first for the best backend, then for {@code java.util.zip}. Netty clears this when one of its threads ends, whatever kind of thread it is. */
    private static final FastThreadLocal<Shared[]> OF_THREAD = new FastThreadLocal<>() {
        @Override
        protected Shared[] initialValue() {
            return new Shared[2 * (Deflate.MAX_LEVEL + 1)];
        }

        @Override
        protected void onRemoval(Shared[] slots) {
            for (Shared shared : slots) {
                if (shared != null) {
                    shared.closeNow();
                }
            }
        }
    };

    private final int level;
    private final boolean nativeCode;
    private Shared shared;
    private boolean over;

    ContextShare(int level, boolean nativeCode) {
        if (level < Deflate.MIN_LEVEL || level > Deflate.MAX_LEVEL) {
            throw new IllegalArgumentException("level " + level + " is not in " + Deflate.MIN_LEVEL + " to " + Deflate.MAX_LEVEL);
        }
        this.level = level;
        this.nativeCode = nativeCode;
    }

    /** Chosen when it is needed, because the first call for native code takes long. */
    private DeflateBackend backend() {
        return this.nativeCode ? Deflate.backend() : Deflate.javaBackend();
    }

    /** Whether the context can be given memory addresses. */
    boolean takesAddresses() {
        return backend().supportsRawAddresses();
    }

    /**
     * The context, for use right now on this thread and not to be kept.
     *
     * @throws ClosedChannelException if the connection is closed. Netty lets a handler be added to a closed connection and gives it
     *                                packets, but never removes it, so its share would never come back
     */
    DeflateContext get(Channel channel) throws ClosedChannelException {
        Shared mine = this.shared;
        if (mine != null && mine.owner == Thread.currentThread() && mine.isOpen()) {
            return mine.context;
        }
        return take(channel);
    }

    private DeflateContext take(Channel channel) throws ClosedChannelException {
        if (this.over || !channel.isRegistered()) {
            throw new ClosedChannelException();
        }
        giveBack();
        Shared[] slots = OF_THREAD.get();
        int slot = this.nativeCode ? this.level : Deflate.MAX_LEVEL + 1 + this.level;
        Shared found = slots[slot];
        if (found == null || !found.join()) {
            found = new Shared(backend().createContext(this.level));
            slots[slot] = found;
        }
        this.shared = found;
        return found.context;
    }

    /** The handler is gone and will not ask again. */
    void end() {
        this.over = true;
        giveBack();
    }

    private void giveBack() {
        Shared old = this.shared;
        this.shared = null;
        if (old != null) {
            old.leave();
        }
    }

    /** A context and how many handlers share it. The count goes from 1 up, back to 0, and then stays there: closed. */
    private static final class Shared {
        final Thread owner = Thread.currentThread();
        final DeflateContext context;
        /** Atomic because the last share of a connection that has moved comes back from its new thread. */
        private final AtomicInteger users = new AtomicInteger(1);

        Shared(DeflateContext context) {
            this.context = context;
        }

        boolean isOpen() {
            return this.users.get() > 0;
        }

        boolean join() {
            return this.users.getAndUpdate(n -> n > 0 ? n + 1 : 0) > 0;
        }

        /** Safe on any thread: whoever brings the count to 0 knows that nobody else works with the context any more. */
        void leave() {
            if (this.users.getAndUpdate(n -> n > 0 ? n - 1 : 0) == 1) {
                this.context.close();
            }
        }

        /** The thread ends. Handlers that Netty could not remove any more keep a closed context, which they never use. */
        void closeNow() {
            if (this.users.getAndSet(0) > 0) {
                this.context.close();
            }
        }
    }
}
