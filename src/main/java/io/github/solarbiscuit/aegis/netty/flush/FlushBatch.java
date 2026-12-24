package io.github.solarbiscuit.aegis.netty.flush;

import java.util.Arrays;

/**
 * The connections that are held during one piece of work, such as a server's tick. Made to be kept and used again: once it has
 * grown to the number of connections, it allocates nothing. For one thread.
 * <pre>{@code
 * batch.release();                       // in case the last tick ended with an exception
 * for (Player p : players) batch.hold(p.flushHandler());
 * sendUpdates();
 * batch.release();
 * }</pre>
 */
public final class FlushBatch {
    private FlushHandler[] held = new FlushHandler[16];
    private int size;

    /** An empty batch. */
    public FlushBatch() {
    }

    /**
     * Holds a connection until {@link #release()}. A connection that is held already stays with whoever holds it.
     *
     * @param handler the connection's handler
     */
    public void hold(FlushHandler handler) {
        if (handler.hold()) {
            if (this.size == this.held.length) {
                this.held = Arrays.copyOf(this.held, this.size * 2);
            }
            this.held[this.size++] = handler;
        }
    }

    /** Releases the connections that this batch holds, and forgets them. */
    public void release() {
        for (int i = 0; i < this.size; i++) {
            this.held[i].release();
            this.held[i] = null; // do not keep a closed connection in memory
        }
        this.size = 0;
    }
}
