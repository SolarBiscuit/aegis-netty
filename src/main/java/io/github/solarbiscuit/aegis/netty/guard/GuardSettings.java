package io.github.solarbiscuit.aegis.netty.guard;

import java.net.InetAddress;
import java.time.Duration;
import java.util.Collection;
import java.util.List;

/** The limits of a server. Made with {@link #builder()}; what is not set has a value that suits a public Minecraft server. */
public final class GuardSettings {
    final boolean throttle;
    final int connections;
    final long windowMillis;
    final int maxPending;
    final long banMillis;
    final List<AddressBlock> trusted;
    final boolean slowReaders;
    final long unsentSoft;
    final long unsentHard;
    final long stallMillis;

    private GuardSettings(Builder b) {
        this.throttle = b.throttle;
        this.connections = b.connections;
        this.windowMillis = b.windowMillis;
        this.maxPending = b.maxPending;
        this.banMillis = b.banMillis;
        this.trusted = b.trusted;
        this.slowReaders = b.slowReaders;
        this.unsentSoft = b.unsentSoft;
        this.unsentHard = b.unsentHard;
        this.stallMillis = b.stallMillis;
    }

    /**
     * Starts with the default values.
     *
     * @return a new builder
     */
    public static Builder builder() {
        return new Builder();
    }

    /** This computer and trusted addresses are never limited, banned or written to the log's file. */
    boolean isExempt(InetAddress address) {
        if (address.isLoopbackAddress() || address.isAnyLocalAddress()) {
            return true;
        }
        for (int i = 0; i < this.trusted.size(); i++) {
            if (this.trusted.get(i).contains(address)) {
                return true;
            }
        }
        return false;
    }

    /** Collects the values for {@link GuardSettings}. */
    public static final class Builder {
        private boolean throttle = true;
        private int connections = 10;
        private long windowMillis = 3000;
        private int maxPending = 8;
        private long banMillis = 60_000;
        private List<AddressBlock> trusted = List.of();
        private boolean slowReaders = true;
        private long unsentSoft = 64L << 20;
        private long unsentHard = 256L << 20;
        private long stallMillis = 30_000;

        private Builder() {
        }

        /**
         * Limits per address. Default: 10 connections in 3 seconds, 8 that have not logged in.
         *
         * @param connections new connections that one address may open at once; as many come back, evenly, during each window
         * @param window      the time for that
         * @param pending     connections of one address that may be open without having logged in
         * @return this
         */
        public Builder throttle(int connections, Duration window, int pending) {
            this.connections = atLeast(1, connections, "connections");
            this.windowMillis = atLeast(1, window.toMillis(), "window in milliseconds");
            this.maxPending = atLeast(1, pending, "pending");
            this.throttle = true;
            return this;
        }

        /**
         * No limits per address, and no bans. For a server behind a proxy that hides the addresses, if the proxy cannot be
         * {@linkplain #trusted trusted}.
         *
         * @return this
         */
        public Builder noThrottle() {
            this.throttle = false;
            return this;
        }

        /**
         * How long an address is refused after it sent wrong data. Default: one minute.
         *
         * @param time zero for no bans
         * @return this
         */
        public Builder banTime(Duration time) {
            this.banMillis = atLeast(0, time.toMillis(), "ban time");
            return this;
        }

        /**
         * Addresses that are never limited or banned, such as a proxy's. Replaces what was set before. This computer's own
         * addresses always belong to them.
         *
         * @param blocks the addresses
         * @return this
         */
        public Builder trusted(Collection<AddressBlock> blocks) {
            this.trusted = List.copyOf(blocks);
            return this;
        }

        /**
         * When to close a connection whose client does not take what it is sent; see {@link ConnectionGuard#checkUnsent}. Default:
         * from 64 MiB on after 30 seconds, above 256 MiB at once. Applies to trusted addresses too, because the memory is just as
         * full.
         *
         * @param watchFrom waiting bytes from which on the connection is watched
         * @param limit     waiting bytes at which it is closed even if the client is still reading. Has to be well above everything
         *                  that is sent to a player who joins
         * @param stall     with more than {@code watchFrom} waiting: closed after this time without a single byte taken
         * @return this
         */
        public Builder slowReaders(long watchFrom, long limit, Duration stall) {
            this.unsentSoft = atLeast(0, watchFrom, "watchFrom");
            this.unsentHard = atLeast(watchFrom, limit, "limit");
            this.stallMillis = atLeast(1, stall.toMillis(), "stall in milliseconds");
            this.slowReaders = true;
            return this;
        }

        /**
         * Never closes a connection because its client does not read.
         *
         * @return this
         */
        public Builder noSlowReaders() {
            this.slowReaders = false;
            return this;
        }

        /**
         * Makes the settings. The builder can be used on.
         *
         * @return the settings
         */
        public GuardSettings build() {
            return new GuardSettings(this);
        }

        private static int atLeast(int min, int value, String what) {
            return (int) atLeast(min, (long) value, what);
        }

        private static long atLeast(long min, long value, String what) {
            if (value < min) {
                throw new IllegalArgumentException(what + ": " + value + ", must be at least " + min);
            }
            return value;
        }
    }
}
