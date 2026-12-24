package io.github.solarbiscuit.aegis.netty.guard;

import java.net.InetAddress;
import java.util.Iterator;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.LongSupplier;

/**
 * Counts per address the connections that have not logged in yet.
 * <ul>
 * <li>New ones: a bucket with a number of connections in it, which fills up again evenly.</li>
 * <li>Pending ones: only so many at once.</li>
 * <li>Bans: an address that sent wrong data is refused for a while.</li>
 * </ul>
 * IPv6 addresses are counted per /64, which one household usually gets. Hosting companies hand out a /48, which is 65,536 of those
 * and would let one server fill the table. So once {@link #MAX_PER_48} blocks of a /48 have an entry, the rest of it shares one.
 * <p>
 * For any thread.
 */
final class ConnectionThrottle {
    /** With this many addresses in the table, new ones are let through without being counted, so a flood cannot fill the memory. */
    static final int MAX_TRACKED = 65536;
    /** /64s of one /48 that have an entry of their own at the same time. */
    static final int MAX_PER_48 = 64;
    /** Entries that one connection cleans up. All at once would hold up the players on the same Netty thread. */
    static final int SWEEP_STEP = 1024;

    enum Verdict {
        ALLOW, RATE, PENDING, BANNED, UNTRACKED
    }

    private final LongSupplier clock;
    private final ConcurrentHashMap<AddressKey, Entry> entries = new ConcurrentHashMap<>();
    /** /48 -> how many of its /64s are in {@link #entries}. */
    private final ConcurrentHashMap<AddressKey, Integer> per48 = new ConcurrentHashMap<>();
    private final AtomicLong sweeps = new AtomicLong();
    /** Taken by the one thread that sweeps. Guards the two fields below. */
    private final AtomicBoolean sweeping = new AtomicBoolean();
    private Iterator<Map.Entry<AddressKey, Entry>> sweepPosition;
    private volatile long nextSweep;
    private volatile GuardSettings settings;

    /** {@code clock}: see {@link #clock()}. */
    ConnectionThrottle(GuardSettings settings, LongSupplier clock) {
        this.settings = settings;
        this.clock = clock;
        this.nextSweep = clock.getAsLong() + settings.windowMillis;
    }

    /** Milliseconds from 0 up. Unlike the time of day, they do not jump when somebody sets the clock. */
    static LongSupplier clock() {
        long start = System.nanoTime();
        return () -> (System.nanoTime() - start) / 1_000_000;
    }

    void settings(GuardSettings settings) {
        this.settings = settings;
    }

    /**
     * The answer to a new connection. An allowed one is pending until {@link #leftPending()}. It is taken off the entry it was
     * counted on, because by then its address may be counted on another one.
     */
    static final class Ticket {
        private static final Ticket UNTRACKED = new Ticket(Verdict.UNTRACKED, null, null);

        private final Verdict verdict;
        private final AddressKey key;
        private Entry pendingOn;

        private Ticket(Verdict verdict, AddressKey key, Entry pendingOn) {
            this.verdict = verdict;
            this.key = key;
            this.pendingOn = pendingOn;
        }

        Verdict verdict() {
            return this.verdict;
        }

        /** What the connection was counted by. */
        AddressKey key() {
            return this.key;
        }

        /** The connection has logged in or is closed. Only the first call counts. */
        synchronized void leftPending() {
            Entry entry = this.pendingOn;
            this.pendingOn = null;
            if (entry != null) {
                synchronized (entry) {
                    entry.pending--;
                }
            }
        }
    }

    private static final class Entry {
        double tokens;
        long refilledAt;
        int pending;
        long bannedUntil;
        /** Dropped by the sweep. Whoever still holds it looks the address up again. */
        boolean removed;

        Entry(double tokens, long now) {
            this.tokens = tokens;
            this.refilledAt = now;
        }
    }

    /** Decides about a new connection. */
    Ticket tryAccept(InetAddress address) {
        GuardSettings s = this.settings;
        if (!s.throttle || s.isExempt(address)) {
            return Ticket.UNTRACKED;
        }
        long now = this.clock.getAsLong();
        sweepIfDue(s, now);
        while (true) {
            AddressKey key = countedBy(address);
            Entry entry = entry(s, key, now);
            if (entry == null) {
                return Ticket.UNTRACKED;
            }
            synchronized (entry) {
                if (!entry.removed) {
                    Verdict verdict = decide(s, entry, now);
                    return new Ticket(verdict, key, verdict == Verdict.ALLOW ? entry : null);
                }
            }
            forget(key, entry);
        }
    }

    /** The address or /64 itself, or its /48 if that already has {@link #MAX_PER_48} others in the table. */
    AddressKey countedBy(InetAddress address) {
        AddressKey key = AddressKey.of(address);
        AddressKey slash48 = key.slash48();
        if (slash48 != null && !this.entries.containsKey(key) && this.per48.getOrDefault(slash48, 0) >= MAX_PER_48) {
            return slash48;
        }
        return key;
    }

    /** With the entry's lock held. */
    private static Verdict decide(GuardSettings s, Entry entry, long now) {
        if (now < entry.bannedUntil) {
            return Verdict.BANNED;
        }
        refill(s, entry, now);
        if (entry.tokens < 1) {
            return Verdict.RATE;
        }
        if (entry.pending >= s.maxPending) {
            return Verdict.PENDING;
        }
        entry.tokens -= 1;
        entry.pending++;
        return Verdict.ALLOW;
    }

    /** Refuses everything that is counted like {@code address} for the ban time. False if it was not banned. */
    boolean ban(InetAddress address) {
        GuardSettings s = this.settings;
        if (!s.throttle || s.banMillis == 0 || s.isExempt(address)) {
            return false;
        }
        long now = this.clock.getAsLong();
        while (true) {
            AddressKey key = countedBy(address);
            Entry entry = entry(s, key, now);
            if (entry == null) {
                return false;
            }
            synchronized (entry) {
                if (!entry.removed) {
                    entry.bannedUntil = Math.max(entry.bannedUntil, now + s.banMillis);
                    return true;
                }
            }
            forget(key, entry);
        }
    }

    /** The entry for {@code key}, made if needed; null if the table is full. */
    private Entry entry(GuardSettings s, AddressKey key, long now) {
        Entry entry = this.entries.get(key);
        if (entry == null) {
            if (this.entries.size() >= MAX_TRACKED) {
                return null;
            }
            entry = this.entries.computeIfAbsent(key, k -> {
                AddressKey slash48 = k.slash48();
                if (slash48 != null) {
                    this.per48.merge(slash48, 1, Integer::sum);
                }
                return new Entry(s.connections, now);
            });
        }
        return entry;
    }

    /** Takes an entry that is marked as removed out of the table. Whoever sees it first does it. */
    private void forget(AddressKey key, Entry entry) {
        if (this.entries.remove(key, entry)) {
            AddressKey slash48 = key.slash48();
            if (slash48 != null) {
                this.per48.computeIfPresent(slash48, (k, n) -> n == 1 ? null : n - 1);
            }
        }
    }

    private static void refill(GuardSettings s, Entry entry, long now) {
        long elapsed = now - entry.refilledAt; // can be negative: another thread may have read the clock later
        if (elapsed > 0) {
            entry.tokens = Math.min(s.connections, entry.tokens + elapsed * (double) s.connections / s.windowMillis);
            entry.refilledAt = now;
        }
    }

    /** Drops addresses about which there is nothing to remember. About once per window, in steps, on one thread at a time. */
    private void sweepIfDue(GuardSettings s, long now) {
        if (now < this.nextSweep || !this.sweeping.compareAndSet(false, true)) {
            return;
        }
        try {
            if (this.sweepPosition == null) {
                this.sweeps.incrementAndGet();
                this.sweepPosition = this.entries.entrySet().iterator();
            }
            for (int i = 0; i < SWEEP_STEP && this.sweepPosition.hasNext(); i++) {
                Map.Entry<AddressKey, Entry> e = this.sweepPosition.next();
                Entry entry = e.getValue();
                boolean idle;
                synchronized (entry) {
                    refill(s, entry, now);
                    idle = entry.pending == 0 && entry.tokens >= s.connections && now >= entry.bannedUntil;
                    entry.removed |= idle;
                }
                if (idle) {
                    forget(e.getKey(), entry);
                }
            }
            if (!this.sweepPosition.hasNext()) {
                this.sweepPosition = null;
                this.nextSweep = now + s.windowMillis;
            }
        } finally {
            this.sweeping.set(false);
        }
    }

    int tracked() {
        return this.entries.size();
    }

    long sweeps() {
        return this.sweeps.get();
    }
}
