package io.github.solarbiscuit.aegis.netty.guard;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.net.InetAddress;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedDeque;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.LongSupplier;

import org.junit.jupiter.api.Test;

import io.github.solarbiscuit.aegis.netty.guard.ConnectionThrottle.Ticket;
import io.github.solarbiscuit.aegis.netty.guard.ConnectionThrottle.Verdict;

/** Limits per address, with a clock that the tests move. The default settings: 10 connections per 3 s, 8 pending, bans of 60 s. */
class ConnectionThrottleTest {
    private final AtomicLong now = new AtomicLong();
    /** Of the connections that were allowed, by address, newest first. */
    private final Map<InetAddress, Deque<Ticket>> tickets = new ConcurrentHashMap<>();

    static GuardSettings.Builder settings() {
        return GuardSettings.builder();
    }

    private ConnectionThrottle throttle(GuardSettings.Builder settings) {
        return new ConnectionThrottle(settings.build(), this.now::get);
    }

    private Verdict accept(ConnectionThrottle t, InetAddress address) {
        Ticket ticket = t.tryAccept(address);
        if (ticket.verdict() == Verdict.ALLOW) {
            this.tickets.computeIfAbsent(address, a -> new ConcurrentLinkedDeque<>()).push(ticket);
        }
        return ticket.verdict();
    }

    /** The newest connection from {@code address} logged in or closed. */
    private void left(InetAddress address) {
        this.tickets.get(address).pop().leftPending();
    }

    static InetAddress ip(String s) throws Exception {
        return InetAddress.getByName(s);
    }

    /** The {@code n}th /64 of 2001:db8:1::/48. */
    static InetAddress slash64(int n) throws Exception {
        return ip("2001:db8:1:" + Integer.toHexString(n) + "::1");
    }

    @Test
    void burstThenRefillAtTheConfiguredRate() throws Exception {
        ConnectionThrottle t = throttle(settings());
        InetAddress a = ip("203.0.113.7");
        for (int i = 0; i < 8; i++) {
            assertEquals(Verdict.ALLOW, accept(t, a));
            left(a); // a ping that finished right away
        }
        assertEquals(Verdict.ALLOW, accept(t, a));
        left(a);
        assertEquals(Verdict.ALLOW, accept(t, a));
        left(a);
        assertEquals(Verdict.RATE, accept(t, a), "11th connection inside the window");
        assertEquals(Verdict.ALLOW, accept(t, ip("203.0.113.8")), "other addresses are not affected");
        this.now.addAndGet(300); // 10 per 3000 ms = one token per 300 ms
        assertEquals(Verdict.ALLOW, accept(t, a));
        assertEquals(Verdict.RATE, accept(t, a));
    }

    @Test
    void pendingConnectionsAreCappedUntilTheyLogInOrClose() throws Exception {
        ConnectionThrottle t = throttle(settings());
        InetAddress a = ip("198.51.100.1");
        for (int i = 0; i < 8; i++) {
            assertEquals(Verdict.ALLOW, accept(t, a));
        }
        assertEquals(Verdict.PENDING, accept(t, a));
        left(a);
        assertEquals(Verdict.ALLOW, accept(t, a));
    }

    @Test
    void offenceBansTheAddressForTheBanTime() throws Exception {
        ConnectionThrottle t = throttle(settings());
        InetAddress a = ip("192.0.2.50");
        assertTrue(t.ban(a));
        assertEquals(Verdict.BANNED, accept(t, a));
        this.now.addAndGet(59_999);
        assertEquals(Verdict.BANNED, accept(t, a));
        this.now.addAndGet(1);
        assertEquals(Verdict.ALLOW, accept(t, a));

        ConnectionThrottle noBans = throttle(settings().banTime(Duration.ZERO));
        assertFalse(noBans.ban(a));
        assertEquals(Verdict.ALLOW, accept(noBans, a));
    }

    @Test
    void ipv6IsLimitedPerSlash64() throws Exception {
        ConnectionThrottle t = throttle(settings());
        assertTrue(t.ban(ip("2001:db8:1:2::1")));
        assertEquals(Verdict.BANNED, accept(t, ip("2001:db8:1:2:ffff::9")), "same /64");
        assertEquals(Verdict.ALLOW, accept(t, ip("2001:db8:1:3::1")), "next /64");
    }

    @Test
    void loopbackAndTrustedAddressesAreNeverLimited() throws Exception {
        ConnectionThrottle t = throttle(settings().trusted(List.of(AddressBlock.parse("10.0.0.0/8"), AddressBlock.parse("203.0.113.9"))));
        for (String s : new String[] {"127.0.0.1", "::1", "10.20.30.40", "203.0.113.9"}) {
            InetAddress a = ip(s);
            for (int i = 0; i < 50; i++) {
                assertEquals(Verdict.UNTRACKED, accept(t, a), s);
            }
            assertFalse(t.ban(a), s);
        }
        assertEquals(0, t.tracked());
    }

    @Test
    void idleAddressesAreForgotten() throws Exception {
        ConnectionThrottle t = throttle(settings());
        InetAddress a = ip("203.0.113.20");
        accept(t, a);
        left(a);
        accept(t, ip("203.0.113.21")); // still pending: kept
        assertEquals(2, t.tracked());
        this.now.addAndGet(3000);
        accept(t, ip("203.0.113.22")); // triggers the sweep
        assertEquals(2, t.tracked(), "the idle address was dropped, the pending one and the new one stay");
    }

    @Test
    void oneSlash48CannotFillTheTable() throws Exception {
        ConnectionThrottle t = throttle(settings());
        int allowed = 0;
        for (int i = 0; i < 65_536; i++) {
            if (accept(t, slash64(i)) == Verdict.ALLOW) {
                allowed++;
            }
        }
        assertEquals(ConnectionThrottle.MAX_PER_48 + 1, t.tracked(), "64 /64s and one entry for the rest");
        assertEquals(ConnectionThrottle.MAX_PER_48 + 8, allowed, "the rest shares one pending limit");
        assertEquals(Verdict.ALLOW, accept(t, slash64(3)), "a /64 with an entry keeps it");
        assertEquals(Verdict.ALLOW, accept(t, ip("2001:db8:2::1")), "another /48 is not affected");
        assertEquals(Verdict.ALLOW, accept(t, ip("203.0.113.7")), "nor is IPv4");
    }

    @Test
    void pendingIsTakenOffTheEntryItWasCountedOn() throws Exception {
        ConnectionThrottle t = throttle(settings());
        for (int i = 0; i < ConnectionThrottle.MAX_PER_48; i++) {
            accept(t, slash64(i));
        }
        InetAddress late = slash64(1000);
        assertEquals(Verdict.ALLOW, accept(t, late), "counted on the shared entry");
        for (int i = 0; i < ConnectionThrottle.MAX_PER_48; i++) {
            left(slash64(i));
        }
        this.now.addAndGet(3000);
        accept(t, ip("203.0.113.1")); // sweeps the 64 away
        assertEquals(2, t.tracked(), "the shared entry, still pending, and the new address");
        assertEquals(Verdict.ALLOW, accept(t, late), "there is room again: an entry of its own this time");
        left(late); // the second connection
        left(late); // the first one, counted on the shared entry
        left(ip("203.0.113.1"));
        this.now.addAndGet(3000);
        accept(t, ip("203.0.113.2"));
        assertEquals(1, t.tracked(), "nothing is left counted as pending on the wrong entry");
    }

    @Test
    void ticketCountsOnlyOnce() throws Exception {
        ConnectionThrottle t = throttle(settings());
        InetAddress a = ip("203.0.113.7");
        ConnectionThrottle.Ticket first = t.tryAccept(a);
        for (int i = 0; i < 7; i++) {
            accept(t, a);
        }
        first.leftPending();
        first.leftPending(); // logged in, then closed
        assertEquals(Verdict.ALLOW, accept(t, a));
        assertEquals(Verdict.PENDING, accept(t, a));
    }

    @Test
    void banFromTheSharedEntryDoesNotTouchTheOthers() throws Exception {
        ConnectionThrottle t = throttle(settings());
        for (int i = 0; i < ConnectionThrottle.MAX_PER_48; i++) {
            accept(t, slash64(i));
        }
        assertTrue(t.ban(slash64(500)));
        assertEquals(Verdict.BANNED, accept(t, slash64(501)), "same shared entry");
        assertEquals(Verdict.ALLOW, accept(t, slash64(0)), "has its own");
    }

    @Test
    void sweepIsSpreadOverConnections() throws Exception {
        ConnectionThrottle t = throttle(settings());
        int n = 10_000;
        for (int i = 0; i < n; i++) {
            t.tryAccept(ip("198.18." + (i >>> 8) + "." + (i & 0xFF))).leftPending();
        }
        assertEquals(n, t.tracked());
        this.now.addAndGet(3000);
        InetAddress a = ip("203.0.113.7");
        t.tryAccept(a).leftPending();
        assertEquals(n + 1 - ConnectionThrottle.SWEEP_STEP, t.tracked(), "one connection does one step");
        for (int i = 0; i < n / ConnectionThrottle.SWEEP_STEP; i++) {
            t.tryAccept(a).leftPending();
        }
        assertEquals(1, t.tracked(), "and a few connections finish it");
        assertEquals(1, t.sweeps());
    }

    @Test
    void entryRemovedByTheSweepIsNotUsedAgain() throws Exception {
        // Connections and sweeps from many threads: every allowed connection must be counted on an entry in the table.
        AtomicLong clock = new AtomicLong();
        ConnectionThrottle t = new ConnectionThrottle(settings().throttle(1000, Duration.ofMillis(1), 1000).banTime(Duration.ofSeconds(1)).build(), clock::incrementAndGet);
        onThreads(4, n -> {
            for (int i = 0; i < 50_000; i++) {
                t.tryAccept(slash64(i % 100)).leftPending();
            }
        });
        clock.addAndGet(1_000_000);
        t.tryAccept(ip("203.0.113.1"));
        assertEquals(1, t.tracked(), "everything else was idle and could be dropped");
        for (int i = 0; i < ConnectionThrottle.MAX_PER_48; i++) {
            assertEquals(Verdict.ALLOW, accept(t, slash64(200 + i)));
        }
        assertEquals(1 + ConnectionThrottle.MAX_PER_48, t.tracked(), "the /48 count went back to zero");
    }

    private interface Job {
        void run(int thread) throws Exception;
    }

    private static void onThreads(int threads, Job job) throws Exception {
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        try {
            List<Future<?>> done = new ArrayList<>();
            for (int i = 0; i < threads; i++) {
                int n = i;
                done.add(pool.submit(() -> {
                    job.run(n);
                    return null;
                }));
            }
            for (Future<?> f : done) {
                f.get();
            }
        } finally {
            pool.shutdownNow();
        }
    }

    /** With one pending connection per address and a sweep all the time: never two at once, whichever entry they were counted on. */
    @Test
    void theLimitHoldsWhileEntriesComeAndGo() throws Exception {
        AtomicLong clock = new AtomicLong();
        ConnectionThrottle t = new ConnectionThrottle(settings().throttle(1000, Duration.ofMillis(1), 1).build(), clock::incrementAndGet);
        InetAddress a = ip("203.0.113.1");
        AtomicInteger open = new AtomicInteger();
        AtomicInteger most = new AtomicInteger();
        onThreads(4, n -> {
            for (int i = 0; i < 100_000; i++) {
                Ticket ticket = t.tryAccept(a);
                if (ticket.verdict() == Verdict.ALLOW) {
                    most.accumulateAndGet(open.incrementAndGet(), Math::max);
                    open.decrementAndGet();
                    ticket.leftPending();
                }
            }
        });
        assertEquals(1, most.get());
    }

    @Test
    void anAddressThatUsedItsConnectionsIsNotForgottenTooEarly() throws Exception {
        ConnectionThrottle t = throttle(settings());
        InetAddress a = ip("203.0.113.7");
        this.now.addAndGet(2900);
        for (int i = 0; i < 10; i++) {
            t.tryAccept(a).leftPending();
        }
        this.now.addAndGet(100);
        accept(t, ip("203.0.113.8")); // sweeps
        assertEquals(Verdict.RATE, accept(t, a));
    }

    /** C9: with a full table the new addresses go uncounted, and the known ones stay limited. */
    @Test
    void theTableHasALimit() throws Exception {
        ConnectionThrottle t = throttle(settings());
        InetAddress known = ip("203.0.113.7");
        for (int i = 0; i < 10; i++) {
            accept(t, known);
        }
        for (int i = 0; i < ConnectionThrottle.MAX_TRACKED - 1; i++) {
            assertEquals(Verdict.ALLOW, t.tryAccept(ip("10." + (i >>> 16) + "." + (i >>> 8 & 0xFF) + "." + (i & 0xFF))).verdict());
        }
        InetAddress late = ip("198.51.100.1");
        assertEquals(Verdict.UNTRACKED, accept(t, late));
        assertFalse(t.ban(late), "no room for a ban either");
        assertEquals(ConnectionThrottle.MAX_TRACKED, t.tracked());
        assertEquals(Verdict.PENDING, accept(t, known));
        assertTrue(t.ban(known));
        assertEquals(Verdict.BANNED, accept(t, known));
    }

    @Test
    void aBannedAddressIsNotForgottenBeforeItsTime() throws Exception {
        ConnectionThrottle t = throttle(settings());
        InetAddress a = ip("192.0.2.50");
        t.ban(a);
        this.now.addAndGet(30_000);
        accept(t, ip("203.0.113.1")); // sweeps
        assertEquals(Verdict.BANNED, accept(t, a));
        t.ban(a);
        this.now.addAndGet(59_999);
        assertEquals(Verdict.BANNED, accept(t, a), "counted from the last offence");
    }

    @Test
    void c10_theSettingsCanChange() throws Exception {
        ConnectionThrottle t = throttle(settings());
        InetAddress a = ip("203.0.113.7");
        for (int i = 0; i < 8; i++) {
            assertEquals(Verdict.ALLOW, accept(t, a));
        }
        assertEquals(Verdict.PENDING, accept(t, a));
        t.settings(settings().throttle(10, Duration.ofSeconds(3), 9).build());
        assertEquals(Verdict.ALLOW, accept(t, a));
        t.settings(settings().trusted(List.of(AddressBlock.parse("203.0.113.0/24"))).build());
        assertEquals(Verdict.UNTRACKED, accept(t, a));
        t.settings(settings().noThrottle().build());
        assertFalse(t.ban(a), "without a throttle there are no bans");
        assertEquals(Verdict.UNTRACKED, accept(t, a));
        t.settings(settings().throttle(2, Duration.ofSeconds(3), 100).build());
        this.now.addAndGet(100_000);
        assertEquals(Verdict.ALLOW, accept(t, a));
        assertEquals(Verdict.ALLOW, accept(t, a));
        assertEquals(Verdict.RATE, accept(t, a), "no more than the new limit has been saved up");
    }

    @Test
    void theClockStartsAtZeroAndGoesOn() throws Exception {
        LongSupplier clock = ConnectionThrottle.clock();
        long first = clock.getAsLong();
        assertTrue(first >= 0 && first < 5000);
        Thread.sleep(20);
        assertTrue(clock.getAsLong() >= first + 19);
    }

    @Test
    void impossibleSettingsAreRefused() {
        GuardSettings.Builder b = settings();
        assertThrows(IllegalArgumentException.class, () -> b.throttle(0, Duration.ofSeconds(3), 8));
        assertThrows(IllegalArgumentException.class, () -> b.throttle(1, Duration.ZERO, 8));
        assertThrows(IllegalArgumentException.class, () -> b.throttle(1, Duration.ofSeconds(3), 0));
        assertThrows(IllegalArgumentException.class, () -> b.banTime(Duration.ofSeconds(-1)));
        assertThrows(IllegalArgumentException.class, () -> b.slowReaders(-1, 10, Duration.ofSeconds(1)));
        assertThrows(IllegalArgumentException.class, () -> b.slowReaders(10, 9, Duration.ofSeconds(1)));
        assertThrows(IllegalArgumentException.class, () -> b.slowReaders(10, 10, Duration.ZERO));
    }

    /** What a bad line or a shared address can cause must not lock anybody out. */
    @Test
    void onlyWrongDataIsAReasonForABan() {
        List<Offence> bans = new ArrayList<>(List.of(Offence.values()));
        bans.removeIf(o -> !o.bans());
        assertEquals(List.of(Offence.BAD_FRAME, Offence.OVERSIZED_FRAME, Offence.BAD_COMPRESSION, Offence.COMPRESSION_BOMB, Offence.PRESET_DICTIONARY), bans);
    }
}
