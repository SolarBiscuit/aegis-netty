package io.github.solarbiscuit.aegis.netty.guard;

import java.io.BufferedWriter;
import java.io.IOException;
import java.net.InetAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.OffsetDateTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;
import java.util.function.LongSupplier;

/**
 * Writes down who was refused and why, and stays short when there are many:
 * <ul>
 * <li><b>Console:</b> one line per address and reason per minute, with the number of repeats since the last one.</li>
 * <li><b>File,</b> if there is one: one line per address and reason every 10 seconds, for fail2ban or CrowdSec. The format is fixed:
 * {@code 2026-11-05T13:40:00+0100 reason=OVERSIZED_FRAME ip=203.0.113.7 count=1 detail="..."}. A thread of its own writes it,
 * and opens it for each batch, so that it can be moved away at any time.</li>
 * </ul>
 * IPv6 addresses of one /64 count as one address. For any thread. {@link #close()} ends the file's thread.
 */
public final class SecurityLog implements AutoCloseable {
    static final long CONSOLE_INTERVAL_MILLIS = 60_000;
    static final long FILE_INTERVAL_MILLIS = 10_000;
    private static final int MAX_KEYS = 16384;
    private static final int MAX_DETAIL = 200;
    /** ISO 8601 with the offset as "+hhmm", which is what fail2ban's %z reads. */
    private static final DateTimeFormatter TIME = DateTimeFormatter.ofPattern("yyyy-MM-dd'T'HH:mm:ssxx");
    /** Ends the writer. Compared by identity. */
    private static final String END = new String("end");

    private final Consumer<String> console;
    private final Path file;
    private final String proxyHint;
    private final LongSupplier clock;
    private final int maxKeys;
    private final Limiters consoleLimits = new Limiters(CONSOLE_INTERVAL_MILLIS);
    private final Limiters fileLimits = new Limiters(FILE_INTERVAL_MILLIS);
    private final Limiter writeErrors = new Limiter();
    private final BlockingQueue<String> queue = new LinkedBlockingQueue<>(4096);
    private volatile Thread writer;
    private boolean closed; // guarded by this
    private volatile boolean hintShown;

    /**
     * A log with a general hint for servers behind a proxy.
     *
     * @param console gets each line for people, on any thread, for example {@code logger::warn}
     * @param file    the file for other programs, or null for none
     */
    public SecurityLog(Consumer<String> console, Path file) {
        this(console, file, "If all your players come from one address (a proxy, load balancer or shared line), add it to the trusted addresses or turn the throttle off.");
    }

    /**
     * A log.
     *
     * @param console   gets each line for people, on any thread, for example {@code logger::warn}
     * @param file      the file for other programs, or null for none
     * @param proxyHint shown once, after the first connection that was refused because its address has too many. Best names the
     *                  setting to change
     */
    public SecurityLog(Consumer<String> console, Path file, String proxyHint) {
        this(console, file, proxyHint, ConnectionThrottle.clock(), MAX_KEYS);
    }

    /** {@code clock}: milliseconds that never run backwards. {@code maxKeys}: addresses with a reason that are remembered. */
    SecurityLog(Consumer<String> console, Path file, String proxyHint, LongSupplier clock, int maxKeys) {
        this.console = console;
        this.file = file;
        this.proxyHint = proxyHint;
        this.clock = clock;
        this.maxKeys = maxKeys;
    }

    /** Counts the repeats of one address with one reason, and says when the next line is due. */
    static final class Limiter {
        private long lastWritten = Long.MIN_VALUE;
        private int count;

        /** The number of events that the line stands for, 0 if none is due. */
        synchronized int hit(long now, long interval) {
            this.count++;
            if (this.lastWritten != Long.MIN_VALUE && now - this.lastWritten < interval) {
                return 0;
            }
            this.lastWritten = now;
            int n = this.count;
            this.count = 0;
            return n;
        }

        synchronized boolean idle(long now, long interval) {
            return now - this.lastWritten >= interval;
        }
    }

    /** One {@link Limiter} per address and reason, up to a limit. Above it the new ones share one, so they are still counted. */
    private final class Limiters {
        final ConcurrentHashMap<AddressKey, Limiter> map = new ConcurrentHashMap<>();
        final Limiter overflow = new Limiter();
        final AtomicLong lastScan = new AtomicLong(Long.MIN_VALUE);
        final AtomicLong scans = new AtomicLong();
        final long interval;

        Limiters(long interval) {
            this.interval = interval;
        }

        int hit(AddressKey key, long now) {
            return find(key, now).hit(now, this.interval);
        }

        private Limiter find(AddressKey key, long now) {
            Limiter l = this.map.get(key);
            if (l != null) {
                return l;
            }
            if (this.map.size() >= SecurityLog.this.maxKeys) {
                // Looking for idle ones is slow, so only once per interval and on one thread: a flood must stay cheap.
                long last = this.lastScan.get();
                if ((last == Long.MIN_VALUE || now - last >= this.interval) && this.lastScan.compareAndSet(last, now)) {
                    this.scans.incrementAndGet();
                    this.map.values().removeIf(v -> v.idle(now, this.interval));
                }
                if (this.map.size() >= SecurityLog.this.maxKeys) {
                    return this.overflow;
                }
            }
            return this.map.computeIfAbsent(key, k -> new Limiter());
        }
    }

    /** {@code countedBy}: what the throttle counts the address by, so that a flood from one /48 is one line too. */
    void record(InetAddress address, AddressKey countedBy, Offence reason, String detail) {
        long now = this.clock.getAsLong();
        AddressKey key = countedBy.tagged(reason.ordinal());
        int n = this.consoleLimits.hit(key, now);
        if (n > 0) {
            say(text(address), reason, n, detail);
            if ((reason == Offence.THROTTLE_RATE || reason == Offence.THROTTLE_PENDING) && !this.hintShown) {
                this.hintShown = true;
                say(this.proxyHint);
            }
        }
        if (this.file != null) {
            int m = this.fileLimits.hit(key, now);
            if (m > 0 && this.queue.offer(line(OffsetDateTime.now(), reason, text(address), m, detail)) && this.writer == null) {
                startWriter(); // does nothing after close(). If the queue is full, the line is lost: the same address will come again
            }
        }
    }

    /** One line for people, without a limit. */
    void say(String who, Offence reason, int count, String detail) {
        say("Connection from " + who + " refused/closed: " + reason + (count > 1 ? " (" + count + " times since the last message)" : "")
                + (detail == null || detail.isEmpty() ? "" : " - " + clean(detail)));
    }

    private void say(String line) {
        try {
            this.console.accept(line);
        } catch (RuntimeException e) {
            // A logger that fails must not end the protection, and there is nowhere to report it.
        }
    }

    /** Without the zone of a link-local address ("%eth0"), which means nothing elsewhere and is no address for fail2ban. */
    static String text(InetAddress address) {
        String s = address.getHostAddress();
        int zone = s.indexOf('%');
        return zone < 0 ? s : s.substring(0, zone);
    }

    /** One line, no control characters, not too long. */
    private static String clean(String detail) {
        StringBuilder sb = new StringBuilder(Math.min(detail.length(), MAX_DETAIL));
        for (int i = 0, n = Math.min(detail.length(), MAX_DETAIL); i < n; i++) {
            char c = detail.charAt(i);
            sb.append(Character.isISOControl(c) || c == '\u2028' || c == '\u2029' ? ' ' : c);
        }
        return sb.toString();
    }

    /** One line of the file. */
    static String line(OffsetDateTime time, Offence reason, String ip, int count, String detail) {
        String line = TIME.format(time) + " reason=" + reason.name() + " ip=" + ip + " count=" + count;
        // A detail may contain what a client sent. Without the replacements it could pretend to be another "reason=... ip=...",
        // and somebody else would be banned.
        return detail == null || detail.isEmpty() ? line : line + " detail=\"" + clean(detail).replace('"', '\'').replace('=', ':') + '"';
    }

    private synchronized void startWriter() {
        if (this.writer == null && !this.closed) {
            Thread t = new Thread(this::write, "aegis-netty security log");
            t.setDaemon(true);
            this.writer = t;
            t.start();
        }
    }

    private void write() {
        List<String> batch = new ArrayList<>();
        boolean end = false;
        while (!end) {
            try {
                batch.add(this.queue.take());
            } catch (InterruptedException e) {
                return;
            }
            this.queue.drainTo(batch);
            end = batch.removeIf(l -> l == END);
            if (!batch.isEmpty()) {
                try {
                    Files.createDirectories(this.file.toAbsolutePath().getParent());
                    try (BufferedWriter w = Files.newBufferedWriter(this.file, StandardCharsets.UTF_8, StandardOpenOption.CREATE, StandardOpenOption.APPEND)) {
                        for (String line : batch) {
                            w.write(line);
                            w.write('\n');
                        }
                    }
                } catch (IOException | RuntimeException e) { // whatever it is, the thread has to go on
                    if (this.writeErrors.hit(this.clock.getAsLong(), CONSOLE_INTERVAL_MILLIS) > 0) {
                        say("The security log " + this.file + " cannot be written: " + e);
                    }
                }
                batch.clear();
            }
        }
    }

    /** Writes what is left to the file and ends its thread. Waits up to two seconds for that. The console goes on getting lines. */
    @Override
    public void close() {
        Thread t;
        synchronized (this) {
            this.closed = true;
            t = this.writer;
            this.writer = null;
        }
        if (t != null) {
            try {
                if (this.queue.offer(END, 1, TimeUnit.SECONDS)) {
                    t.join(1000);
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
    }

    int consoleKeys() {
        return this.consoleLimits.map.size();
    }

    /** How often all addresses were looked at. */
    long scans() {
        return this.consoleLimits.scans.get();
    }
}
