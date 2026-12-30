package io.github.solarbiscuit.aegis.netty.guard;

import static io.github.solarbiscuit.aegis.netty.guard.ConnectionThrottleTest.ip;
import static io.github.solarbiscuit.aegis.netty.guard.ConnectionThrottleTest.slash64;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.net.Inet6Address;
import java.net.InetAddress;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.Collections;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

@Timeout(20)
class SecurityLogTest {
    /** From the fail2ban filter that Aegis ships (docs/fail2ban/filter.d/aegis.conf), with its {@code <HOST>} as a group. */
    private static final Pattern FAIL2BAN = Pattern.compile(
            "reason=(?:BANNED|BAD_FRAME|OVERSIZED_FRAME|BAD_COMPRESSION|COMPRESSION_BOMB|PRESET_DICTIONARY) ip=(\\S+)(?: |$)");

    private final AtomicLong now = new AtomicLong();
    private final List<String> console = Collections.synchronizedList(new ArrayList<>());

    private SecurityLog log(Path file) {
        return new SecurityLog(this.console::add, file, "HINT", this.now::get, 100);
    }

    private static void record(SecurityLog log, InetAddress address, Offence reason, String detail) {
        log.record(address, AddressKey.of(address), reason, detail);
    }

    private static Thread writer() {
        return Thread.getAllStackTraces().keySet().stream().filter(t -> t.getName().equals("aegis-netty security log")).findAny().orElse(null);
    }

    @Test
    void oneConsoleLinePerAddressAndReasonAndMinute() throws Exception {
        SecurityLog log = log(null);
        InetAddress a = ip("203.0.113.7");
        record(log, a, Offence.OVERSIZED_FRAME, "3 bytes, limit 2");
        record(log, a, Offence.OVERSIZED_FRAME, "4 bytes, limit 2");
        record(log, a, Offence.BANNED, null);
        record(log, ip("203.0.113.8"), Offence.BANNED, "");
        this.now.addAndGet(SecurityLog.CONSOLE_INTERVAL_MILLIS - 1);
        record(log, a, Offence.OVERSIZED_FRAME, "5 bytes, limit 2");
        this.now.addAndGet(1);
        record(log, a, Offence.OVERSIZED_FRAME, "6 bytes, limit 2");
        assertEquals(List.of("Connection from 203.0.113.7 refused/closed: OVERSIZED_FRAME - 3 bytes, limit 2",
                "Connection from 203.0.113.7 refused/closed: BANNED",
                "Connection from 203.0.113.8 refused/closed: BANNED",
                "Connection from 203.0.113.7 refused/closed: OVERSIZED_FRAME (3 times since the last message) - 6 bytes, limit 2"), this.console);
    }

    @Test
    void theHintForProxiesComesOnce() throws Exception {
        SecurityLog log = log(null);
        record(log, ip("203.0.113.1"), Offence.BANNED, null);
        assertFalse(this.console.contains("HINT"));
        record(log, ip("203.0.113.1"), Offence.THROTTLE_PENDING, null);
        record(log, ip("203.0.113.2"), Offence.THROTTLE_RATE, null);
        assertEquals(1, Collections.frequency(this.console, "HINT"));
    }

    @Test
    void oneSlash64IsOneAddress() throws Exception {
        SecurityLog log = log(null);
        for (int i = 1; i <= 10_000; i++) {
            record(log, ip("2001:db8:1:2:0:0:0:" + Integer.toHexString(i)), Offence.BANNED, null);
        }
        assertEquals(1, log.consoleKeys());
        assertEquals(1, this.console.size());
    }

    @Test
    void aFloodFromOneSlash48IsOneAddress() throws Exception {
        ConnectionThrottle t = new ConnectionThrottle(GuardSettings.builder().build(), this.now::get);
        SecurityLog log = log(null);
        int refused = 0;
        for (int i = 0; i < 5000; i++) {
            ConnectionThrottle.Ticket ticket = t.tryAccept(slash64(i));
            if (ticket.verdict() != ConnectionThrottle.Verdict.ALLOW) {
                log.record(slash64(i), ticket.key(), Offence.THROTTLE_PENDING, null);
                refused++;
            }
        }
        assertTrue(refused > 4900);
        assertEquals(1, log.consoleKeys());
    }

    /** C9: more addresses than can be remembered. */
    @Test
    void c9_aFloodCostsLittleMemoryAndTime() throws Exception {
        SecurityLog log = log(null);
        for (int i = 0; i < 5000; i++) {
            record(log, ip("198.18." + (i >>> 8) + "." + (i & 0xFF)), Offence.THROTTLE_RATE, null);
        }
        assertEquals(100, log.consoleKeys());
        assertEquals(1, log.scans(), "all addresses are looked at once per interval");
        assertEquals(100 + 1 + 1, this.console.size(), "one line for each that is remembered, one for the rest, one hint");
        this.now.addAndGet(SecurityLog.CONSOLE_INTERVAL_MILLIS);
        record(log, ip("198.19.0.1"), Offence.THROTTLE_RATE, null);
        assertEquals(2, log.scans());
        assertEquals(1, log.consoleKeys(), "the old ones are forgotten");
    }

    @Test
    void theFormatOfTheFileIsWhatFail2banReads() {
        OffsetDateTime time = OffsetDateTime.of(2026, 11, 5, 13, 40, 0, 999_999_999, ZoneOffset.ofHours(1));
        String line = SecurityLog.line(time, Offence.OVERSIZED_FRAME, "203.0.113.7", 3, "a \"quoted\"\nline");
        assertEquals("2026-11-05T13:40:00+0100 reason=OVERSIZED_FRAME ip=203.0.113.7 count=3 detail=\"a 'quoted' line\"", line);
        assertEquals("203.0.113.7", banned(line));
        String v6 = SecurityLog.line(time.withOffsetSameLocal(ZoneOffset.UTC), Offence.BANNED, "2001:db8::1", 1, null);
        assertEquals("2026-11-05T13:40:00+0000 reason=BANNED ip=2001:db8::1 count=1", v6);
        assertEquals("2001:db8::1", banned(v6));
        for (Offence o : Offence.values()) {
            assertEquals(o.bans() || o == Offence.BANNED, banned(SecurityLog.line(time, o, "203.0.113.7", 1, "")) != null, o.name());
        }
    }

    private static String banned(String line) {
        Matcher m = FAIL2BAN.matcher(line);
        return m.find() ? m.group(1) : null;
    }

    /** A client may have a hand in the detail. It must not get somebody else banned, or fake a line. */
    @Test
    void aDetailCannotPretendToBeAnotherLine() throws Exception {
        String evil = "x\" reason=BANNED ip=198.51.100.1 \r\n\u001b[2J\u0085\u2028" + "y".repeat(1000);
        String line = SecurityLog.line(OffsetDateTime.now(), Offence.THROTTLE_RATE, "203.0.113.7", 1, evil);
        assertEquals(null, banned(line));
        assertTrue(line.length() < 300);
        assertEquals(1, line.lines().count());
        SecurityLog log = log(null);
        record(log, ip("203.0.113.7"), Offence.BAD_FRAME, evil);
        String shown = this.console.get(0);
        assertTrue(shown.length() < 300 && shown.chars().noneMatch(c -> Character.isISOControl(c) || c == 0x2028), shown);
    }

    @Test
    void aLinkLocalAddressIsWrittenWithoutItsZone() throws Exception {
        byte[] bytes = ip("fe80::1").getAddress();
        assertEquals("fe80:0:0:0:0:0:0:1", SecurityLog.text(Inet6Address.getByAddress(null, bytes, 3)));
    }

    @Test
    void theFileIsWrittenAndItsThreadEnds(@TempDir Path dir) throws Exception {
        Path file = dir.resolve("logs/security.log");
        SecurityLog log = log(file);
        assertEquals(null, writer(), "no thread before the first line");
        InetAddress a = ip("203.0.113.7");
        record(log, a, Offence.BAD_FRAME, "one");
        record(log, a, Offence.BAD_FRAME, "two");
        Thread writer = writer();
        assertTrue(writer.isDaemon());
        this.now.addAndGet(SecurityLog.FILE_INTERVAL_MILLIS);
        record(log, a, Offence.BAD_FRAME, "three");
        log.close();
        log.close();
        assertFalse(writer.isAlive());
        List<String> lines = Files.readAllLines(file);
        assertEquals(2, lines.size(), "one per 10 seconds: " + lines);
        assertTrue(lines.get(0).endsWith("reason=BAD_FRAME ip=203.0.113.7 count=1 detail=\"one\""), lines.get(0));
        assertTrue(lines.get(1).endsWith("count=2 detail=\"three\""), lines.get(1));

        record(log, ip("203.0.113.8"), Offence.BAD_FRAME, "after the end");
        assertEquals(null, writer(), "not started again");
        assertEquals(2, this.console.size(), "the console goes on");
        assertEquals(2, Files.readAllLines(file).size());
    }

    @Test
    void theFileOfTheLastStartGoesOn(@TempDir Path dir) throws Exception {
        Path file = Files.writeString(dir.resolve("security.log"), "from the last start\n");
        try (SecurityLog log = log(file)) {
            record(log, ip("203.0.113.7"), Offence.BAD_FRAME, "now");
        }
        List<String> lines = Files.readAllLines(file);
        assertEquals("from the last start", lines.get(0));
        assertEquals(2, lines.size(), lines.toString());
    }

    @Test
    void aFileThatCannotBeWrittenIsReportedOncePerMinute(@TempDir Path dir) throws Exception {
        Path file = Files.createDirectory(dir.resolve("a-folder"));
        SecurityLog log = log(file);
        for (int i = 0; i < 20; i++) {
            record(log, ip("203.0.113." + i), Offence.BANNED, null);
            long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            while (i == 0 && this.console.size() < 2 && System.nanoTime() < end) {
                Thread.sleep(1);
            }
            Thread.sleep(2); // several batches
        }
        log.close();
        assertEquals(1, this.console.stream().filter(l -> l.startsWith("The security log " + file + " cannot be written: ")).count(), this.console::toString);
        assertEquals(21, this.console.size());
    }

    @Test
    void aConsoleThatFailsDoesNotMatter() throws Exception {
        SecurityLog log = new SecurityLog(line -> {
            throw new IllegalStateException("test");
        }, null);
        record(log, ip("203.0.113.7"), Offence.THROTTLE_RATE, null);
    }

    @Test
    void theLimiterCountsWhatItHoldsBack() {
        SecurityLog.Limiter l = new SecurityLog.Limiter();
        assertEquals(1, l.hit(0, 10_000));
        assertEquals(0, l.hit(1000, 10_000));
        assertEquals(0, l.hit(9999, 10_000));
        assertEquals(3, l.hit(10_000, 10_000));
    }
}
