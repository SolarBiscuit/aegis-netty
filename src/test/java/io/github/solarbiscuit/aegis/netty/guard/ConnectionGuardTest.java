package io.github.solarbiscuit.aegis.netty.guard;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.io.InputStream;
import java.net.InetSocketAddress;
import java.net.SocketAddress;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import io.netty.buffer.Unpooled;
import io.netty.channel.Channel;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInboundHandlerAdapter;
import io.netty.channel.embedded.EmbeddedChannel;
import io.netty.channel.local.LocalAddress;

/** What the guard does with a connection. Real sockets are in {@link GuardSocketTest}. */
@Timeout(20)
class ConnectionGuardTest {
    private final AtomicLong now = new AtomicLong();
    private final List<String> console = Collections.synchronizedList(new ArrayList<>());

    private ConnectionGuard guard(GuardSettings.Builder settings) {
        return new ConnectionGuard(settings.build(), new SecurityLog(this.console::add, null, "HINT", this.now::get, 100), this.now::get, 20);
    }

    private static EmbeddedChannel from(String address) {
        return from(new InetSocketAddress(address, 50_000));
    }

    private static EmbeddedChannel from(SocketAddress address) {
        return new EmbeddedChannel() {
            @Override
            protected SocketAddress remoteAddress0() {
                return address;
            }
        };
    }

    @Test
    void anAddressWithTooManyConnectionsIsRefusedUntilOneLogsInOrCloses() {
        ConnectionGuard guard = guard(GuardSettings.builder().throttle(100, Duration.ofSeconds(3), 2));
        EmbeddedChannel first = from("203.0.113.7");
        EmbeddedChannel second = from("203.0.113.7");
        assertTrue(guard.connected(first));
        assertTrue(guard.connected(second));
        EmbeddedChannel third = from("203.0.113.7");
        assertFalse(guard.connected(third));
        assertFalse(third.isOpen());
        assertEquals("Connection from 203.0.113.7 refused/closed: THROTTLE_PENDING", this.console.get(0));
        guard.loggedIn(first);
        assertTrue(guard.connected(from("203.0.113.7")));
        assertFalse(guard.connected(from("203.0.113.7")));
        first.close();
        assertFalse(guard.connected(from("203.0.113.7")), "it had logged in and does not count twice");
        second.close();
        assertTrue(guard.connected(from("203.0.113.7")));
        assertTrue(first.isOpen() == false && third.isOpen() == false);
    }

    /** Early and again when it is active, as for a listener that got its EarlyRefusal late: only that call sees the first connections (NTY-004). */
    @Test
    void aConnectionIsCountedOnce() {
        ConnectionGuard guard = guard(GuardSettings.builder().throttle(3, Duration.ofSeconds(3), 2));
        EmbeddedChannel first = from("203.0.113.7");
        for (int i = 0; i < 10; i++) {
            assertTrue(guard.connected(first));
        }
        assertTrue(guard.connected(from("203.0.113.7")), "one place was taken, not two");
        guard.loggedIn(first);
        assertTrue(guard.connected(first), "nor is it counted after its login");
        assertTrue(guard.connected(from("203.0.113.7")), "three connections, so three taken from the bucket");
        assertFalse(guard.connected(from("203.0.113.7")));
        assertTrue(first.isOpen());
    }

    @Test
    void whoIsRefusedEarlyIsNotPassedOn() {
        EmbeddedChannel listener = new EmbeddedChannel(new EarlyRefusal(guard(GuardSettings.builder().throttle(100, Duration.ofSeconds(3), 1))));
        EmbeddedChannel first = from("203.0.113.7");
        EmbeddedChannel second = from("203.0.113.7");
        listener.writeInbound(first);
        assertSame(first, listener.readInbound());
        listener.writeInbound(second);
        assertNull(listener.readInbound());
        assertTrue(first.isOpen());
        assertFalse(second.isOpen());
    }

    /** What Netty does when a socket option cannot be set, as on macOS for a client that is gone already. It never completes the closeFuture then. */
    @Test
    void aConnectionThatNettyDropsGivesItsPlaceBack() {
        EmbeddedChannel listener = new EmbeddedChannel(new EarlyRefusal(guard(GuardSettings.builder().throttle(100, Duration.ofSeconds(3), 1))), new ChannelInboundHandlerAdapter() {
            @Override
            public void channelRead(ChannelHandlerContext ctx, Object msg) {
                ((Channel) msg).unsafe().closeForcibly();
                ctx.fireChannelRead(msg);
            }
        });
        for (int i = 0; i < 5; i++) {
            EmbeddedChannel dropped = from("203.0.113.7");
            listener.writeInbound(dropped);
            assertSame(dropped, listener.readInbound(), "let in");
            assertFalse(dropped.isOpen());
            assertFalse(dropped.closeFuture().isDone(), "otherwise this tests nothing");
        }
    }

    @Test
    void c1_otherMessagesPassEarlyRefusal() {
        EmbeddedChannel listener = new EmbeddedChannel(new EarlyRefusal(guard(GuardSettings.builder())));
        assertTrue(listener.writeInbound("text"));
        assertEquals("text", listener.readInbound());
    }

    @Test
    void tooManyConnectionsInAShortTimeAreRefused() {
        ConnectionGuard guard = guard(GuardSettings.builder());
        for (int i = 0; i < 10; i++) {
            EmbeddedChannel c = from("203.0.113.7");
            assertTrue(guard.connected(c));
            c.close();
        }
        assertFalse(guard.connected(from("203.0.113.7")));
        assertEquals(List.of("Connection from 203.0.113.7 refused/closed: THROTTLE_RATE", "HINT"), this.console);
        this.now.addAndGet(300);
        assertTrue(guard.connected(from("203.0.113.7")));
    }

    @Test
    void wrongDataBansAndASlowLineDoesNot() {
        ConnectionGuard guard = guard(GuardSettings.builder());
        for (Offence o : Offence.values()) {
            String address = "203.0.113." + (100 + o.ordinal());
            EmbeddedChannel c = from(address);
            assertTrue(guard.connected(c));
            guard.offence(c, o, "detail");
            assertTrue(c.isOpen(), "closing is the caller's part");
            assertEquals(!o.bans(), guard.connected(from(address)), o.name());
            assertTrue(this.console.contains("Connection from " + address + " refused/closed: " + o + " - detail"), this.console::toString);
        }
    }

    @Test
    void trustedAddressesAndThisComputerAreLeftAlone() {
        ConnectionGuard guard = guard(GuardSettings.builder().trusted(List.of(AddressBlock.parse("10.0.0.0/8"))));
        for (String address : new String[] {"127.0.0.1", "::1", "10.1.2.3"}) {
            for (int i = 0; i < 50; i++) {
                EmbeddedChannel c = from(address);
                assertTrue(guard.connected(c));
                guard.offence(c, Offence.BAD_FRAME, "detail");
                guard.limitLogin(c, Duration.ofMillis(1), () -> true);
                assertEquals(-1, c.runScheduledPendingTasks(), "no time limit");
            }
        }
        assertEquals(List.of(), this.console);
    }

    @Test
    void withoutAThrottleOffencesAreStillWrittenDown() {
        ConnectionGuard guard = guard(GuardSettings.builder().noThrottle());
        EmbeddedChannel c = from("203.0.113.7");
        guard.offence(c, Offence.BAD_FRAME, "detail");
        for (int i = 0; i < 50; i++) {
            assertTrue(guard.connected(from("203.0.113.7")));
        }
        assertEquals(List.of("Connection from 203.0.113.7 refused/closed: BAD_FRAME - detail"), this.console);
    }

    @Test
    void connectionsWithoutAnAddressPass() {
        ConnectionGuard guard = guard(GuardSettings.builder().throttle(1, Duration.ofSeconds(3), 1));
        for (SocketAddress a : new SocketAddress[] {new LocalAddress("here"), null, InetSocketAddress.createUnresolved("example.invalid", 1)}) {
            for (int i = 0; i < 3; i++) {
                EmbeddedChannel c = from(a);
                assertTrue(guard.connected(c));
                guard.loggedIn(c);
                guard.offence(c, Offence.BAD_FRAME, null);
                guard.limitLogin(c, Duration.ofMillis(1), () -> true);
                guard.checkUnsent(c);
                assertTrue(c.isOpen());
            }
        }
    }

    @Test
    void whoeverDoesNotLogInInTimeIsClosedHoweverManyBytesItSends() throws Exception {
        ConnectionGuard guard = guard(GuardSettings.builder());
        EmbeddedChannel c = from("203.0.113.7");
        AtomicInteger asked = new AtomicInteger();
        long start = System.nanoTime(); // before the limit is set, or a pause of this thread in between would look like closing too early
        guard.limitLogin(c, Duration.ofMillis(300), () -> asked.incrementAndGet() > 0);
        while (c.isOpen() && System.nanoTime() - start < 3_000_000_000L) {
            c.writeInbound(Unpooled.wrappedBuffer(new byte[1]));
            Thread.sleep(5);
            c.runScheduledPendingTasks();
        }
        assertFalse(c.isOpen());
        assertTrue(System.nanoTime() - start >= 300_000_000, "not too early");
        assertEquals(1, asked.get());
        assertEquals(List.of("Connection from 203.0.113.7 refused/closed: PRE_LOGIN_TIMEOUT - no login after 0 s"), this.console);
        assertTrue(guard.connected(from("203.0.113.7")), "not banned");
        c.finishAndReleaseAll();
    }

    @Test
    void whoeverHasLoggedInStays() throws Exception {
        ConnectionGuard guard = guard(GuardSettings.builder());
        EmbeddedChannel c = from("203.0.113.7");
        guard.limitLogin(c, Duration.ofMillis(10), () -> false);
        Thread.sleep(30);
        assertEquals(-1, c.runScheduledPendingTasks(), "asked once");
        assertTrue(c.isOpen());
        assertEquals(List.of(), this.console);
    }

    @Test
    void aClosedConnectionLeavesNoTimer() {
        ConnectionGuard guard = guard(GuardSettings.builder());
        EmbeddedChannel c = from("203.0.113.7");
        guard.limitLogin(c, Duration.ofMinutes(1), () -> true);
        assertTrue(c.runScheduledPendingTasks() > 0);
        c.close();
        assertEquals(-1, c.runScheduledPendingTasks());
        guard.limitLogin(c, Duration.ofMinutes(1), () -> true);
        assertEquals(-1, c.runScheduledPendingTasks(), "refused before the time started");
    }

    @Test
    void c10_theSettingsCanChange() {
        ConnectionGuard guard = guard(GuardSettings.builder());
        guard.offence(from("203.0.113.7"), Offence.BAD_FRAME, null);
        assertFalse(guard.connected(from("203.0.113.7")));
        guard.settings(GuardSettings.builder().trusted(List.of(AddressBlock.parse("203.0.113.7"))).build());
        assertTrue(guard.connected(from("203.0.113.7")));
        this.console.clear();
        guard.offence(from("203.0.113.7"), Offence.OVERSIZED_FRAME, null);
        assertEquals(List.of(), this.console);
    }

    /** Loads the library's classes a second time, as a second mod with its own copy would. */
    private static final class Copy extends ClassLoader {
        Copy() {
            super(ConnectionGuard.class.getClassLoader());
        }

        @Override
        protected Class<?> loadClass(String name, boolean resolve) throws ClassNotFoundException {
            if (!name.startsWith("io.github.solarbiscuit.aegis.netty.")) {
                return super.loadClass(name, resolve);
            }
            synchronized (getClassLoadingLock(name)) {
                Class<?> c = findLoadedClass(name);
                if (c == null) {
                    try (InputStream in = getParent().getResourceAsStream(name.replace('.', '/') + ".class")) {
                        byte[] b = in.readAllBytes();
                        c = defineClass(name, b, 0, b.length);
                    } catch (IOException e) {
                        throw new ClassNotFoundException(name, e);
                    }
                }
                return c;
            }
        }
    }

    @Test
    void twoCopiesOfTheLibraryWatchTheSameConnection() throws Exception {
        ClassLoader copy = new Copy();
        Class<?> guardClass = copy.loadClass(ConnectionGuard.class.getName());
        Class<?> settingsClass = copy.loadClass(GuardSettings.class.getName());
        Class<?> logClass = copy.loadClass(SecurityLog.class.getName());
        assertNotSame(ConnectionGuard.class, guardClass);
        Object builder = settingsClass.getMethod("builder").invoke(null);
        Object settings = builder.getClass().getMethod("build").invoke(builder);
        Consumer<String> other = line -> {
        };
        Object theirs = guardClass.getConstructor(settingsClass, logClass).newInstance(settings, logClass.getConstructor(Consumer.class, Path.class).newInstance(other, null));
        ConnectionGuard ours = guard(GuardSettings.builder());

        for (int i = 0; i < 9; i++) {
            EmbeddedChannel c = from("203.0.113.7");
            assertTrue(ours.connected(c));
            assertEquals(true, guardClass.getMethod("connected", Channel.class).invoke(theirs, c));
            ours.loggedIn(c);
            guardClass.getMethod("loggedIn", Channel.class).invoke(theirs, c);
        }
    }
}
