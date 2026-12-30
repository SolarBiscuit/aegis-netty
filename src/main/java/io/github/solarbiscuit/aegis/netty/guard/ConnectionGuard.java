package io.github.solarbiscuit.aegis.netty.guard;

import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.time.Duration;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import java.util.function.LongSupplier;

import io.github.solarbiscuit.aegis.netty.guard.ConnectionThrottle.Ticket;
import io.netty.channel.Channel;
import io.netty.channel.ChannelOption;
import io.netty.util.AttributeKey;
import io.netty.util.concurrent.ScheduledFuture;

/**
 * Protects a server from clients that connect too often, never log in, stop reading or send wrong data. One per server, for all
 * its connections, on any thread.
 * <p>
 * <b>Behind a proxy</b> all players have the proxy's address. Then the proxy has to be {@linkplain GuardSettings.Builder#trusted trusted},
 * or the throttle {@linkplain GuardSettings.Builder#noThrottle turned off}. Otherwise the server refuses players.
 * <p>
 * Refused connections are reset and not closed in the usual way, so that a flood leaves nothing behind in the operating system.
 */
public final class ConnectionGuard implements OffenceListener {
    /** With a name of its own: two mods can each bring a copy of this class, and Netty's names are shared by everybody. */
    private static final AttributeKey<State> STATE = AttributeKey.newInstance("aegis-netty guard " + UUID.randomUUID());

    private final SecurityLog log;
    private final ConnectionThrottle throttle;
    final long sampleMillis;
    private volatile GuardSettings settings;

    /**
     * A guard for one server.
     *
     * @param settings the limits
     * @param log      told about everything that is refused. Whoever made it closes it
     */
    public ConnectionGuard(GuardSettings settings, SecurityLog log) {
        this(settings, log, ConnectionThrottle.clock(), 1000);
    }

    ConnectionGuard(GuardSettings settings, SecurityLog log, LongSupplier clock, long sampleMillis) {
        this.settings = settings;
        this.log = log;
        this.throttle = new ConnectionThrottle(settings, clock);
        this.sampleMillis = sampleMillis;
    }

    /** What is known about one connection. */
    private static final class State {
        final SlowReader slowReader;
        volatile Ticket ticket;

        State(ConnectionGuard guard, Channel channel) {
            this.slowReader = new SlowReader(guard, channel);
        }
    }

    /**
     * Changes the limits. They apply to the next connection and the next look at each open one.
     *
     * @param settings the new limits
     */
    public void settings(GuardSettings settings) {
        this.throttle.settings(settings);
        this.settings = settings;
    }

    GuardSettings settings() {
        return this.settings;
    }

    /**
     * To be called for each new connection, as early as possible. Resets it if its address has too many or is banned. Otherwise it
     * counts as not logged in until {@link #loggedIn} is called or it is closed. {@link EarlyRefusal} does this where it costs least.
     * A connection is only counted once, however often this is called.
     *
     * @param channel the new connection. It does not have to be registered with a Netty thread yet
     * @return false if it was refused and is closed
     */
    public boolean connected(Channel channel) {
        InetAddress address = address(channel);
        if (address == null) {
            return true;
        }
        State known = channel.attr(STATE).get();
        if (known != null && known.ticket != null) {
            return true;
        }
        Ticket ticket = this.throttle.tryAccept(address);
        Offence reason;
        switch (ticket.verdict()) {
            case RATE -> reason = Offence.THROTTLE_RATE;
            case PENDING -> reason = Offence.THROTTLE_PENDING;
            case BANNED -> reason = Offence.BANNED;
            case ALLOW -> {
                state(channel).ticket = ticket;
                channel.closeFuture().addListener(f -> ticket.leftPending());
                return true;
            }
            default -> {
                return true;
            }
        }
        reset(channel);
        this.log.record(address, ticket.key(), reason, null);
        return false;
    }

    /**
     * Gives a new connection a limited time to log in, however many bytes it sends. Trusted addresses have no limit.
     *
     * @param channel    the connection, registered with its Netty thread
     * @param time       from now on
     * @param loggingIn  asked once, on the Netty thread, when the time is up: true if the connection still has not got far enough, and
     *                   is to be closed
     */
    public void limitLogin(Channel channel, Duration time, BooleanSupplier loggingIn) {
        InetAddress address = address(channel);
        if (address == null || this.settings.isExempt(address)) {
            return;
        }
        ScheduledFuture<?> timeout = channel.eventLoop().schedule(() -> {
            if (channel.isOpen() && loggingIn.getAsBoolean()) {
                reset(channel);
                offence(address, Offence.PRE_LOGIN_TIMEOUT, "no login after " + time.toSeconds() + " s");
            }
        }, time.toMillis(), TimeUnit.MILLISECONDS);
        channel.closeFuture().addListener(f -> timeout.cancel(false)); // at once if it is closed already
    }

    /**
     * The client has logged in. It no longer counts against its address.
     *
     * @param channel the connection
     */
    public void loggedIn(Channel channel) {
        State state = channel.attr(STATE).get();
        if (state != null && state.ticket != null) {
            state.ticket.leftPending();
        }
    }

    /**
     * To be called now and then for each connection, for example once per tick. Netty keeps what a client does not take in memory,
     * without a limit. This closes the connection when that is too much; see {@link GuardSettings.Builder#slowReaders}. Costs next
     * to nothing while little is waiting.
     *
     * @param channel the connection, registered with its Netty thread
     */
    public void checkUnsent(Channel channel) {
        GuardSettings s = this.settings;
        if (s.slowReaders && SlowReader.unsent(channel) > s.unsentSoft) {
            state(channel).slowReader.watch();
        }
    }

    boolean isWatching(Channel channel) {
        State state = channel.attr(STATE).get();
        return state != null && state.slowReader.isWatching();
    }

    /**
     * A connection sent wrong data. Writes it down and, if the offence {@linkplain Offence#bans() deserves it}, bans the address.
     * Does not close the connection: whoever found the wrong data does that. Does nothing for trusted addresses.
     */
    @Override
    public void offence(Channel channel, Offence offence, String detail) {
        InetAddress address = address(channel);
        if (address != null && !this.settings.isExempt(address)) {
            offence(address, offence, detail);
        }
    }

    private void offence(InetAddress address, Offence offence, String detail) {
        if (offence.bans()) {
            this.throttle.ban(address);
        }
        this.log.record(address, this.throttle.countedBy(address), offence, detail);
    }

    /** Leaves a line also for trusted addresses, or a player would be gone without a reason. */
    void slowReader(Channel channel, String detail) {
        InetAddress address = address(channel); // unknown once closed
        reset(channel);
        if (address == null || this.settings.isExempt(address)) {
            this.log.say(address == null ? String.valueOf(channel) : SecurityLog.text(address), Offence.SLOW_READER, 1, detail);
        } else {
            offence(address, Offence.SLOW_READER, detail);
        }
    }

    private State state(Channel channel) {
        State state = channel.attr(STATE).get();
        if (state == null) {
            State created = new State(this, channel);
            state = channel.attr(STATE).setIfAbsent(created);
            if (state == null) {
                state = created;
            }
        }
        return state;
    }

    private static InetAddress address(Channel channel) {
        return channel.remoteAddress() instanceof InetSocketAddress a ? a.getAddress() : null;
    }

    /** Closes with a TCP reset: a normal close would leave an entry in the operating system for minutes. */
    private static void reset(Channel channel) {
        try {
            channel.config().setOption(ChannelOption.SO_LINGER, 0);
        } catch (RuntimeException e) {
            // Already closed by the client, or a transport without this option. Closing is still right.
        }
        if (channel.isRegistered()) {
            channel.close();
        } else {
            channel.unsafe().closeForcibly();
        }
    }
}
