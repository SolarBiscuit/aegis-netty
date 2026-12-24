package io.github.solarbiscuit.aegis.netty.guard;

/**
 * Why a connection was refused or closed. The names are part of the security log's format, so they never change; later versions
 * can add more, so a {@code switch} over them needs a {@code default}.
 */
public enum Offence {
    /** Too many new connections from one address. Players who share an address can cause it. */
    THROTTLE_RATE(false),
    /** Too many connections from one address that have not logged in. Players who share an address can cause it. */
    THROTTLE_PENDING(false),
    /** Did not start to log in before the time was up. */
    PRE_LOGIN_TIMEOUT(false),
    /** Stopped taking what the server sends, with a lot of it waiting. A bad line can cause it. */
    SLOW_READER(false),
    /** Refused because the address is banned for an earlier offence. */
    BANNED(false),
    /** A frame length that is not a number from 0 to 2147483647 in at most five bytes. */
    BAD_FRAME(true),
    /** A frame that is larger than the limit. */
    OVERSIZED_FRAME(true),
    /** A compressed packet that is damaged, or whose size is wrong. */
    BAD_COMPRESSION(true),
    /** A compressed packet that claims a size above the limit, or more than its data can become. */
    COMPRESSION_BOMB(true),
    /** A compressed packet that asks for a preset dictionary. The protocol has none. */
    PRESET_DICTIONARY(true);

    private final boolean bans;

    Offence(boolean bans) {
        this.bans = bans;
    }

    /**
     * Whether the address is banned for it. Only for what no working client does.
     *
     * @return true for wrong data, false for everything that a bad line or a shared address can cause
     */
    public boolean bans() {
        return this.bans;
    }
}
