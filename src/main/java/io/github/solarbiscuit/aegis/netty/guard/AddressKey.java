package io.github.solarbiscuit.aegis.netty.guard;

import java.net.Inet6Address;
import java.net.InetAddress;

/**
 * What connections are counted by: an IPv4 address, an IPv6 /64 (what one household usually gets) or an IPv6 /48 (see
 * {@link ConnectionThrottle}). Two numbers and no text, so that refusing a connection is cheap.
 */
final class AddressKey implements Comparable<AddressKey> {
    private static final int IPV4 = 1;
    private static final int IPV6_64 = 2;
    private static final int IPV6_48 = 3;

    private final long bits;
    /** One of the kinds above, plus the tag shifted left by 8. */
    private final int kind;

    private AddressKey(long bits, int kind) {
        this.bits = bits;
        this.kind = kind;
    }

    static AddressKey of(InetAddress address) {
        byte[] b = address.getAddress();
        boolean v6 = address instanceof Inet6Address;
        long bits = 0;
        for (int i = 0, n = v6 ? 8 : 4; i < n; i++) {
            bits = bits << 8 | b[i] & 0xFF;
        }
        return new AddressKey(bits, v6 ? IPV6_64 : IPV4);
    }

    /** The /48 around an IPv6 /64, null for anything else. */
    AddressKey slash48() {
        return this.kind == IPV6_64 ? new AddressKey(this.bits & 0xFFFF_FFFF_FFFF_0000L, IPV6_48) : null;
    }

    /** Another key for the same address, for maps that count several things per address. */
    AddressKey tagged(int tag) {
        return new AddressKey(this.bits, this.kind & 0xFF | tag + 1 << 8);
    }

    @Override
    public boolean equals(Object o) {
        return o instanceof AddressKey k && k.bits == this.bits && k.kind == this.kind;
    }

    /** Mixed well, because whoever floods the server also picks the addresses. */
    @Override
    public int hashCode() {
        long h = (this.bits ^ this.kind) * 0x9E3779B97F4A7C15L;
        h = (h ^ h >>> 32) * 0xD6E8FEB86659FD93L;
        return (int) (h ^ h >>> 32);
    }

    /** Lets ConcurrentHashMap order the keys of an overfull bucket. */
    @Override
    public int compareTo(AddressKey o) {
        int c = Long.compare(this.bits, o.bits);
        return c != 0 ? c : Integer.compare(this.kind, o.kind);
    }
}
