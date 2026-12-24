package io.github.solarbiscuit.aegis.netty.guard;

import java.net.InetAddress;
import java.net.UnknownHostException;

import io.netty.util.NetUtil;

/** An IP address or a block of them: {@code 203.0.113.7}, {@code 10.0.0.0/8} or {@code 2001:db8::/32}. */
public final class AddressBlock {
    private final InetAddress network;
    private final byte[] bytes;
    private final int prefix;

    private AddressBlock(InetAddress network, int prefix) {
        this.network = network;
        this.bytes = network.getAddress();
        this.prefix = prefix;
    }

    /**
     * Reads an address or a block. Never asks a name server, and does not guess what a short form such as {@code 10.1} means.
     *
     * @param text the address, with or without a slash and the length of the prefix
     * @return the block
     * @throws IllegalArgumentException if it is anything else
     */
    public static AddressBlock parse(String text) {
        String t = text.trim();
        int slash = t.indexOf('/');
        byte[] address = NetUtil.createByteArrayFromIpAddressString(slash < 0 ? t : t.substring(0, slash));
        if (address == null) {
            throw new IllegalArgumentException("not an IP address: " + text);
        }
        try {
            InetAddress network = InetAddress.getByAddress(address); // turns ::ffff:1.2.3.4 into the IPv4 address
            int bits = network.getAddress().length * 8;
            int prefix = slash < 0 ? bits : Integer.parseInt(t.substring(slash + 1));
            if (prefix >= 0 && prefix <= bits) {
                return new AddressBlock(network, prefix);
            }
        } catch (NumberFormatException e) {
            // below
        } catch (UnknownHostException e) {
            throw new AssertionError(e); // only for a wrong number of bytes
        }
        throw new IllegalArgumentException("wrong length of the prefix: " + text);
    }

    /**
     * Whether an address is in this block.
     *
     * @param address any address
     * @return false also when one is IPv4 and the other IPv6
     */
    public boolean contains(InetAddress address) {
        byte[] a = address.getAddress();
        if (a.length != this.bytes.length) {
            return false;
        }
        int full = this.prefix / 8;
        for (int i = 0; i < full; i++) {
            if (a[i] != this.bytes[i]) {
                return false;
            }
        }
        int rest = this.prefix % 8;
        return rest == 0 || (a[full] & 0xFF) >>> 8 - rest == (this.bytes[full] & 0xFF) >>> 8 - rest;
    }

    @Override
    public String toString() {
        return this.network.getHostAddress() + "/" + this.prefix;
    }
}
