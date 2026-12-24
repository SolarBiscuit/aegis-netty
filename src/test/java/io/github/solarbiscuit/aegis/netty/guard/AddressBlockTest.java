package io.github.solarbiscuit.aegis.netty.guard;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.net.InetAddress;
import java.time.Duration;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

class AddressBlockTest {
    private static boolean in(String block, String address) throws Exception {
        return AddressBlock.parse(block).contains(InetAddress.getByName(address));
    }

    @Test
    void blocksContainTheirAddresses() throws Exception {
        assertTrue(in("10.0.0.0/8", "10.255.0.1"));
        assertFalse(in("10.0.0.0/8", "11.0.0.1"));
        assertTrue(in("10.1.2.3/8", "10.9.9.9"), "the rest of the address does not matter");
        assertTrue(in("192.168.1.128/25", "192.168.1.200"));
        assertFalse(in("192.168.1.128/25", "192.168.1.100"));
        assertTrue(in("203.0.113.7", "203.0.113.7"));
        assertFalse(in("203.0.113.7", "203.0.113.6"));
        assertTrue(in("0.0.0.0/0", "203.0.113.7"));
        assertTrue(in(" 2001:db8::/32 ", "2001:db8:ffff::1"));
        assertFalse(in("2001:db8::/33", "2001:db8:ffff::1"));
        assertFalse(in("2001:db8::/32", "32.1.13.184"), "the same first bytes, but IPv4");
        assertFalse(in("0.0.0.0/0", "2001:db8::1"));
        assertTrue(in("::ffff:192.0.2.1", "192.0.2.1"), "IPv4 written as IPv6 is IPv4");
        assertEquals("10.0.0.0/8", AddressBlock.parse("10.0.0.0/8").toString());
        assertEquals("203.0.113.7/32", AddressBlock.parse("203.0.113.7").toString());
    }

    @Test
    void anythingElseIsRefusedWithoutAskingANameServer() {
        assertThrows(IllegalArgumentException.class, () -> AddressBlock.parse("10.0.0.0/x")); // loads the classes, which can take longer
        Assertions.assertTimeoutPreemptively(Duration.ofMillis(200), () -> {
            for (String s : new String[] {"", " ", "/8", "example.com", "cafe", "999.1.1.1", "10.1", "10.0.0.256", "1.2.3.4.5", "2001:db8::g", "10.0.0.0/8/8", "10.0.0.0/", "10.0.0.0/33",
                    "10.0.0.0/-1", "2001:db8::/129", "10.0.0.0/99999999999"}) {
                String message = assertThrows(IllegalArgumentException.class, () -> AddressBlock.parse(s), s).getMessage();
                assertTrue(message.endsWith(": " + s), message);
            }
        });
    }
}
