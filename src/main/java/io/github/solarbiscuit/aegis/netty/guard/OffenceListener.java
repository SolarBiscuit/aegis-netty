package io.github.solarbiscuit.aegis.netty.guard;

import io.netty.channel.Channel;

/** Is told about offences, on the connection's Netty thread, before the exception that ends the connection is thrown. */
@FunctionalInterface
public interface OffenceListener {
    /** Does nothing. For a client, which has nobody to blame. */
    OffenceListener NONE = (channel, offence, detail) -> {
    };

    /**
     * A connection sent wrong data.
     *
     * @param channel the connection
     * @param offence what is wrong
     * @param detail  for a log, for example the size that was claimed
     */
    void offence(Channel channel, Offence offence, String detail);
}
