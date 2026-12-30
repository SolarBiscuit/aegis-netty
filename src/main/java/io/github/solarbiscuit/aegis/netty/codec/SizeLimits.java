package io.github.solarbiscuit.aegis.netty.codec;

import io.netty.channel.Channel;

/**
 * How large frames and packets may be. Asked for every packet on the connection's Netty thread, so the answer can depend on the
 * state of the connection, for example on whether the player has logged in. It has to be quick.
 */
public interface SizeLimits {
    /**
     * The largest frame, without its length.
     *
     * @param channel the connection
     * @return the limit in bytes
     */
    int maxFrame(Channel channel);

    /**
     * The largest packet after decompression.
     *
     * @param channel the connection
     * @return the limit in bytes
     */
    int maxPacket(Channel channel);

    /**
     * What to write behind a limit in messages about data that is too large, for example {@code " (setting max-packet-size)"}, so that
     * people know where to change it.
     *
     * @param channel the connection
     * @return any text; nothing if this is not overridden
     */
    default String note(Channel channel) {
        return "";
    }

    /**
     * The same limits for every connection.
     *
     * @param maxFrame  the largest frame, without its length
     * @param maxPacket the largest packet after decompression
     * @return the limits
     */
    static SizeLimits fixed(int maxFrame, int maxPacket) {
        if (maxFrame < 0 || maxPacket < 0) {
            throw new IllegalArgumentException("negative limit: " + maxFrame + ", " + maxPacket);
        }
        return new SizeLimits() {
            @Override
            public int maxFrame(Channel channel) {
                return maxFrame;
            }

            @Override
            public int maxPacket(Channel channel) {
                return maxPacket;
            }
        };
    }
}
