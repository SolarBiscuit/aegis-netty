package io.github.solarbiscuit.aegis.netty.guard;

/**
 * Something a client did that no working client does. The names are part of the security log's format, so they never change;
 * later versions can add more, so a {@code switch} over them needs a {@code default}.
 */
public enum Offence {
    /** A frame length that is not a number from 0 to 2147483647 in at most five bytes. */
    BAD_FRAME,
    /** A frame that is larger than the limit. */
    OVERSIZED_FRAME
}
