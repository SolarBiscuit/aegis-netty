package io.github.solarbiscuit.aegis.netty.guard;

/**
 * Something a client did that no working client does. The names are part of the security log's format, so they never change;
 * later versions can add more, so a {@code switch} over them needs a {@code default}.
 */
public enum Offence {
    /** A frame length that is not a number from 0 to 2147483647 in at most five bytes. */
    BAD_FRAME,
    /** A frame that is larger than the limit. */
    OVERSIZED_FRAME,
    /** A compressed packet that is damaged, or whose size is wrong. */
    BAD_COMPRESSION,
    /** A compressed packet that claims a size above the limit, or more than its data can become. */
    COMPRESSION_BOMB,
    /** A compressed packet that asks for a preset dictionary. The protocol has none. */
    PRESET_DICTIONARY
}
