package io.github.solarbiscuit.aegis.netty.codec;

import io.netty.buffer.ByteBuf;
import io.netty.handler.codec.DecoderException;

/**
 * Minecraft's VarInts: seven bits per byte, the lowest first, and the top bit of a byte says that another one follows. Negative
 * numbers take five bytes.
 */
public final class VarInts {
    /** The most bytes a VarInt has. */
    public static final int MAX_BYTES = 5;

    private VarInts() {
    }

    /**
     * How many bytes {@link #write} needs.
     *
     * @param value any number
     * @return 1 to 5
     */
    public static int size(int value) {
        int bits = Integer.SIZE - Integer.numberOfLeadingZeros(value | 1);
        return (bits + 6) / 7;
    }

    /**
     * Writes a number in as few bytes as possible.
     *
     * @param out   where to
     * @param value any number
     */
    public static void write(ByteBuf out, int value) {
        if (value >>> 7 == 0) {
            out.writeByte(value);
        } else if (value >>> 14 == 0) {
            out.writeShortLE(value & 0x7F | (value & 0x7F << 7) << 1 | 0x80);
        } else {
            writeLong(out, value); // rare, and apart so that the JIT can inline the rest
        }
    }

    private static void writeLong(ByteBuf out, int value) {
        // Each group of seven bits in a byte of its own, and the top bit of every byte but the last.
        int spread = value & 0x7F | (value & 0x7F << 7) << 1 | (value & 0x7F << 14) << 2 | (value & 0x7F << 21) << 3;
        switch (size(value)) {
            case 3 -> out.writeMediumLE(spread | 0x8080);
            case 4 -> out.writeIntLE(spread | 0x808080);
            default -> {
                out.writeIntLE(spread | 0x80808080);
                out.writeByte(value >>> 28);
            }
        }
    }

    /**
     * Reads a number. It may have more bytes than necessary, up to five.
     *
     * @param in where from
     * @return the number
     * @throws DecoderException          if it does not end after five bytes
     * @throws IndexOutOfBoundsException if the buffer ends first
     */
    public static int read(ByteBuf in) {
        int value = 0;
        for (int shift = 0; shift < 7 * MAX_BYTES; shift += 7) {
            byte b = in.readByte();
            value |= (b & 0x7F) << shift;
            if (b >= 0) {
                return value;
            }
        }
        throw new DecoderException("a VarInt has more than " + MAX_BYTES + " bytes");
    }
}
