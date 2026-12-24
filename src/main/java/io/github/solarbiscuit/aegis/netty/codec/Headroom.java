package io.github.solarbiscuit.aegis.netty.codec;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.CompositeByteBuf;

/**
 * Spare bytes in front of an outgoing packet. The handlers after the packet encoder write their headers there, instead of copying
 * the packet or sending the header as a buffer of its own.
 * <p>
 * The packet encoder has to {@link #reserve} them in the buffer it allocates. Handlers that know nothing about this see a buffer
 * whose reader index is not 0, which is normal in Netty.
 */
public final class Headroom {
    /** Enough for both headers of a packet: one zero byte if it is not compressed, and up to five for the length of the frame. */
    public static final int BYTES = 1 + VarInts.MAX_BYTES;

    private Headroom() {
    }

    /**
     * Leaves the spare bytes free.
     *
     * @param fresh a new, empty buffer with a capacity of at least {@link #BYTES}, straight from an allocator
     * @return the same buffer
     */
    public static ByteBuf reserve(ByteBuf fresh) {
        // Marked as well, so that resetReaderIndex() goes back to the start of the packet.
        return fresh.setIndex(BYTES, BYTES).markReaderIndex().markWriterIndex();
    }

    /**
     * Puts a VarInt in front of a packet, if there is room and nobody else can see it.
     *
     * @param packet the packet
     * @param value  the number
     * @return false if it was not possible; the buffer is unchanged then
     */
    public static boolean prependVarInt(ByteBuf packet, int value) {
        int start = packet.readerIndex() - VarInts.size(value);
        if (start < 0 || !ownsItsMemory(packet)) {
            return false;
        }
        int end = packet.writerIndex();
        packet.setIndex(start, start);
        VarInts.write(packet, value);
        packet.writerIndex(end);
        return true;
    }

    /**
     * Whether a buffer is the only way to its memory.
     * <ul>
     * <li>A reference count of 1 does not prove that. A pooled duplicate or slice has a count of its own, but it also has an
     * {@code unwrap()} parent.</li>
     * <li>A composite may be made of anything.</li>
     * <li>A buffer around somebody's array or {@code ByteBuffer} has neither parent nor parts. It cannot grow, though, while the
     * buffers that a packet encoder gets from an allocator can grow as far as an {@code int} goes.</li>
     * </ul>
     */
    private static boolean ownsItsMemory(ByteBuf buf) {
        return buf.refCnt() == 1 && buf.unwrap() == null && buf.maxCapacity() == Integer.MAX_VALUE && !buf.isReadOnly()
                && !(buf instanceof CompositeByteBuf);
    }
}
