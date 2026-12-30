package io.github.solarbiscuit.aegis.netty.codec;

import java.util.Objects;

import io.github.solarbiscuit.aegis.netty.guard.Offence;
import io.github.solarbiscuit.aegis.netty.guard.OffenceListener;
import io.netty.buffer.ByteBuf;
import io.netty.channel.Channel;
import io.netty.util.ByteProcessor;

/**
 * Cuts what a connection receives into frames. {@link FrameDecoder} is this as a finished handler; this class is for handlers that
 * have to extend something else. One per connection, only on its Netty thread.
 * <ul>
 * <li>A frame is a part of the buffer it arrived in, not a copy. That is safe with Netty's {@code ByteToMessageDecoder}, which
 * leaves the buffer alone while somebody holds a part of it.</li>
 * <li>A frame above the limit is refused as soon as its length is there, before any of it is collected.</li>
 * <li>Lengths may have more bytes than necessary, because the proxy Velocity sends them like that.</li>
 * <li>Empty frames are skipped.</li>
 * <li>After refused data everything else is thrown away: nothing behind a wrong length can be trusted, and one bad client
 * should not cause an offence per packet until its connection is closed.</li>
 * </ul>
 */
public final class FrameReader {
    private final SizeLimits limits;
    private final OffenceListener listener;
    private boolean refused;

    /**
     * Creates a reader for one connection.
     *
     * @param limits   how large a frame may be
     * @param listener is told about wrong data; {@link OffenceListener#NONE} for a client
     */
    public FrameReader(SizeLimits limits, OffenceListener listener) {
        this.limits = Objects.requireNonNull(limits, "limits");
        this.listener = Objects.requireNonNull(listener, "listener");
    }

    /**
     * Takes the next frame out of a buffer.
     *
     * @param channel the connection
     * @param in      everything received and not read yet. Its reader index moves behind the frame
     * @return the frame without its length, to be released by the caller; null if it is not complete yet
     * @throws RejectedDataException if the length is wrong or above the limit
     */
    public ByteBuf read(Channel channel, ByteBuf in) {
        if (this.refused || !channel.isActive()) {
            in.skipBytes(in.readableBytes());
            return null;
        }
        while (skipZeros(in)) {
            int end = in.writerIndex();
            int at = in.readerIndex();
            long length = 0;
            byte b;
            int shift = 0;
            do {
                if (at == end) {
                    return null; // the rest of the length is still on its way
                }
                b = in.getByte(at++);
                length |= (long) (b & 0x7F) << shift;
                shift += 7;
            } while (b < 0 && shift < 7 * VarInts.MAX_BYTES);

            if (b < 0 || length > Integer.MAX_VALUE) {
                throw refuse(channel, in, Offence.BAD_FRAME, b < 0 ? "a length of more than " + VarInts.MAX_BYTES + " bytes" : "length " + length);
            }
            int max = this.limits.maxFrame(channel);
            if (length > max) {
                throw refuse(channel, in, Offence.OVERSIZED_FRAME, length + " bytes, limit " + max + this.limits.note(channel));
            }
            if (length > end - at) {
                return null;
            }
            in.readerIndex(at + (int) length);
            if (length > 0) {
                return in.retainedSlice(at, (int) length);
            }
            // An empty frame whose length was written with more bytes than necessary.
        }
        return null;
    }

    /** Skips empty frames, of which there can be thousands in a row, and says whether anything is left. */
    private static boolean skipZeros(ByteBuf in) {
        if (in.isReadable() && in.getByte(in.readerIndex()) == 0) {
            int next = in.forEachByte(ByteProcessor.FIND_NON_NUL);
            in.readerIndex(next < 0 ? in.writerIndex() : next);
        }
        return in.isReadable();
    }

    private RejectedDataException refuse(Channel channel, ByteBuf in, Offence offence, String detail) {
        this.refused = true;
        in.skipBytes(in.readableBytes());
        this.listener.offence(channel, offence, detail);
        return new RejectedDataException(offence, "Bad frame: " + detail);
    }
}
