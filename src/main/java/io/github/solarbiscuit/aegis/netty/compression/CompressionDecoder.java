package io.github.solarbiscuit.aegis.netty.compression;

import java.util.Objects;
import java.util.zip.DataFormatException;

import io.github.solarbiscuit.aegis.deflate.Deflate;
import io.github.solarbiscuit.aegis.deflate.DeflateContext;
import io.github.solarbiscuit.aegis.netty.codec.RejectedDataException;
import io.github.solarbiscuit.aegis.netty.codec.SizeLimits;
import io.github.solarbiscuit.aegis.netty.codec.VarInts;
import io.github.solarbiscuit.aegis.netty.guard.Offence;
import io.github.solarbiscuit.aegis.netty.guard.OffenceListener;
import io.netty.buffer.ByteBuf;
import io.netty.channel.Channel;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInboundHandlerAdapter;

/**
 * Decompresses incoming packets. Goes behind the {@code FrameDecoder}. One per connection.
 * <ul>
 * <li>The size that a packet claims is checked in every way there is before any memory is allocated for it.</li>
 * <li>A packet that was not compressed is passed on without a copy.</li>
 * <li>After refused data everything else is thrown away, as in the {@code FrameDecoder}.</li>
 * </ul>
 */
public final class CompressionDecoder extends ChannelInboundHandlerAdapter {
    /** Deflate needs at least one bit for 129 bytes. */
    private static final long MAX_RATIO = 1032;
    private static final int PRESET_DICTIONARY_BIT = 0x20;

    private final SizeLimits limits;
    private final OffenceListener listener;
    private final ContextShare share;
    /** One object, so that a packet never sees one new value and one old one. */
    private volatile Settings settings;
    private boolean refused;

    private record Settings(int threshold, boolean checkThreshold, boolean refuseTrailingBytes) {
    }

    /**
     * Creates the handler for one connection.
     *
     * @param limits         how large a packet may be
     * @param listener       is told about wrong data; {@link OffenceListener#NONE} for a client
     * @param threshold      the other side compresses packets with at least this many bytes
     * @param checkThreshold whether to refuse compressed packets below the threshold. Minecraft's server does, its client does not
     */
    public CompressionDecoder(SizeLimits limits, OffenceListener listener, int threshold, boolean checkThreshold) {
        this(limits, listener, threshold, checkThreshold, true);
    }

    /**
     * Creates the handler for one connection, for programs with a setting that turns native code off.
     *
     * @param limits         how large a packet may be
     * @param listener       is told about wrong data; {@link OffenceListener#NONE} for a client
     * @param threshold      the other side compresses packets with at least this many bytes
     * @param checkThreshold whether to refuse compressed packets below the threshold. Minecraft's server does, its client does not
     * @param nativeCode     false to use {@code java.util.zip} even where libdeflate runs
     */
    public CompressionDecoder(SizeLimits limits, OffenceListener listener, int threshold, boolean checkThreshold, boolean nativeCode) {
        this.share = new ContextShare(Deflate.DEFAULT_LEVEL, nativeCode); // the level does not matter for decompressing
        this.limits = Objects.requireNonNull(limits, "limits");
        this.listener = Objects.requireNonNull(listener, "listener");
        this.settings = new Settings(checkThreshold(threshold), checkThreshold, false);
    }

    static int checkThreshold(int threshold) {
        if (threshold < 0) {
            throw new IllegalArgumentException("negative threshold: " + threshold + "; to turn compression off, remove the handler");
        }
        return threshold;
    }

    /**
     * Changes the threshold, on any thread and at any time.
     *
     * @param threshold      the other side compresses packets with at least this many bytes
     * @param checkThreshold whether to refuse compressed packets below the threshold
     */
    public synchronized void setThreshold(int threshold, boolean checkThreshold) {
        this.settings = new Settings(checkThreshold(threshold), checkThreshold, this.settings.refuseTrailingBytes);
    }

    /**
     * Whether to refuse packets with more bytes after the compressed data. Off at first, because Minecraft ignores such bytes. On any
     * thread and at any time.
     *
     * @param refuse true to refuse them
     */
    public synchronized void setRefuseTrailingBytes(boolean refuse) {
        this.settings = new Settings(this.settings.threshold, this.settings.checkThreshold, refuse);
    }

    @Override
    public void channelRead(ChannelHandlerContext ctx, Object msg) throws Exception {
        if (!(msg instanceof ByteBuf frame)) {
            ctx.fireChannelRead(msg);
            return;
        }
        if (this.refused || !ctx.channel().isActive() || !frame.isReadable()) {
            frame.release();
            return;
        }
        ByteBuf packet;
        try {
            int size = readSize(ctx.channel(), frame);
            packet = size == 0 ? null : decompressed(ctx, frame, size);
        } catch (Throwable e) {
            frame.release();
            throw e;
        }
        if (packet == null) {
            packet = frame.slice(); // takes the place of the frame: they have one reference count
        } else {
            frame.release();
        }
        ctx.fireChannelRead(packet);
    }

    private int readSize(Channel channel, ByteBuf frame) {
        long size = 0;
        int shift = 0;
        byte b;
        do {
            if (shift == 7 * VarInts.MAX_BYTES || !frame.isReadable()) {
                throw refuse(channel, Offence.BAD_COMPRESSION, "the size does not end");
            }
            b = frame.readByte();
            size |= (long) (b & 0x7F) << shift;
            shift += 7;
        } while (b < 0);
        if (size > Integer.MAX_VALUE) {
            throw refuse(channel, Offence.BAD_COMPRESSION, "a size of " + size + " bytes");
        }
        return (int) size;
    }

    private ByteBuf decompressed(ChannelHandlerContext ctx, ByteBuf frame, int size) throws Exception {
        Channel channel = ctx.channel();
        Settings now = this.settings;
        if (now.checkThreshold && size < now.threshold) {
            throw refuse(channel, Offence.BAD_COMPRESSION, "a size of " + size + " bytes, below the threshold of " + now.threshold);
        }
        int max = this.limits.maxPacket(channel);
        if (size > max) {
            throw refuse(channel, Offence.COMPRESSION_BOMB, "a size of " + size + " bytes, limit " + max + this.limits.note(channel));
        }
        int length = frame.readableBytes();
        if (length < 2) {
            throw refuse(channel, Offence.BAD_COMPRESSION, "no compressed data");
        }
        if (size > length * MAX_RATIO) {
            throw refuse(channel, Offence.COMPRESSION_BOMB, length + " bytes that claim to become " + size);
        }
        if ((frame.getByte(frame.readerIndex() + 1) & PRESET_DICTIONARY_BIT) != 0) {
            throw refuse(channel, Offence.PRESET_DICTIONARY, "a preset dictionary");
        }

        DeflateContext context = this.share.get(channel);
        ByteBuf packet = ctx.alloc().ioBuffer(size);
        try {
            int used = Zlib.decompress(context, this.share.takesAddresses(), frame, packet, size);
            if (now.refuseTrailingBytes && used < length) {
                throw refuse(channel, Offence.BAD_COMPRESSION, (length - used) + " bytes after the compressed data");
            }
            return packet;
        } catch (Throwable e) {
            packet.release();
            if (e instanceof DataFormatException) {
                throw refuse(channel, Offence.BAD_COMPRESSION, e.getMessage());
            }
            throw e; // for example no memory, which is not the other side's fault
        }
    }

    private RejectedDataException refuse(Channel channel, Offence offence, String detail) {
        this.refused = true;
        this.listener.offence(channel, offence, detail);
        return new RejectedDataException(offence, "Bad compressed packet: " + detail);
    }

    @Override
    public void handlerRemoved(ChannelHandlerContext ctx) {
        this.share.end();
    }
}
