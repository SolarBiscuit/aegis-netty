/**
 * zlib compression of packets, with the size of the uncompressed packet in front, as Minecraft's protocol has it.
 * <p>
 * The compressors belong to the Netty threads and are shared by all connections of a thread, so there is nothing to close and
 * nothing to configure besides the level and whether native code may be used. The work is done by aegis-deflate, which picks libdeflate or {@code java.util.zip} when
 * the first packet is compressed. A program that does not want this packet to wait calls
 * {@code io.github.solarbiscuit.aegis.deflate.Deflate.backend()} when it starts.
 */
package io.github.solarbiscuit.aegis.netty.compression;
