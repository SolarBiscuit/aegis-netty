/**
 * Minecraft's frames: every packet has its length in front, as a VarInt.
 * <p>
 * Packets that come in are parts of Netty's receive buffer, not copies. Headers of packets that go out are written into spare
 * bytes in front of the packet, see {@link io.github.solarbiscuit.aegis.netty.codec.Headroom}.
 */
package io.github.solarbiscuit.aegis.netty.codec;
