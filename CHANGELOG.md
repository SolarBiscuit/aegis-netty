# Changelog

Newest first.

## Unreleased

- Framing: `FrameDecoder` and `FrameEncoder` for packets with a VarInt length in front, without copying them. `FrameReader` and `FrameWriter` do the same for handlers that have to extend
  another class.
- `Headroom`: spare bytes in front of a packet, so that headers need no buffer of their own.
- One jar for Netty 4.1 (from 4.1.82) and 4.2, for Java 17 and newer.
- Repository created.
