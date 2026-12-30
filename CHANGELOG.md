# Changelog

Newest first.

## Unreleased

- Framing: `FrameDecoder` and `FrameEncoder` for packets with a VarInt length in front, without copying them. `FrameReader` and `FrameWriter` do the same for handlers that have to extend
  another class.
- `SizeLimits`: the limits for frames and packets, asked for each one. `note` adds a text to the message of a refusal, such as the name of the setting.
- `Headroom`: spare bytes in front of a packet, so that headers need no buffer of their own.
- Compression: `CompressionEncoder` and `CompressionDecoder` for zlib packets with their size in front, through aegis-deflate. All connections of a Netty thread share one compressor. Every size
  is checked before memory is allocated for it. Packets that wait for a slow client keep only the memory they need. Native code can be switched off for a handler.
- Flush batching: `FlushHandler` sends a burst of packets with one flush, also when the packets are still queued at its end. `FlushBatch` does it for many connections. A connection that is
  sent nothing is not woken.
- `ConnectionGuard`: limits new connections per address, bans addresses that send wrong data, limits the time to log in and closes connections whose client no longer reads. The settings can
  change while the server runs.
- `EarlyRefusal`: refuses connections before they get a pipeline and a thread. On a channel that listens already, call `ConnectionGuard.connected` for each connection as well: it counts each one once. The server's threads can refuse about 1.8 times as many that way.
- `SecurityLog`: who was refused and why, for people on the console and for fail2ban in a file. A flood makes one line per address and minute.
- One jar for Netty 4.1 (from 4.1.82) and 4.2, for Java 17 and newer.
- Repository created.
