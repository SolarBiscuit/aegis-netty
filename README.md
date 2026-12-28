# aegis-netty

Building blocks for a fast, hardened Minecraft connection on [Netty](https://netty.io): framing, compression, flush batching and connection limits.

> **In development. There is nothing to download yet.** All four parts work, and names may still change. It builds on [aegis-deflate](https://github.com/SolarBiscuit/aegis-deflate), the compression library.

It will hold the parts of [Aegis](https://github.com/SolarBiscuit/Aegis) that do not depend on Minecraft or a mod loader, for Java 17, 21 and 25.

**Is your server behind a proxy** such as Velocity or BungeeCord, or behind a load balancer? Then all players come from its address, and `ConnectionGuard` refuses them when too many join at once.
Add the proxy to `trusted(...)`, or turn the limits per address off with `noThrottle()`.

## What it does

| Part | What it does |
|---|---|
| Framing | Finds packets in the byte stream and writes their lengths, without copying them. Refuses wrong sizes before it reserves memory |
| Compression | zlib through aegis-deflate. All connections of a Netty thread share one compressor |
| Flush batching | Sends a burst of packets with one system call instead of one each |
| Protection | Limits connections per address, bans senders of wrong data, limits the time to log in, closes connections that no longer read, and writes a log that fail2ban understands |

Each part works without the others.

## Example

A server with all four parts. `YourPackets` is the handler that reads and writes your packets.

```java
/** A server with all four parts. */
static ServerBootstrap server(EventLoopGroup group, SecurityLog log) {
    ConnectionGuard guard = new ConnectionGuard(GuardSettings.builder()
            .trusted(List.of(AddressBlock.parse("10.0.0.5"))) // your proxy, if there is one
            .build(), log);
    SizeLimits limits = SizeLimits.fixed(2_097_151, 8_388_608); // bytes of a frame, bytes of a packet

    return new ServerBootstrap().group(group).channel(NioServerSocketChannel.class).handler(new EarlyRefusal(guard)).childHandler(new ChannelInitializer<Channel>() {
        @Override
        protected void initChannel(Channel channel) {
            YourPackets packets = new YourPackets(guard);
            guard.limitLogin(channel, Duration.ofSeconds(30), () -> !packets.loggedIn);
            channel.pipeline().addLast(
                    new FlushHandler(),
                    new FrameDecoder(limits, guard), new FrameEncoder(limits),
                    new CompressionDecoder(limits, guard, 256, true), new CompressionEncoder(6, 256),
                    packets);
        }
    });
}
```

- `EarlyRefusal` turns connections away before they get a pipeline, which costs the server about half as much in a flood. If you cannot reach the channel that listens, call
  `guard.connected(channel)` first in `initChannel` instead, and stop there if it returns false. Do not use both.
- Call `guard.loggedIn(channel)` once a player has logged in, and `guard.checkUnsent(channel)` for each connection now and then, for example once per tick.
- For a burst: `hold()` on the connection's `FlushHandler`, `beforeSend()` before each packet, `release()` at the end. Call `tick()` once per tick.
- `new SecurityLog(logger::warn, file)` makes the log. Close it when the server stops.

## Tested on

Every push runs all tests on Linux and Windows (x86-64) and macOS (ARM), each with Java 17, 21 and 25, Netty 4.1.82, 4.1.142 and 4.2.22, and three ways to compress. One of the tests opens 400 real
connections, most of which stall, send garbage, stop reading or vanish, and checks afterwards that every byte was released.

## Building

Clone [aegis-deflate](https://github.com/SolarBiscuit/aegis-deflate) into the folder next to this one, then run `./gradlew build` with Java 17. Without aegis-deflate's native libraries, which its
`native/build.py` makes, the tests use `java.util.zip`.

## Licence

[MIT](LICENSE).
