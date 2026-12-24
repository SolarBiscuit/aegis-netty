# aegis-netty

Building blocks for a fast, hardened Minecraft connection on [Netty](https://netty.io): framing, compression, flush batching and connection limits.

> **In development. There is nothing to download yet.** Framing and compression work and are tested; flush batching and protection come next. It builds on [aegis-deflate](https://github.com/SolarBiscuit/aegis-deflate), the compression library.

It will hold the parts of [Aegis](https://github.com/SolarBiscuit/Aegis) that do not depend on Minecraft or a mod loader, for Java 17, 21 and 25.

## Building

Clone [aegis-deflate](https://github.com/SolarBiscuit/aegis-deflate) into the folder next to this one, then run `./gradlew build` with Java 17. Without aegis-deflate's native libraries, which its
`native/build.py` makes, the tests use `java.util.zip`.

## Licence

[MIT](LICENSE).
