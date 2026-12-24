package io.github.solarbiscuit.aegis.netty.codec;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.Set;
import java.util.TreeSet;

import org.junit.jupiter.api.Test;

import io.netty.util.Version;

class NettyVersionTest {
    /** The tests run with several Netty versions. This one fails if the class path has another version than the run says, or a mix. */
    @Test
    void theNettyThatIsMeantIsTheOneThatRuns() {
        Set<String> found = new TreeSet<>();
        Version.identify().forEach((artifact, version) -> {
            if (!artifact.startsWith("netty-tcnative")) {
                found.add(version.artifactVersion());
            }
        });
        assertEquals(Set.of(System.getProperty("expected.netty", "4.1.82.Final")), found);
    }
}
