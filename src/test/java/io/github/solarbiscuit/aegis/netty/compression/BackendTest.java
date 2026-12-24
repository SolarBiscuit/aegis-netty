package io.github.solarbiscuit.aegis.netty.compression;

import static org.junit.jupiter.api.Assertions.assertEquals;

import org.junit.jupiter.api.Test;

import io.github.solarbiscuit.aegis.deflate.Deflate;
import io.netty.buffer.UnpooledByteBufAllocator;

class BackendTest {
    /** The tests run with native code, with java.util.zip and without memory addresses. A run that silently used something else would prove nothing. */
    @Test
    void whatIsMeantToBeTestedIsWhatRuns() {
        assertEquals(System.getProperty("expected.native", "" + Deflate.backend().isNative()), "" + Deflate.backend().isNative(), () -> "" + Deflate.loadReport());
        var buffer = UnpooledByteBufAllocator.DEFAULT.directBuffer();
        String addresses = "" + buffer.hasMemoryAddress();
        buffer.release();
        assertEquals(System.getProperty("expected.addresses", addresses), addresses);
    }
}
