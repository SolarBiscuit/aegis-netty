package io.github.solarbiscuit.aegis.netty.codec;

import java.util.Objects;

import io.github.solarbiscuit.aegis.netty.guard.Offence;
import io.netty.handler.codec.DecoderException;

/** The other side sent wrong data. Has no stack trace: the message says it all, and a flood of bad data must stay cheap. */
public final class RejectedDataException extends DecoderException {
    private static final long serialVersionUID = 1;

    /** What was wrong. */
    private final Offence offence;

    /**
     * Creates the exception.
     *
     * @param offence what was wrong
     * @param message the same for people
     */
    public RejectedDataException(Offence offence, String message) {
        super(message);
        this.offence = Objects.requireNonNull(offence, "offence");
    }

    /**
     * What was wrong.
     *
     * @return the offence
     */
    public Offence offence() {
        return this.offence;
    }

    @Override
    public synchronized Throwable fillInStackTrace() {
        return this;
    }
}
