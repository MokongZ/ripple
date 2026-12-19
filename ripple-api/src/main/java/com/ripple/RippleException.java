package com.ripple;

import java.util.Objects;

public final class RippleException extends IllegalStateException implements RippleFailure {
    private final Code code;

    public RippleException(Code code, String message) {
        super(message);
        this.code = Objects.requireNonNull(code);
    }

    public RippleException(Code code, String message, Throwable cause) {
        super(message, cause);
        this.code = Objects.requireNonNull(code);
    }

    @Override
    public Code code() {
        return code;
    }
}
