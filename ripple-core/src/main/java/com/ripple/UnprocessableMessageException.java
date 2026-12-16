package com.ripple;

public final class UnprocessableMessageException extends RuntimeException {
    public UnprocessableMessageException(String reason) {
        super(reason);
    }
}
