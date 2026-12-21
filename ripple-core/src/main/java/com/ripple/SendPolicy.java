package com.ripple;

import java.time.Duration;

public record SendPolicy(int maxRetries, Duration backoff, Duration timeout) {
    public static final SendPolicy DEFAULT = new SendPolicy(0, Duration.ofMillis(100), Duration.ZERO);

    public SendPolicy {
        if (maxRetries < 0 || backoff.isNegative() || timeout.isNegative()) {
            throw new RippleArgumentException(RippleFailure.Code.CONFIGURATION, "Invalid send policy");
        }
        backoff.toNanos();
        timeout.toNanos();
    }
}
