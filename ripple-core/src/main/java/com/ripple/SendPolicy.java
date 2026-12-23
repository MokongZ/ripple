package com.ripple;

import java.time.Duration;
import java.util.Objects;

public final class SendPolicy {
    public static final SendPolicy DEFAULT = new SendPolicy(0, Duration.ofMillis(100), Duration.ZERO);

    private final int maxRetries;
    private final Duration backoff;
    private final Duration timeout;

    public SendPolicy(int maxRetries, Duration backoff, Duration timeout) {
        if (maxRetries < 0 || backoff.isNegative() || timeout.isNegative()) {
            throw new RippleArgumentException(RippleFailure.Code.CONFIGURATION, "Invalid send policy");
        }
        backoff.toNanos();
        timeout.toNanos();
        this.maxRetries = maxRetries;
        this.backoff = backoff;
        this.timeout = timeout;
    }

    public int maxRetries() {
        return maxRetries;
    }

    public Duration backoff() {
        return backoff;
    }

    public Duration timeout() {
        return timeout;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof SendPolicy)) {
            return false;
        }
        SendPolicy that = (SendPolicy) o;
        return maxRetries == that.maxRetries
                && Objects.equals(backoff, that.backoff)
                && Objects.equals(timeout, that.timeout);
    }

    @Override
    public int hashCode() {
        return Objects.hash(maxRetries, backoff, timeout);
    }

    @Override
    public String toString() {
        return "SendPolicy[maxRetries=" + maxRetries + ", backoff=" + backoff
                + ", timeout=" + timeout + "]";
    }
}
