package com.ripple;

import java.time.Duration;
import java.util.Objects;

/** 运行时维护与轮询的时间参数。 */
public final class BrokerTiming {
    public static final BrokerTiming DEFAULT =
            new BrokerTiming(
                    Duration.ofMillis(200),
                    Duration.ofSeconds(10),
                    Duration.ofSeconds(60),
                    Duration.ofSeconds(5));

    private final Duration idlePoll;
    private final Duration heartbeat;
    private final Duration purgeInterval;
    private final Duration shutdownTimeout;

    public BrokerTiming(
            Duration idlePoll,
            Duration heartbeat,
            Duration purgeInterval,
            Duration shutdownTimeout) {
        requirePositive("idlePoll", idlePoll);
        requirePositive("heartbeat", heartbeat);
        requirePositive("purgeInterval", purgeInterval);
        requirePositive("shutdownTimeout", shutdownTimeout);
        this.idlePoll = idlePoll;
        this.heartbeat = heartbeat;
        this.purgeInterval = purgeInterval;
        this.shutdownTimeout = shutdownTimeout;
    }

    public Duration idlePoll() {
        return idlePoll;
    }

    public Duration heartbeat() {
        return heartbeat;
    }

    public Duration purgeInterval() {
        return purgeInterval;
    }

    public Duration shutdownTimeout() {
        return shutdownTimeout;
    }

    private static void requirePositive(String name, Duration value) {
        if (value == null || value.isZero() || value.isNegative()) {
            throw new RippleArgumentException(
                    RippleFailure.Code.CONFIGURATION, "Invalid " + name + ": " + value);
        }
        try {
            if ("shutdownTimeout".equals(name)) {
                value.toNanos();
            } else if (value.toMillis() < 1) {
                throw new RippleArgumentException(
                        RippleFailure.Code.CONFIGURATION,
                        name + " must be at least one millisecond");
            }
        } catch (ArithmeticException overflow) {
            throw new RippleArgumentException(
                    RippleFailure.Code.CONFIGURATION,
                    "Duration overflow: " + name,
                    overflow);
        }
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof BrokerTiming)) {
            return false;
        }
        BrokerTiming that = (BrokerTiming) o;
        return Objects.equals(idlePoll, that.idlePoll)
                && Objects.equals(heartbeat, that.heartbeat)
                && Objects.equals(purgeInterval, that.purgeInterval)
                && Objects.equals(shutdownTimeout, that.shutdownTimeout);
    }

    @Override
    public int hashCode() {
        return Objects.hash(idlePoll, heartbeat, purgeInterval, shutdownTimeout);
    }

    @Override
    public String toString() {
        return "BrokerTiming[idlePoll=" + idlePoll + ", heartbeat=" + heartbeat
                + ", purgeInterval=" + purgeInterval + ", shutdownTimeout=" + shutdownTimeout + "]";
    }
}
