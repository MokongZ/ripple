package com.ripple;

import java.time.Duration;

/** 运行时维护与轮询的时间参数。 */
public record BrokerTiming(
        Duration idlePoll, Duration heartbeat, Duration purgeInterval, Duration shutdownTimeout) {
    public static final BrokerTiming DEFAULT =
            new BrokerTiming(
                    Duration.ofMillis(200),
                    Duration.ofSeconds(10),
                    Duration.ofSeconds(60),
                    Duration.ofSeconds(5));

    public BrokerTiming {
        requirePositive("idlePoll", idlePoll);
        requirePositive("heartbeat", heartbeat);
        requirePositive("purgeInterval", purgeInterval);
        requirePositive("shutdownTimeout", shutdownTimeout);
    }

    private static void requirePositive(String name, Duration value) {
        if (value == null || value.isZero() || value.isNegative()) {
            throw new IllegalArgumentException("Invalid " + name + ": " + value);
        }
    }
}
