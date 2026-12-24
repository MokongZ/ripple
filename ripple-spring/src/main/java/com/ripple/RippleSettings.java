package com.ripple;

import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.core.env.Environment;

import java.time.Duration;

/** One validated snapshot per application context. Provider options remain lazy. */
record RippleSettings(String storageType, boolean verifySchema, String instance, int maxBytes, boolean notifications,
                      long retention, RippleAdmin.Rule rule, BrokerTiming timing, int maxInFlight,
                      boolean autoCreate, int retries, long pollMillis, long retryMillis,
                      int maxChecks, long metricsInterval, SendPolicy sendPolicy, FlowPolicy flow, int reserveConnections) {
    static RippleSettings read(Environment env) {
        Reader reader = new Reader(env);
        BrokerTiming timing = new BrokerTiming(
                Duration.ofMillis(reader.positive("idle-poll-millis", 200)),
                reader.seconds("heartbeat-seconds", 10),
                reader.seconds("purge-interval-seconds", 60),
                reader.seconds("shutdown-timeout-seconds", 5));
        return new RippleSettings(
                reader.value("storage.type", String.class, "").trim(),
                reader.value("storage.verify-schema", Boolean.class, true),
                reader.value("instance-id", String.class, ""),
                reader.integer("max-message-bytes", 4194304, 1),
                reader.value("notifications", Boolean.class, false),
                reader.range("retention-seconds", 0, 0, Long.MAX_VALUE / 1000),
                reader.value("rule", RippleAdmin.Rule.class, RippleAdmin.Rule.FULL),
                timing, reader.integer("max-in-flight", 0, 0),
                reader.value("client.auto-create", Boolean.class, true),
                reader.integer("client.max-retries", 3, 0),
                reader.positive("transaction.poll-millis", 1000),
                reader.range("transaction.retry-millis", 30000, 1, Long.MAX_VALUE / 2),
                reader.integer("transaction.max-checks", 0, 0),
                reader.positive("metrics.interval-millis", 15000),
                new SendPolicy(reader.integer("producer.max-retries", 0, 0),
                        reader.millis("producer.retry-backoff-millis", 100),
                        reader.millis("producer.send-timeout-millis", 0)),
                reader.flow(), reader.integer("flow.reserve-connections", 0, 0));
    }

    private record Reader(Environment env) {
        FlowPolicy flow() {
            try {
                return Binder.get(env).bind("ripple.flow", FlowPolicy.class).orElse(FlowPolicy.UNLIMITED);
            } catch (RuntimeException failure) {
                throw new RippleArgumentException(RippleFailure.Code.CONFIGURATION, "Invalid ripple.flow", failure);
            }
        }

        <T> T value(String key, Class<T> type, T fallback) {
            try {
                return env.getProperty("ripple." + key, type, fallback);
            } catch (RuntimeException failure) {
                throw new RippleArgumentException(RippleFailure.Code.CONFIGURATION,
                        "Invalid ripple." + key, failure);
            }
        }

        long range(String key, long fallback, long minimum, long maximum) {
            long result = value(key, Long.class, fallback);
            if (result < minimum || result > maximum) {
                throw new RippleArgumentException(RippleFailure.Code.CONFIGURATION,
                        "Invalid ripple." + key + ", expected " + minimum + ".." + maximum);
            }
            return result;
        }

        int integer(String key, int fallback, int minimum) {
            return (int) range(key, fallback, minimum, Integer.MAX_VALUE);
        }

        long positive(String key, long fallback) {
            return range(key, fallback, 1, Long.MAX_VALUE);
        }

        Duration millis(String key, long fallback) {
            return Duration.ofMillis(range(key, fallback, 0, Long.MAX_VALUE / 1000000));
        }

        Duration seconds(String key, long fallback) {
            long scale = key.equals("shutdown-timeout-seconds") ? 1000000000L : 1000L;
            return Duration.ofSeconds(range(key, fallback, 1, Long.MAX_VALUE / scale));
        }
    }
}
