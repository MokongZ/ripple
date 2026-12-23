package com.ripple;

import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.core.env.Environment;

import java.time.Duration;

/** One validated snapshot per application context. Provider options remain lazy. */
final class RippleSettings {
    private final String storageType;
    private final String instance;
    private final int maxBytes;
    private final boolean notifications;
    private final long retention;
    private final RippleAdmin.Rule rule;
    private final BrokerTiming timing;
    private final int maxInFlight;
    private final boolean autoCreate;
    private final int retries;
    private final long pollMillis;
    private final long retryMillis;
    private final int maxChecks;
    private final long metricsInterval;
    private final SendPolicy sendPolicy;
    private final FlowPolicy flow;
    private final int reserveConnections;

    RippleSettings(
            String storageType,
            String instance,
            int maxBytes,
            boolean notifications,
            long retention,
            RippleAdmin.Rule rule,
            BrokerTiming timing,
            int maxInFlight,
            boolean autoCreate,
            int retries,
            long pollMillis,
            long retryMillis,
            int maxChecks,
            long metricsInterval,
            SendPolicy sendPolicy,
            FlowPolicy flow,
            int reserveConnections) {
        this.storageType = storageType;
        this.instance = instance;
        this.maxBytes = maxBytes;
        this.notifications = notifications;
        this.retention = retention;
        this.rule = rule;
        this.timing = timing;
        this.maxInFlight = maxInFlight;
        this.autoCreate = autoCreate;
        this.retries = retries;
        this.pollMillis = pollMillis;
        this.retryMillis = retryMillis;
        this.maxChecks = maxChecks;
        this.metricsInterval = metricsInterval;
        this.sendPolicy = sendPolicy;
        this.flow = flow;
        this.reserveConnections = reserveConnections;
    }

    String storageType() {
        return storageType;
    }

    String instance() {
        return instance;
    }

    int maxBytes() {
        return maxBytes;
    }

    boolean notifications() {
        return notifications;
    }

    long retention() {
        return retention;
    }

    RippleAdmin.Rule rule() {
        return rule;
    }

    BrokerTiming timing() {
        return timing;
    }

    int maxInFlight() {
        return maxInFlight;
    }

    boolean autoCreate() {
        return autoCreate;
    }

    int retries() {
        return retries;
    }

    long pollMillis() {
        return pollMillis;
    }

    long retryMillis() {
        return retryMillis;
    }

    int maxChecks() {
        return maxChecks;
    }

    long metricsInterval() {
        return metricsInterval;
    }

    SendPolicy sendPolicy() {
        return sendPolicy;
    }

    FlowPolicy flow() {
        return flow;
    }

    int reserveConnections() {
        return reserveConnections;
    }

    static RippleSettings read(Environment env) {
        Reader reader = new Reader(env);
        BrokerTiming timing = new BrokerTiming(
                Duration.ofMillis(reader.positive("idle-poll-millis", 200)),
                reader.seconds("heartbeat-seconds", 10),
                reader.seconds("purge-interval-seconds", 60),
                reader.seconds("shutdown-timeout-seconds", 5));
        return new RippleSettings(
                reader.value("storage.type", String.class, "").trim(),
                reader.value("instance-id", String.class, ""),
                reader.integer("max-message-bytes", 4194304, 1),
                reader.value("notifications", Boolean.class, false),
                reader.range("retention-seconds", 0, 0, Long.MAX_VALUE / 1000),
                reader.value("rule", RippleAdmin.Rule.class, RippleAdmin.Rule.FULL),
                timing,
                reader.integer("max-in-flight", 0, 0),
                reader.value("client.auto-create", Boolean.class, true),
                reader.integer("client.max-retries", 3, 0),
                reader.positive("transaction.poll-millis", 1000),
                reader.range("transaction.retry-millis", 30000, 1, Long.MAX_VALUE / 2),
                reader.integer("transaction.max-checks", 0, 0),
                reader.positive("metrics.interval-millis", 15000),
                new SendPolicy(
                        reader.integer("producer.max-retries", 0, 0),
                        reader.millis("producer.retry-backoff-millis", 100),
                        reader.millis("producer.send-timeout-millis", 0)),
                reader.flow(),
                reader.integer("flow.reserve-connections", 0, 0));
    }

    private static final class Reader {
        private final Environment env;

        Reader(Environment env) {
            this.env = env;
        }

        FlowPolicy flow() {
            try {
                return Binder.get(env)
                        .bind("ripple.flow", FlowPolicy.class)
                        .orElse(FlowPolicy.UNLIMITED);
            } catch (RuntimeException failure) {
                throw new RippleArgumentException(
                        RippleFailure.Code.CONFIGURATION, "Invalid ripple.flow", failure);
            }
        }

        <T> T value(String key, Class<T> type, T fallback) {
            try {
                return env.getProperty("ripple." + key, type, fallback);
            } catch (RuntimeException failure) {
                throw new RippleArgumentException(
                        RippleFailure.Code.CONFIGURATION, "Invalid ripple." + key, failure);
            }
        }

        long range(String key, long fallback, long minimum, long maximum) {
            long result = value(key, Long.class, fallback);
            if (result < minimum || result > maximum) {
                throw new RippleArgumentException(
                        RippleFailure.Code.CONFIGURATION,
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
