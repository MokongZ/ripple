package com.ripple;

import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;

/** Per-broker admission limits. Zero disables a limit. Map keys are case-sensitive. */
public final class FlowPolicy {
    public static final FlowPolicy UNLIMITED =
            new FlowPolicy(
                    0,
                    0,
                    0,
                    0,
                    0,
                    0,
                    0,
                    Collections.emptyMap(),
                    Collections.emptyMap(),
                    Collections.emptyMap());

    private final int producerQps;
    private final int consumerQps;
    private final int maxAsync;
    private final int maxStorageInFlight;
    private final long maxBacklog;
    private final int failureThreshold;
    private final long cooldownMillis;
    private final Map<String, Integer> topicProducerQps;
    private final Map<String, Integer> topicConsumerQps;
    private final Map<String, Integer> groupConsumerQps;

    public FlowPolicy(
            int producerQps,
            int consumerQps,
            int maxAsync,
            int maxStorageInFlight,
            long maxBacklog,
            int failureThreshold,
            long cooldownMillis,
            Map<String, Integer> topicProducerQps,
            Map<String, Integer> topicConsumerQps,
            Map<String, Integer> groupConsumerQps) {
        if (producerQps < 0 || consumerQps < 0 || maxAsync < 0 || maxStorageInFlight < 0
                || maxBacklog < 0 || failureThreshold < 0 || cooldownMillis < 0
                || cooldownMillis > Long.MAX_VALUE / 1000000) {
            throw new RippleArgumentException(
                    RippleFailure.Code.CONFIGURATION, "Invalid ripple.flow limit");
        }
        this.producerQps = producerQps;
        this.consumerQps = consumerQps;
        this.maxAsync = maxAsync;
        this.maxStorageInFlight = maxStorageInFlight;
        this.maxBacklog = maxBacklog;
        this.failureThreshold = failureThreshold;
        this.cooldownMillis = cooldownMillis == 0 ? 5000 : cooldownMillis;
        this.topicProducerQps = limits(topicProducerQps);
        this.topicConsumerQps = limits(topicConsumerQps);
        this.groupConsumerQps = limits(groupConsumerQps);
    }

    private static Map<String, Integer> limits(Map<String, Integer> configured) {
        if (configured == null || configured.isEmpty()) {
            return Collections.emptyMap();
        }
        configured.forEach((key, value) -> {
            if (key == null || RippleStrings.isBlank(key) || value == null || value < 1) {
                throw new RippleArgumentException(
                        RippleFailure.Code.CONFIGURATION,
                        "Named ripple.flow limits require a name and a positive rate");
            }
        });
        return Collections.unmodifiableMap(new HashMap<>(configured));
    }

    public int producerQps() {
        return producerQps;
    }

    public int consumerQps() {
        return consumerQps;
    }

    public int maxAsync() {
        return maxAsync;
    }

    public int maxStorageInFlight() {
        return maxStorageInFlight;
    }

    public long maxBacklog() {
        return maxBacklog;
    }

    public int failureThreshold() {
        return failureThreshold;
    }

    public long cooldownMillis() {
        return cooldownMillis;
    }

    public Map<String, Integer> topicProducerQps() {
        return topicProducerQps;
    }

    public Map<String, Integer> topicConsumerQps() {
        return topicConsumerQps;
    }

    public Map<String, Integer> groupConsumerQps() {
        return groupConsumerQps;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof FlowPolicy)) {
            return false;
        }
        FlowPolicy that = (FlowPolicy) o;
        return producerQps == that.producerQps
                && consumerQps == that.consumerQps
                && maxAsync == that.maxAsync
                && maxStorageInFlight == that.maxStorageInFlight
                && maxBacklog == that.maxBacklog
                && failureThreshold == that.failureThreshold
                && cooldownMillis == that.cooldownMillis
                && Objects.equals(topicProducerQps, that.topicProducerQps)
                && Objects.equals(topicConsumerQps, that.topicConsumerQps)
                && Objects.equals(groupConsumerQps, that.groupConsumerQps);
    }

    @Override
    public int hashCode() {
        return Objects.hash(producerQps, consumerQps, maxAsync, maxStorageInFlight, maxBacklog,
                failureThreshold, cooldownMillis, topicProducerQps, topicConsumerQps, groupConsumerQps);
    }

    @Override
    public String toString() {
        return "FlowPolicy[producerQps=" + producerQps + ", consumerQps=" + consumerQps
                + ", maxAsync=" + maxAsync + ", maxStorageInFlight=" + maxStorageInFlight
                + ", maxBacklog=" + maxBacklog + ", failureThreshold=" + failureThreshold
                + ", cooldownMillis=" + cooldownMillis + "]";
    }
}
