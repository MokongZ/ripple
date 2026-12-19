package com.ripple;

import java.util.Map;

/** Per-broker admission limits. Zero disables a limit. Map keys are case-sensitive. */
public record FlowPolicy(int producerQps, int consumerQps, int maxAsync, int maxStorageInFlight,
                         long maxBacklog, int failureThreshold, long cooldownMillis,
                         Map<String, Integer> topicProducerQps, Map<String, Integer> topicConsumerQps,
                         Map<String, Integer> groupConsumerQps) {
    public static final FlowPolicy UNLIMITED =
            new FlowPolicy(0, 0, 0, 0, 0, 0, 0, Map.of(), Map.of(), Map.of());

    public FlowPolicy {
        if (producerQps < 0 || consumerQps < 0 || maxAsync < 0 || maxStorageInFlight < 0
                || maxBacklog < 0 || failureThreshold < 0 || cooldownMillis < 0
                || cooldownMillis > Long.MAX_VALUE / 1000000) {
            throw new RippleArgumentException(RippleFailure.Code.CONFIGURATION, "Invalid ripple.flow limit");
        }
        if (cooldownMillis == 0) {
            cooldownMillis = 5000;
        }
        topicProducerQps = limits(topicProducerQps);
        topicConsumerQps = limits(topicConsumerQps);
        groupConsumerQps = limits(groupConsumerQps);
    }

    private static Map<String, Integer> limits(Map<String, Integer> configured) {
        if (configured == null) {
            return Map.of();
        }
        configured.forEach((key, value) -> {
            if (key.isBlank() || value == null || value < 1) {
                throw new RippleArgumentException(RippleFailure.Code.CONFIGURATION,
                        "Named ripple.flow limits require a name and a positive rate");
            }
        });
        return Map.copyOf(configured);
    }
}
