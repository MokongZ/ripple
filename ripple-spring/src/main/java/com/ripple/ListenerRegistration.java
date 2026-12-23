package com.ripple;

import com.ripple.api.GroupType;

import java.time.Duration;

final class ListenerRegistration {
    private final RippleListener annotation;
    private final DeliveryHandler handler;
    private final RetryPolicy policy;
    private final int retries;

    ListenerRegistration(
            RippleListener annotation,
            DeliveryHandler handler,
            RetryPolicy policy,
            int retries) {
        this.annotation = annotation;
        this.handler = handler;
        this.policy = policy;
        this.retries = retries;
    }

    RippleListener annotation() {
        return annotation;
    }

    DeliveryHandler handler() {
        return handler;
    }

    RetryPolicy policy() {
        return policy;
    }

    int retries() {
        return retries;
    }

    static ListenerRegistration of(RippleListener annotation, DeliveryHandler handler) {
        long[] steps = annotation.retryIntervalsMillis();
        if (steps.length > 0) {
            return new ListenerRegistration(
                    annotation, handler, RetryPolicy.ladder(steps), steps.length);
        }
        RetryPolicy policy = new RetryPolicy(
                Duration.ofMillis(annotation.retryMillis()),
                annotation.retryMultiplier(),
                Duration.ofMillis(annotation.maxRetryMillis()),
                annotation.retryMode());
        return new ListenerRegistration(annotation, handler, policy, annotation.maxRetries());
    }

    void subscribe(DefaultBroker broker) {
        GroupType mode = annotation.broadcast() ? GroupType.BROADCASTING : GroupType.CLUSTER;
        broker.subscribe(
                annotation.topic(),
                annotation.group(),
                mode,
                annotation.concurrency(),
                Duration.ofMillis(annotation.leaseMillis()),
                policy,
                retries,
                handler);
    }
}
