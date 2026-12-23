package com.ripple;

import java.util.HashMap;
import java.util.Map;

/** Fixed one-second windows. Reserve all dimensions atomically before calling storage. */
final class RateLimits {
    private final FlowPolicy policy;
    private long start = System.nanoTime();
    private int produced;
    private int consumed;
    private final Map<String, Integer> writes = new HashMap<>();
    private final Map<String, Integer> reads = new HashMap<>();
    private final Map<String, Integer> groups = new HashMap<>();

    RateLimits(FlowPolicy policy) {
        this.policy = policy;
    }

    private void rotate() {
        long now = System.nanoTime();
        if (now - start >= 1000000000L) {
            start = now;
            produced = 0;
            consumed = 0;
            writes.clear();
            reads.clear();
            groups.clear();
        }
    }

    synchronized boolean produce(int count, Map<String, Integer> topics) {
        rotate();
        if (policy.producerQps() > 0 && count > policy.producerQps() - produced) {
            return false;
        }
        for (Map.Entry<String, Integer> entry : topics.entrySet()) {
            Integer limit = policy.topicProducerQps().get(entry.getKey());
            if (limit != null && entry.getValue() > limit - writes.getOrDefault(entry.getKey(), 0)) {
                return false;
            }
        }
        if (policy.producerQps() > 0) {
            produced += count;
        }
        topics.forEach((topic, amount) -> {
            if (policy.topicProducerQps().containsKey(topic)) {
                writes.merge(topic, amount, Integer::sum);
            }
        });
        return true;
    }

    static final class Reservation {
        private final long window;
        private final String topic;
        private final String group;
        private final int count;

        Reservation(long window, String topic, String group, int count) {
            this.window = window;
            this.topic = topic;
            this.group = group;
            this.count = count;
        }

        long window() {
            return window;
        }

        String topic() {
            return topic;
        }

        String group() {
            return group;
        }

        int count() {
            return count;
        }
    }

    synchronized Reservation reserve(String topic, String group, int requested) {
        rotate();
        int count = requested;
        if (policy.consumerQps() > 0) {
            count = Math.min(count, policy.consumerQps() - consumed);
        }
        Integer topicLimit = policy.topicConsumerQps().get(topic);
        Integer groupLimit = policy.groupConsumerQps().get(group);
        if (topicLimit != null) {
            count = Math.min(count, topicLimit - reads.getOrDefault(topic, 0));
            if (count == 0) {
                return new Reservation(start, topic, group, 0);
            }
        }
        if (groupLimit != null) {
            count = Math.min(count, groupLimit - groups.getOrDefault(group, 0));
        }
        Reservation reservation = new Reservation(start, topic, group, count);
        adjust(reservation, count);
        return reservation;
    }

    synchronized void finish(Reservation reservation, int actual) {
        if (start == reservation.window() && actual < reservation.count()) {
            adjust(reservation, actual - reservation.count());
        }
    }

    private void adjust(Reservation reservation, int delta) {
        if (policy.consumerQps() > 0) {
            consumed += delta;
        }
        if (policy.topicConsumerQps().containsKey(reservation.topic())) {
            reads.merge(reservation.topic(), delta, Integer::sum);
        }
        if (policy.groupConsumerQps().containsKey(reservation.group())) {
            groups.merge(reservation.group(), delta, Integer::sum);
        }
    }
}
