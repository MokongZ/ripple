package com.ripple;

import java.time.Duration;
import java.util.Optional;
import java.util.UUID;

public interface StorageEngine {
    default RippleAdmin admin() {
        throw new UnsupportedOperationException("Administration unavailable");
    }

    /** Subscriptions apply to future messages only. */
    void subscribe(String topic, String group);

    UUID append(Message message);

    /** Implementations must commit the entire batch or none of it. */
    default java.util.List<UUID> appendBatch(java.util.List<Message> messages) {
        throw new UnsupportedOperationException("Atomic batch unavailable");
    }

    /** Only deliveries that have never been claimed may be changed. */
    default boolean cancel(UUID id, String group) {
        throw new UnsupportedOperationException("Cancellation unavailable");
    }

    default boolean reschedule(UUID id, String group, java.time.Instant due) {
        throw new UnsupportedOperationException("Rescheduling unavailable");
    }

    Optional<Delivery> claim(String topic, String group, Duration lease);

    boolean ack(Delivery delivery);

    boolean retry(Delivery delivery, Duration delay);

    boolean renew(Delivery delivery, Duration lease);

    boolean deadLetter(Delivery delivery);

    default boolean fail(Delivery d, boolean skip, String reason) {
        if (skip) {
            throw new UnsupportedOperationException("SKIP unavailable");
        }
        return deadLetter(d);
    }

    default Optional<String> failure(UUID id, String group) {
        return Optional.empty();
    }

    /** In the caller's transaction: true for next, false for duplicate, throw for a gap. */
    default boolean advanceSequence(Delivery delivery, String stream, long sequence) {
        throw new UnsupportedOperationException("Strict sequence unavailable");
    }

    default boolean usesResource(Object resource) {
        return false;
    }

    boolean redrive(UUID id, String group);

    java.util.List<UUID> deadLetters(String topic, String group, int limit);

    long pending(String topic, String group, boolean dead);

    int purge(java.time.Instant before);

    record Delivery(UUID id, String group, UUID lease, Message message, int attempt, long offset) {
        public Delivery(UUID id, String group, UUID lease, Message message, int attempt) {
            this(id, group, lease, message, attempt, 0);
        }
    }

    default AutoCloseable listen(Runnable wake) {
        return () -> {
        };
    }
}
