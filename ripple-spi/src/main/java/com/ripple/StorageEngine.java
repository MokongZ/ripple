package com.ripple;

import java.time.Duration;
import java.time.Instant;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

public interface StorageEngine {
    default RippleAdmin admin() {
        throw new UnsupportedOperationException("Administration unavailable");
    }

    /** Subscriptions apply to future messages only. */
    void subscribe(String topic, String group);

    /** Create a durable group without committing to a consumer filter. */
    default void provision(String topic, String group) {
        subscribe(topic, group);
    }

    default void subscribe(String topic, String group, String contract) {
        if (!contract.isEmpty()) {
            throw new UnsupportedOperationException("Persistent subscription contracts unavailable");
        }
        subscribe(topic, group);
    }

    default boolean inTransaction() {
        return false;
    }

    UUID append(Message message);

    default MessageTransactions transactions() {
        throw new UnsupportedOperationException("Message transactions unavailable");
    }

    /** Reserve the group key in the same transaction as the handler and ACK. */
    default boolean beginConsumption(Delivery delivery, String key) {
        throw new UnsupportedOperationException("Transactional deduplication unavailable");
    }

    /** Implementations must commit the entire batch or none of it. */
    default List<UUID> appendBatch(List<Message> messages) {
        throw new UnsupportedOperationException("Atomic batch unavailable");
    }

    /** Only deliveries that have never been claimed may be changed. */
    default boolean cancel(UUID id, String group) {
        throw new UnsupportedOperationException("Cancellation unavailable");
    }

    default boolean reschedule(UUID id, String group, Instant due) {
        throw new UnsupportedOperationException("Rescheduling unavailable");
    }

    Optional<Delivery> claim(String topic, String group, Duration lease);

    /** At most limit deliveries. Each lease starts at claim time and must be settled separately. */
    default List<Delivery> claimBatch(String topic, String group, Duration lease, int limit) {
        validateClaim(lease, limit);
        Optional<Delivery> next = claim(topic, group, lease);
        return next.isPresent() ? Collections.singletonList(next.get()) : Collections.emptyList();
    }

    static void validateClaim(Duration lease, int limit) {
        if (lease.toMillis() < 1 || limit < 1 || limit > 256) {
            throw new RippleArgumentException(
                    RippleFailure.Code.INVALID_ARGUMENT,
                    "Positive lease and batch size 1..256 required");
        }
    }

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

    List<UUID> deadLetters(String topic, String group, int limit);

    long pending(String topic, String group, boolean dead);

    int purge(Instant before);

    final class Delivery {
        private final UUID id;
        private final String group;
        private final UUID lease;
        private final Message message;
        private final int attempt;
        private final long offset;

        public Delivery(UUID id, String group, UUID lease, Message message, int attempt, long offset) {
            this.id = id;
            this.group = group;
            this.lease = lease;
            this.message = message;
            this.attempt = attempt;
            this.offset = offset;
        }

        public Delivery(UUID id, String group, UUID lease, Message message, int attempt) {
            this(id, group, lease, message, attempt, 0);
        }

        public UUID id() {
            return id;
        }

        public String group() {
            return group;
        }

        public UUID lease() {
            return lease;
        }

        public Message message() {
            return message;
        }

        public int attempt() {
            return attempt;
        }

        public long offset() {
            return offset;
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) {
                return true;
            }
            if (!(o instanceof Delivery)) {
                return false;
            }
            Delivery that = (Delivery) o;
            return attempt == that.attempt
                    && offset == that.offset
                    && Objects.equals(id, that.id)
                    && Objects.equals(group, that.group)
                    && Objects.equals(lease, that.lease)
                    && Objects.equals(message, that.message);
        }

        @Override
        public int hashCode() {
            return Objects.hash(id, group, lease, message, attempt, offset);
        }

        @Override
        public String toString() {
            return "Delivery[id=" + id + ", group=" + group + ", lease=" + lease
                    + ", message=" + message + ", attempt=" + attempt + ", offset=" + offset + "]";
        }
    }

    default AutoCloseable listen(Runnable wake) {
        return () -> {
        };
    }
}
