package com.ripple;

import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

/** Durable decisions for messages whose business outcome is established separately. */
public interface MessageTransactions {
    enum State { PREPARED, COMMITTED, ROLLED_BACK }

    record Status(State state, UUID messageId, int checks) {
    }

    record Check(UUID transactionId, Message message, int attempt) {
    }

    record Pending(UUID id, String topic, long preparedAt, long nextCheck, int checks, int generation) {
    }

    record Summary(long prepared, long exhausted, long oldestMillis) {
    }

    default List<Pending> pending(int limit) {
        throw new UnsupportedOperationException("Transaction inspection unavailable");
    }

    default Summary summary(int maxChecks) {
        throw new UnsupportedOperationException("Transaction metrics unavailable");
    }

    /** Reopen automatic checks only if the displayed generation still matches. */
    default boolean resume(UUID id, int generation) {
        throw new UnsupportedOperationException("Transaction recovery unavailable");
    }

    UUID prepare(Message message, Duration checkAfter);

    Status status(UUID transactionId);

    /** A non-null check fences late checker results after another worker took over. */
    Status resolve(UUID transactionId, State decision, Check check);

    Optional<Check> claimCheck(String topic, Duration retryAfter);

    default Optional<Check> claimCheck(String topic, Duration retryAfter, int maxChecks) {
        if (maxChecks != 0) {
            throw new UnsupportedOperationException("Bounded transaction checks are unsupported");
        }
        return claimCheck(topic, retryAfter);
    }
}
