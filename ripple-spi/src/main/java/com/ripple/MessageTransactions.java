package com.ripple;

import java.time.Duration;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

/** Durable decisions for messages whose business outcome is established separately. */
public interface MessageTransactions {
    enum State {
        PREPARED,
        COMMITTED,
        ROLLED_BACK
    }

    final class Status {
        private final State state;
        private final UUID messageId;
        private final int checks;

        public Status(State state, UUID messageId, int checks) {
            this.state = state;
            this.messageId = messageId;
            this.checks = checks;
        }

        public State state() {
            return state;
        }

        public UUID messageId() {
            return messageId;
        }

        public int checks() {
            return checks;
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) {
                return true;
            }
            if (!(o instanceof Status)) {
                return false;
            }
            Status that = (Status) o;
            return checks == that.checks
                    && state == that.state
                    && Objects.equals(messageId, that.messageId);
        }

        @Override
        public int hashCode() {
            return Objects.hash(state, messageId, checks);
        }

        @Override
        public String toString() {
            return "Status[state=" + state + ", messageId=" + messageId + ", checks=" + checks + "]";
        }
    }

    final class Check {
        private final UUID transactionId;
        private final Message message;
        private final int attempt;

        public Check(UUID transactionId, Message message, int attempt) {
            this.transactionId = transactionId;
            this.message = message;
            this.attempt = attempt;
        }

        public UUID transactionId() {
            return transactionId;
        }

        public Message message() {
            return message;
        }

        public int attempt() {
            return attempt;
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) {
                return true;
            }
            if (!(o instanceof Check)) {
                return false;
            }
            Check that = (Check) o;
            return attempt == that.attempt
                    && Objects.equals(transactionId, that.transactionId)
                    && Objects.equals(message, that.message);
        }

        @Override
        public int hashCode() {
            return Objects.hash(transactionId, message, attempt);
        }

        @Override
        public String toString() {
            return "Check[transactionId=" + transactionId + ", message=" + message
                    + ", attempt=" + attempt + "]";
        }
    }

    final class Pending {
        private final UUID id;
        private final String topic;
        private final long preparedAt;
        private final long nextCheck;
        private final int checks;
        private final int generation;

        public Pending(
                UUID id,
                String topic,
                long preparedAt,
                long nextCheck,
                int checks,
                int generation) {
            this.id = id;
            this.topic = topic;
            this.preparedAt = preparedAt;
            this.nextCheck = nextCheck;
            this.checks = checks;
            this.generation = generation;
        }

        public UUID id() {
            return id;
        }

        public String topic() {
            return topic;
        }

        public long preparedAt() {
            return preparedAt;
        }

        public long nextCheck() {
            return nextCheck;
        }

        public int checks() {
            return checks;
        }

        public int generation() {
            return generation;
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) {
                return true;
            }
            if (!(o instanceof Pending)) {
                return false;
            }
            Pending that = (Pending) o;
            return preparedAt == that.preparedAt
                    && nextCheck == that.nextCheck
                    && checks == that.checks
                    && generation == that.generation
                    && Objects.equals(id, that.id)
                    && Objects.equals(topic, that.topic);
        }

        @Override
        public int hashCode() {
            return Objects.hash(id, topic, preparedAt, nextCheck, checks, generation);
        }

        @Override
        public String toString() {
            return "Pending[id=" + id + ", topic=" + topic + ", preparedAt=" + preparedAt
                    + ", nextCheck=" + nextCheck + ", checks=" + checks
                    + ", generation=" + generation + "]";
        }
    }

    final class Summary {
        private final long prepared;
        private final long exhausted;
        private final long oldestMillis;

        public Summary(long prepared, long exhausted, long oldestMillis) {
            this.prepared = prepared;
            this.exhausted = exhausted;
            this.oldestMillis = oldestMillis;
        }

        public long prepared() {
            return prepared;
        }

        public long exhausted() {
            return exhausted;
        }

        public long oldestMillis() {
            return oldestMillis;
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) {
                return true;
            }
            if (!(o instanceof Summary)) {
                return false;
            }
            Summary that = (Summary) o;
            return prepared == that.prepared
                    && exhausted == that.exhausted
                    && oldestMillis == that.oldestMillis;
        }

        @Override
        public int hashCode() {
            return Objects.hash(prepared, exhausted, oldestMillis);
        }

        @Override
        public String toString() {
            return "Summary[prepared=" + prepared + ", exhausted=" + exhausted
                    + ", oldestMillis=" + oldestMillis + "]";
        }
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
