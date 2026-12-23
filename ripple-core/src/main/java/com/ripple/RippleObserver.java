package com.ripple;

import java.util.Objects;
import java.util.UUID;
import java.util.logging.Level;
import java.util.logging.Logger;

/** Hooks run on broker threads. Implementations should not block. */
@FunctionalInterface
public interface RippleObserver {
    void onEvent(Event event);

    default void emit(
            String action,
            Message message,
            String group,
            UUID id,
            int attempt,
            long start,
            Throwable error) {
        try {
            onEvent(
                    new Event(
                            action,
                            message.topic(),
                            group,
                            id,
                            message.headers().getOrDefault("traceId", id == null ? null : id.toString()),
                            attempt,
                            System.nanoTime() - start,
                            error == null ? null : error.getClass().getName()));
        } catch (RuntimeException ignored) {
            Logger.getLogger("RippleMQ")
                    .log(Level.WARNING, "Observer failed: " + ignored.getClass().getName());
        }
    }

    final class Event {
        private final String action;
        private final String topic;
        private final String group;
        private final UUID id;
        private final String traceId;
        private final int attempt;
        private final long elapsedNanos;
        private final String errorType;

        public Event(
                String action,
                String topic,
                String group,
                UUID id,
                String traceId,
                int attempt,
                long elapsedNanos,
                String errorType) {
            this.action = action;
            this.topic = topic;
            this.group = group;
            this.id = id;
            this.traceId = traceId;
            this.attempt = attempt;
            this.elapsedNanos = elapsedNanos;
            this.errorType = errorType;
        }

        public String action() {
            return action;
        }

        public String topic() {
            return topic;
        }

        public String group() {
            return group;
        }

        public UUID id() {
            return id;
        }

        public String traceId() {
            return traceId;
        }

        public int attempt() {
            return attempt;
        }

        public long elapsedNanos() {
            return elapsedNanos;
        }

        public String errorType() {
            return errorType;
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) {
                return true;
            }
            if (!(o instanceof Event)) {
                return false;
            }
            Event that = (Event) o;
            return attempt == that.attempt
                    && elapsedNanos == that.elapsedNanos
                    && Objects.equals(action, that.action)
                    && Objects.equals(topic, that.topic)
                    && Objects.equals(group, that.group)
                    && Objects.equals(id, that.id)
                    && Objects.equals(traceId, that.traceId)
                    && Objects.equals(errorType, that.errorType);
        }

        @Override
        public int hashCode() {
            return Objects.hash(action, topic, group, id, traceId, attempt, elapsedNanos, errorType);
        }

        @Override
        public String toString() {
            return "Event[action=" + action + ", topic=" + topic + ", group=" + group
                    + ", id=" + id + ", traceId=" + traceId + ", attempt=" + attempt
                    + ", elapsedNanos=" + elapsedNanos + ", errorType=" + errorType + "]";
        }
    }
}
