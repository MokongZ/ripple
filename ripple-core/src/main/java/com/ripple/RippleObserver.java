package com.ripple;

import com.ripple.api.util.StringPool;

import java.util.UUID;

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
                            message.headers().getOrDefault(
                                    StringPool.HEADER_TRACE_ID, id == null ? null : id.toString()),
                            attempt,
                            System.nanoTime() - start,
                            error == null ? null : error.getClass().getName()));
        } catch (RuntimeException ignored) {
            System.getLogger("RippleMQ")
                    .log(
                            System.Logger.Level.WARNING,
                            "Observer failed: " + ignored.getClass().getName());
        }
    }

    record Event(
            String action,
            String topic,
            String group,
            UUID id,
            String traceId,
            int attempt,
            long elapsedNanos,
            String errorType) {
    }
}
