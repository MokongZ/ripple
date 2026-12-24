package com.ripple;

import com.ripple.api.util.StringPool;

import java.util.Optional;
import java.util.function.Consumer;

/** Trace context is scoped to one handler invocation, including nested synchronous delivery. */
public final class RippleTrace {
    private static final ThreadLocal<String> CURRENT = new ThreadLocal<>();

    private RippleTrace() {
    }

    public static Optional<String> currentId() {
        return Optional.ofNullable(CURRENT.get());
    }

    static Message inherit(Message message) {
        String trace = CURRENT.get();
        if (trace == null || message.headers().containsKey(StringPool.HEADER_TRACE_ID)) {
            return message;
        }
        return message.header(StringPool.HEADER_TRACE_ID, trace);
    }

    static void invoke(StorageEngine.Delivery delivery, Consumer<StorageEngine.Delivery> handler) {
        String previous = CURRENT.get();
        CURRENT.set(delivery.message().headers().getOrDefault(
                StringPool.HEADER_TRACE_ID, delivery.id().toString()));
        try {
            handler.accept(delivery);
        } finally {
            if (previous == null) {
                CURRENT.remove();
            } else {
                CURRENT.set(previous);
            }
        }
    }
}
