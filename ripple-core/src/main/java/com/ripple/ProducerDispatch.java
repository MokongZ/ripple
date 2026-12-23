package com.ripple;

import com.ripple.api.util.NamedThreadFactory;

import java.sql.SQLException;
import java.sql.SQLTransientException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.SynchronousQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Supplier;

final class ProducerDispatch implements AutoCloseable {
    private final SendPolicy policy;
    private final ThreadPoolExecutor pool;

    ProducerDispatch(SendPolicy policy) {
        this.policy = policy;
        pool = policy.timeout().isZero()
                ? null
                : new ThreadPoolExecutor(
                        0,
                        16,
                        30,
                        TimeUnit.SECONDS,
                        new SynchronousQueue<>(),
                        new NamedThreadFactory("ripple-send"));
    }

    <T> T send(StorageEngine store, boolean keyed, Supplier<T> append) {
        if ((pool == null && policy.maxRetries() == 0) || store.inTransaction()) {
            return append.get();
        }
        if (pool == null) {
            return attempts(keyed, append);
        }
        Future<T> task;
        try {
            task = pool.submit(() -> attempts(keyed, append));
        } catch (RejectedExecutionException e) {
            throw new RippleException(RippleFailure.Code.DELIVERY, "Send capacity exhausted", e);
        }
        try {
            return task.get(policy.timeout().toNanos(), TimeUnit.NANOSECONDS);
        } catch (TimeoutException e) {
            task.cancel(true);
            throw new RippleException(
                    RippleFailure.Code.TIMEOUT, "Send timed out, outcome unknown", e);
        } catch (InterruptedException e) {
            task.cancel(true);
            Thread.currentThread().interrupt();
            throw new RippleException(RippleFailure.Code.DELIVERY, "Send interrupted", e);
        } catch (ExecutionException e) {
            Throwable cause = e.getCause();
            if (cause instanceof RuntimeException) {
                throw (RuntimeException) cause;
            }
            if (cause instanceof Error) {
                throw (Error) cause;
            }
            throw new RippleException(RippleFailure.Code.DELIVERY, "Send failed", cause);
        }
    }

    private <T> T attempts(boolean keyed, Supplier<T> append) {
        for (int attempt = 0; ; attempt++) {
            try {
                return append.get();
            } catch (RippleException e) {
                if (!keyed || attempt >= policy.maxRetries() || !transientFailure(e)
                        || Thread.currentThread().isInterrupted()) {
                    throw e;
                }
                try {
                    TimeUnit.NANOSECONDS.sleep(policy.backoff().toNanos());
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    throw new RippleException(
                            RippleFailure.Code.DELIVERY, "Retry interrupted", interrupted);
                }
            }
        }
    }

    private boolean transientFailure(RippleException failure) {
        if (failure.code() != RippleFailure.Code.STORAGE
                || !(failure.getCause() instanceof SQLException)) {
            return false;
        }
        SQLException sql = (SQLException) failure.getCause();
        String state = sql.getSQLState();
        return sql instanceof SQLTransientException
                || (state != null && (state.startsWith("08") || state.startsWith("40")))
                || (state == null && (sql.getErrorCode() == 5 || sql.getErrorCode() == 6));
    }

    public void close() {
        if (pool != null) {
            pool.shutdown();
        }
    }
}
