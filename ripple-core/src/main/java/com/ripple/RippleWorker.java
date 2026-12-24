package com.ripple;

import com.ripple.api.util.StringPool;

import java.time.Duration;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;

public record RippleWorker(
        StorageEngine storage,
        String topic,
        String group,
        Duration lease,
        RetryPolicy policy,
        Consumer<StorageEngine.Delivery> handler,
        int maxRetries,
        ScheduledExecutorService scheduler,
        RippleObserver observer)
        implements Runnable {
    private static final System.Logger LOG = System.getLogger(RippleWorker.class.getName());

    public RippleWorker(
            StorageEngine storage,
            String topic,
            String group,
            Duration lease,
            RetryPolicy policy,
            Consumer<StorageEngine.Delivery> handler,
            int maxRetries,
            ScheduledExecutorService scheduler) {
        this(storage, topic, group, lease, policy, handler, maxRetries, scheduler, event -> {
        });
    }

    public RippleWorker(
            StorageEngine storage,
            String topic,
            String group,
            Duration lease,
            Duration delay,
            Consumer<StorageEngine.Delivery> handler) {
        this(storage, topic, group, lease, delay, handler, 3, null);
    }

    public RippleWorker(
            StorageEngine storage,
            String topic,
            String group,
            Duration lease,
            Duration retryDelay,
            Consumer<StorageEngine.Delivery> handler,
            int maxRetries,
            ScheduledExecutorService scheduler) {
        this(
                storage,
                topic,
                group,
                lease,
                RetryPolicy.fixed(retryDelay),
                handler,
                maxRetries,
                scheduler);
    }

    public RippleWorker {
        Objects.requireNonNull(handler);
        if (lease.toMillis() < 3 || policy == null || maxRetries < 0) {
            throw new RippleArgumentException(RippleFailure.Code.INVALID_ARGUMENT, "Invalid consumer policy");
        }
    }

    public Duration retryDelay() {
        return policy.initial();
    }

    private void trace(StorageEngine.Delivery delivery, String action) {
        try {
            storage.admin().record(delivery, action);
        } catch (UnsupportedOperationException ignored) {
        } catch (RuntimeException error) {
            LOG.log(System.Logger.Level.WARNING, "Trace failed", error);
        }
    }

    public boolean poll() {
        return poll(null);
    }

    private boolean poll(FlowControl flow) {
        Optional<StorageEngine.Delivery> next = flow == null
                ? storage.claim(topic, group, lease) : flow.claim(topic, group, lease);
        if (next.isEmpty()) {
            return false;
        }
        StorageEngine.Delivery d = next.get();
        long start = System.nanoTime();
        long period = lease.toMillis() / 3;
        AtomicBoolean done = new AtomicBoolean();
        ScheduledFuture<?> renew =
                scheduler == null
                        ? null
                        : scheduler.scheduleWithFixedDelay(
                        () -> {
                            if (done.get()) {
                                return;
                            }
                            try {
                                if (!storage.renew(d, lease) && !done.get()) {
                                    observer.emit(
                                            "RENEW_REJECTED",
                                            d.message(),
                                            group,
                                            d.id(),
                                            d.attempt(),
                                            start,
                                            null);
                                }
                            } catch (RuntimeException failure) {
                                observer.emit(
                                        "RENEW_ERROR",
                                        d.message(),
                                        group,
                                        d.id(),
                                        d.attempt(),
                                        start,
                                        failure);
                                LOG.log(
                                        System.Logger.Level.WARNING,
                                        "Renew failed " + d.id(),
                                        failure);
                            }
                        },
                        period,
                        period,
                        TimeUnit.MILLISECONDS);
        ScheduledFuture<?> timeout = null;
        try {
            if (scheduler != null) {
                timeout =
                        scheduler.schedule(
                                () -> {
                                    if (done.get()) {
                                        return;
                                    }
                                    LOG.log(
                                            System.Logger.Level.WARNING,
                                            "Consumption timeout "
                                            + topic
                                            + " "
                                            + group
                                            + " "
                                            + d.id());
                                    report(d, StringPool.ACTION_TIMEOUT, start, null);
                                },
                                lease.toMillis(),
                                TimeUnit.MILLISECONDS);
            }
            report(d, StringPool.ACTION_START, start, null);
            RuntimeException error = null;
            try {
                RippleTrace.invoke(d, handler);
            } catch (RuntimeException failure) {
                error = failure;
            }
            DeliveryHandler options = handler instanceof DeliveryHandler h ? h : null;
            boolean terminal =
                    error instanceof UnprocessableMessageException || d.attempt() > maxRetries;
            String action =
                    error == null
                            ? StringPool.ACTION_ACK
                            : !terminal
                            ? StringPool.ACTION_RETRY
                            : options != null && options.skipOnFailure()
                            ? StringPool.ACTION_SKIP
                            : StringPool.ACTION_DEAD;
            boolean accepted;
            try {
                accepted =
                        switch (action) {
                            case StringPool.ACTION_ACK ->
                                    (options != null && options.acknowledges()) || storage.ack(d);
                            case StringPool.ACTION_DEAD, StringPool.ACTION_SKIP -> storage.fail(
                                    d, action.equals(StringPool.ACTION_SKIP), error.getClass().getName());
                            default -> storage.retry(
                                    d,
                                    policy.delay(
                                            d.attempt(), d.message().orderKey() != null));
                        };
            } catch (RuntimeException failure) {
                report(d, action + "_ERROR", start, failure);
                throw failure;
            } finally {
                done.set(true);
            }
            if (!accepted) {
                report(d, StringPool.ACTION_LEASE_LOST, start, error);
                throw new RippleException(RippleFailure.Code.DELIVERY, action + " lease expired for " + d.id(), error);
            }
            if (error != null) {
                LOG.log(
                        System.Logger.Level.WARNING,
                        action + " " + d.id() + " " + error.getClass().getName());
            }
            report(d, action, start, error);
            return true;
        } finally {
            done.set(true);
            if (timeout != null) {
                timeout.cancel(false);
            }
            if (renew != null) {
                renew.cancel(false);
            }
        }
    }

    private void report(StorageEngine.Delivery d, String action, long start, Throwable failure) {
        observer.emit(action, d.message(), group, d.id(), d.attempt(), start, failure);
        trace(d, action);
    }

    @Override
    public void run() {
        run(new Semaphore(0));
    }

    public void run(Semaphore wake) {
        run(wake, () -> true);
    }

    public void run(Semaphore wake, BooleanSupplier active) {
        run(wake, active, Duration.ofMillis(200));
    }

    public void run(Semaphore wake, BooleanSupplier active, Duration idlePoll) {
        run(wake, active, idlePoll, null);
    }

    void run(Semaphore wake, BooleanSupplier active, Duration idlePoll, Semaphore capacity) {
        run(wake, active, idlePoll, capacity, null);
    }

    void run(Semaphore wake, BooleanSupplier active, Duration idlePoll, Semaphore capacity, FlowControl flow) {
        while (active.getAsBoolean() && !Thread.currentThread().isInterrupted()) {
            try {
                // Reserve capacity before starting a lease. Never queue already claimed work.
                if (capacity != null && !capacity.tryAcquire(50, TimeUnit.MILLISECONDS)) {
                    continue;
                }
                try {
                    if (!active.getAsBoolean()) {
                        return;
                    }
                    if (poll(flow)) {
                        continue;
                    }
                } finally {
                    if (capacity != null) {
                        capacity.release();
                    }
                }
            } catch (InterruptedException stop) {
                Thread.currentThread().interrupt();
                return;
            } catch (RuntimeException failure) {
                LOG.log(System.Logger.Level.ERROR, "Polling failed", failure);
            }
            try {
                wake.tryAcquire(idlePoll.toMillis(), TimeUnit.MILLISECONDS);
            } catch (InterruptedException stop) {
                Thread.currentThread().interrupt();
            }
        }
    }
}
