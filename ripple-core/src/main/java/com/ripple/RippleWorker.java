package com.ripple;

import java.time.Duration;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.logging.Level;
import java.util.logging.Logger;

public final class RippleWorker implements Runnable {
    private static final Logger LOG = Logger.getLogger(RippleWorker.class.getName());

    private final StorageEngine storage;
    private final String topic;
    private final String group;
    private final Duration lease;
    private final RetryPolicy policy;
    private final Consumer<StorageEngine.Delivery> handler;
    private final int maxRetries;
    private final ScheduledExecutorService scheduler;
    private final RippleObserver observer;

    public RippleWorker(
            StorageEngine storage,
            String topic,
            String group,
            Duration lease,
            RetryPolicy policy,
            Consumer<StorageEngine.Delivery> handler,
            int maxRetries,
            ScheduledExecutorService scheduler,
            RippleObserver observer) {
        Objects.requireNonNull(handler);
        if (lease.toMillis() < 3 || policy == null || maxRetries < 0) {
            throw new RippleArgumentException(
                    RippleFailure.Code.INVALID_ARGUMENT, "Invalid consumer policy");
        }
        this.storage = storage;
        this.topic = topic;
        this.group = group;
        this.lease = lease;
        this.policy = policy;
        this.handler = handler;
        this.maxRetries = maxRetries;
        this.scheduler = scheduler;
        this.observer = observer;
    }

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

    public StorageEngine storage() {
        return storage;
    }

    public String topic() {
        return topic;
    }

    public String group() {
        return group;
    }

    public Duration lease() {
        return lease;
    }

    public RetryPolicy policy() {
        return policy;
    }

    public Consumer<StorageEngine.Delivery> handler() {
        return handler;
    }

    public int maxRetries() {
        return maxRetries;
    }

    public ScheduledExecutorService scheduler() {
        return scheduler;
    }

    public RippleObserver observer() {
        return observer;
    }

    public Duration retryDelay() {
        return policy.initial();
    }

    private void trace(StorageEngine.Delivery delivery, String action) {
        try {
            storage.admin().record(delivery, action);
        } catch (UnsupportedOperationException ignored) {
        } catch (RuntimeException error) {
            LOG.log(Level.WARNING, "Trace failed", error);
        }
    }

    public boolean poll() {
        return poll(null);
    }

    private boolean poll(FlowControl flow) {
        Optional<StorageEngine.Delivery> next = flow == null
                ? storage.claim(topic, group, lease)
                : flow.claim(topic, group, lease);
        if (!next.isPresent()) {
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
                                        LOG.log(Level.WARNING, "Renew failed " + d.id(), failure);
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
                                            Level.WARNING,
                                            "Consumption timeout " + topic + " " + group + " " + d.id());
                                    report(d, "TIMEOUT", start, null);
                                },
                                lease.toMillis(),
                                TimeUnit.MILLISECONDS);
            }
            report(d, "START", start, null);
            RuntimeException error = null;
            try {
                RippleTrace.invoke(d, handler);
            } catch (RuntimeException failure) {
                error = failure;
            }
            DeliveryHandler options = handler instanceof DeliveryHandler ? (DeliveryHandler) handler : null;
            boolean terminal =
                    error instanceof UnprocessableMessageException || d.attempt() > maxRetries;
            String action =
                    error == null
                            ? "ACK"
                            : !terminal
                                    ? "RETRY"
                                    : options != null && options.skipOnFailure() ? "SKIP" : "DEAD";
            boolean accepted;
            try {
                switch (action) {
                    case "ACK":
                        accepted = (options != null && options.acknowledges()) || storage.ack(d);
                        break;
                    case "DEAD":
                    case "SKIP":
                        accepted = storage.fail(
                                d, action.equals("SKIP"), error.getClass().getName());
                        break;
                    default:
                        accepted = storage.retry(
                                d, policy.delay(d.attempt(), d.message().orderKey() != null));
                        break;
                }
            } catch (RuntimeException failure) {
                report(d, action + "_ERROR", start, failure);
                throw failure;
            } finally {
                done.set(true);
            }
            if (!accepted) {
                report(d, "LEASE_LOST", start, error);
                throw new RippleException(
                        RippleFailure.Code.DELIVERY,
                        action + " lease expired for " + d.id(),
                        error);
            }
            if (error != null) {
                LOG.log(Level.WARNING, action + " " + d.id() + " " + error.getClass().getName());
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

    void run(
            Semaphore wake,
            BooleanSupplier active,
            Duration idlePoll,
            Semaphore capacity,
            FlowControl flow) {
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
                LOG.log(Level.SEVERE, "Polling failed", failure);
            }
            try {
                wake.tryAcquire(idlePoll.toMillis(), TimeUnit.MILLISECONDS);
            } catch (InterruptedException stop) {
                Thread.currentThread().interrupt();
            }
        }
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof RippleWorker)) {
            return false;
        }
        RippleWorker that = (RippleWorker) o;
        return maxRetries == that.maxRetries
                && Objects.equals(storage, that.storage)
                && Objects.equals(topic, that.topic)
                && Objects.equals(group, that.group)
                && Objects.equals(lease, that.lease)
                && Objects.equals(policy, that.policy)
                && Objects.equals(handler, that.handler)
                && Objects.equals(scheduler, that.scheduler)
                && Objects.equals(observer, that.observer);
    }

    @Override
    public int hashCode() {
        return Objects.hash(
                storage, topic, group, lease, policy, handler, maxRetries, scheduler, observer);
    }

    @Override
    public String toString() {
        return "RippleWorker[topic=" + topic + ", group=" + group + ", maxRetries=" + maxRetries + "]";
    }
}
