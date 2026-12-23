package com.ripple;

import com.ripple.StorageEngine.Delivery;

import java.time.Duration;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;
import java.util.concurrent.Semaphore;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.BooleanSupplier;
import java.util.function.IntFunction;
import java.util.function.Supplier;

/** Admission applies to new work only. Settlement and lease renewal always remain available. */
public final class FlowControl {
    private volatile BooleanSupplier available;
    private final FlowPolicy policy;
    private final StorageEngine storage;
    private final RateLimits rates;
    private final boolean limitReads;
    private final Semaphore async;
    private final Semaphore slots;
    private final StorageCircuit writes;
    private final StorageCircuit reads;
    private static final long BACKLOG_CACHE_NANOS = 250_000_000L;
    private final Map<String, Long> reservations = new HashMap<>();
    private final Map<String, BacklogSnapshot> backlogCache = new LinkedHashMap<>(128, 0.75f, true);
    private final LongAdder rejected = new LongAdder();
    private final LongAdder deferred = new LongAdder();

    FlowControl(FlowPolicy policy, StorageEngine storage) {
        this.policy = policy;
        this.storage = storage;
        rates = new RateLimits(policy);
        limitReads = policy.consumerQps() > 0 || !policy.topicConsumerQps().isEmpty()
                || !policy.groupConsumerQps().isEmpty();
        async = policy.maxAsync() == 0 ? null : new Semaphore(policy.maxAsync());
        slots = policy.maxStorageInFlight() == 0 ? null : new Semaphore(policy.maxStorageInFlight());
        writes = new StorageCircuit(policy);
        reads = new StorageCircuit(policy);
    }

    public long rejectedWrites() {
        return rejected.sum();
    }

    public long deferredClaims() {
        return deferred.sum();
    }

    public int asyncInFlight() {
        return async == null ? 0 : policy.maxAsync() - async.availablePermits();
    }

    public int storageInFlight() {
        return slots == null ? 0 : policy.maxStorageInFlight() - slots.availablePermits();
    }

    public boolean writeCircuitOpen() {
        return writes.open();
    }

    public boolean readCircuitOpen() {
        return reads.open();
    }

    <T> CompletableFuture<T> submit(Executor executor, int count, Supplier<T> action) {
        if (async == null) {
            return CompletableFuture.supplyAsync(action, executor);
        }
        if (!async.tryAcquire(count)) {
            rejected.increment();
            CompletableFuture<T> failed = new CompletableFuture<>();
            failed.completeExceptionally(new RippleException(
                    RippleFailure.Code.BACKPRESSURE, "Async message capacity exhausted"));
            return failed;
        }
        CompletableFuture<T> result = new CompletableFuture<>();
        AtomicBoolean acquired = new AtomicBoolean(true);
        Runnable release = () -> {
            if (acquired.compareAndSet(true, false)) {
                async.release(count);
            }
        };
        try {
            executor.execute(() -> {
                try {
                    if (result.isDone()) {
                        release.run();
                        return;
                    }
                    T value = action.get();
                    release.run();
                    result.complete(value);
                } catch (Throwable failure) {
                    release.run();
                    result.completeExceptionally(failure);
                }
            });
        } catch (RuntimeException | Error failure) {
            release.run();
            throw failure;
        }
        return result;
    }

    Map<String, Integer> admit(List<Message> messages) {
        Map<String, Integer> counts = Collections.emptyMap();
        if (policy.maxBacklog() > 0 || !policy.topicProducerQps().isEmpty()) {
            counts = new HashMap<>();
            for (Message message : messages) {
                counts.merge(message.topic(), 1, Integer::sum);
            }
        }
        if ((policy.producerQps() > 0 || !policy.topicProducerQps().isEmpty())
                && !rates.produce(messages.size(), counts)) {
            rejected.increment();
            throw new RippleException(RippleFailure.Code.RATE_LIMITED, "Producer rate exceeded");
        }
        return counts;
    }

    private synchronized Map<String, Long> reserve(Map<String, Integer> counts) {
        Map<String, Long> totals = new HashMap<>();
        counts.forEach((topic, amount) ->
                totals.put(topic, reservations.merge(topic, amount.longValue(), Long::sum)));
        return totals;
    }

    private synchronized void release(Map<String, Integer> counts) {
        counts.forEach((topic, amount) -> reservations.compute(topic,
                (key, total) -> total == amount.longValue() ? null : total - amount));
        // Active samples need the commit delta until the last concurrent query finishes.
        Iterator<String> oldest = backlogCache.keySet().iterator();
        while (backlogCache.size() > 1024 && oldest.hasNext()) {
            if (!reservations.containsKey(oldest.next())) {
                oldest.remove();
            }
        }
    }

    synchronized int cachedTopics() {
        return backlogCache.size();
    }

    private synchronized void recordCommitted(Map<String, Integer> counts) {
        counts.forEach((topic, amount) -> backlogCache.compute(topic, (key, snapshot) -> {
            if (snapshot == null) {
                return new BacklogSnapshot(0L, amount, Long.MIN_VALUE, amount);
            }
            return snapshot.withAdded(amount);
        }));
    }

    private long largestBacklog(String topic, long pendingTotal) {
        long queryStart = System.nanoTime();
        BacklogSnapshot cached;
        long beforeCommitted;
        synchronized (this) {
            cached = backlogCache.get(topic);
            beforeCommitted = cached == null ? 0L : cached.totalCommitted();
        }
        if (cached != null
                && cached.sampledAtNanos() != Long.MIN_VALUE
                && queryStart - cached.sampledAtNanos() < BACKLOG_CACHE_NANOS
                && pendingTotal <= policy.maxBacklog() - cached.estimated()) {
            return cached.estimated();
        }
        long largest = storage.admin().groups(topic).stream()
                .mapToLong(RippleAdmin.Group::backlog).max().orElse(0);
        synchronized (this) {
            BacklogSnapshot latest = backlogCache.get(topic);
            if (latest != null
                    && latest.sampledAtNanos() != Long.MIN_VALUE
                    && latest.sampledAtNanos() >= queryStart) {
                return latest.estimated();
            }
            long currentCommitted = latest == null ? 0L : latest.totalCommitted();
            long deltaDuringQuery = Math.max(0L, currentCommitted - beforeCommitted);
            BacklogSnapshot refreshed = new BacklogSnapshot(
                    largest, deltaDuringQuery, queryStart, currentCommitted);
            backlogCache.put(topic, refreshed);
            return refreshed.estimated();
        }
    }

    private <T> T guardedWrite(Map<String, Integer> counts, Supplier<T> action) {
        if (policy.maxBacklog() == 0 || counts.isEmpty()) {
            return action.get();
        }
        Map<String, Long> totals = reserve(counts);
        try {
            for (String topic : counts.keySet()) {
                long pendingTotal = totals.get(topic);
                long largest = largestBacklog(topic, pendingTotal);
                if (pendingTotal > policy.maxBacklog() - largest) {
                    throw new RippleException(RippleFailure.Code.BACKLOG_FULL, "Backlog limit reached: " + topic);
                }
            }
            T result = action.get();
            recordCommitted(counts);
            return result;
        } finally {
            release(counts);
        }
    }

    private static final class BacklogSnapshot {
        private final long observed;
        private final long localDelta;
        private final long sampledAtNanos;
        private final long totalCommitted;

        BacklogSnapshot(long observed, long localDelta, long sampledAtNanos, long totalCommitted) {
            this.observed = observed;
            this.localDelta = localDelta;
            this.sampledAtNanos = sampledAtNanos;
            this.totalCommitted = totalCommitted;
        }

        long sampledAtNanos() {
            return sampledAtNanos;
        }

        long totalCommitted() {
            return totalCommitted;
        }

        long estimated() {
            return observed + localDelta;
        }

        BacklogSnapshot withAdded(int amount) {
            return new BacklogSnapshot(
                    observed, localDelta + amount, sampledAtNanos, totalCommitted + amount);
        }
    }

    public void storageAvailable(BooleanSupplier check) {
        available = check;
    }

    private <T> T access(StorageCircuit circuit, Supplier<T> action) {
        if (slots != null && !slots.tryAcquire()) {
            throw new RippleException(RippleFailure.Code.BACKPRESSURE, "Storage admission limit reached");
        }
        try {
            BooleanSupplier check = available;
            if (check != null && !check.getAsBoolean()) {
                throw new RippleException(RippleFailure.Code.BACKPRESSURE, "Connection pool reserve reached");
            }
            return circuit.call(action);
        } finally {
            if (slots != null) {
                slots.release();
            }
        }
    }

    <T> T write(Map<String, Integer> counts, Supplier<T> action) {
        try {
            return access(writes, () -> guardedWrite(counts, action));
        } catch (RippleException failure) {
            if (failure.code() == RippleFailure.Code.BACKLOG_FULL
                    || failure.code() == RippleFailure.Code.CIRCUIT_OPEN
                    || failure.code() == RippleFailure.Code.BACKPRESSURE) {
                rejected.increment();
            }
            throw failure;
        }
    }

    Optional<Delivery> claim(String topic, String group, Duration lease) {
        if (!limitReads && slots == null && policy.failureThreshold() == 0 && available == null) {
            return storage.claim(topic, group, lease);
        }
        List<Delivery> result = receive(topic, group, 1,
                ignored -> {
                    Optional<Delivery> next = storage.claim(topic, group, lease);
                    return next.isPresent() ? Collections.singletonList(next.get()) : Collections.emptyList();
                });
        return result.stream().findFirst();
    }

    List<Delivery> batch(String topic, String group, Duration lease, int limit) {
        StorageEngine.validateClaim(lease, limit);
        return receive(topic, group, limit, size -> storage.claimBatch(topic, group, lease, size));
    }

    private List<Delivery> receive(String topic, String group, int requested,
                                   IntFunction<List<Delivery>> operation) {
        RateLimits.Reservation quota = limitReads ? rates.reserve(topic, group, requested) : null;
        int size = quota == null ? requested : quota.count();
        if (size == 0) {
            deferred.increment();
            return Collections.emptyList();
        }
        int actual = 0;
        try {
            List<Delivery> deliveries = access(reads, () -> operation.apply(size));
            actual = deliveries.size();
            return deliveries;
        } catch (RippleException failure) {
            if (failure.code() != RippleFailure.Code.CIRCUIT_OPEN
                    && failure.code() != RippleFailure.Code.BACKPRESSURE) {
                throw failure;
            }
            deferred.increment();
            return Collections.emptyList();
        } finally {
            if (quota != null) {
                rates.finish(quota, actual);
            }
        }
    }
}
