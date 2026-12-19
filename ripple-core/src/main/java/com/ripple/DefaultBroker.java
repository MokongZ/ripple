package com.ripple;

import com.ripple.api.*;
import com.ripple.api.util.NamedThreadFactory;

import java.nio.charset.StandardCharsets;
import java.time.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.function.Consumer;
import java.util.stream.IntStream;

/** EMS DefaultBroker lifecycle, scoped to one runtime instead of global SPI state. */
public final class DefaultBroker implements LifeCycle, AutoCloseable {
    private static final System.Logger LOG = System.getLogger(DefaultBroker.class.getName());
    private final StorageEngine storage;
    private final String instance;
    private final int maxBytes;
    private final RippleAdmin.Rule rule;
    private final boolean notifications;
    private final long retention;
    private final BrokerTiming timing;
    private final Semaphore capacity;
    private final Map<UUID, Subscription> clients = new ConcurrentHashMap<>();
    private final BrokerObservers events = new BrokerObservers();
    private ScheduledThreadPoolExecutor timers;
    private ScheduledExecutorService maintenance;
    private AutoCloseable listener;
    private boolean started;
    private volatile boolean closed;
    public DefaultBroker(StorageEngine storage) {
        this(storage, "", 4 * 1024 * 1024, false, 0);
    }

    public DefaultBroker(
            StorageEngine storage,
            String instance,
            int maxBytes,
            boolean notifications,
            long retention) {
        this(storage, instance, maxBytes, notifications, retention, RippleAdmin.Rule.FULL);
    }

    public DefaultBroker(
            StorageEngine storage,
            String instance,
            int maxBytes,
            boolean notifications,
            long retention,
            RippleAdmin.Rule rule) {
        this(
                storage,
                instance,
                maxBytes,
                notifications,
                retention,
                rule,
                BrokerTiming.DEFAULT);
    }

    public DefaultBroker(
            StorageEngine storage,
            String instance,
            int maxBytes,
            boolean notifications,
            long retention,
            RippleAdmin.Rule rule,
            BrokerTiming timing) {
        this(storage, instance, maxBytes, notifications, retention, rule, timing, 0);
    }

    public DefaultBroker(
            StorageEngine storage,
            String instance,
            int maxBytes,
            boolean notifications,
            long retention,
            RippleAdmin.Rule rule,
            BrokerTiming timing,
            int maxInFlight) {
        if (maxInFlight < 0) {
            throw new IllegalArgumentException("Negative maxInFlight");
        }
        capacity = maxInFlight == 0 ? null : new Semaphore(maxInFlight, true);
        this.rule = Objects.requireNonNull(rule);
        this.storage = Objects.requireNonNull(storage);
        this.instance = Objects.requireNonNull(instance);
        this.timing = Objects.requireNonNull(timing);
        if (maxBytes <= 0 || retention < 0) {
            throw new IllegalArgumentException("Invalid broker limits");
        }
        this.maxBytes = maxBytes;
        this.notifications = notifications;
        this.retention = retention;
    }

    public AutoCloseable observe(RippleObserver observer) {
        return events.register(observer);
    }

    public StorageEngine storage() {
        return storage;
    }

    public RippleAdmin.Rule rule() {
        return rule;
    }

    public UUID send(Message message) {
        long start = System.nanoTime();
        try {
            message = RippleTrace.inherit(message);
            validateWrite(message);
            UUID id = storage.append(message);
            events.emit("APPEND", message, "", id, 0, start, null);
            return id;
        } catch (RuntimeException failure) {
            if (message != null) {
                events.emit("APPEND_ERROR", message, "", null, 0, start, failure);
            }
            throw failure;
        }
    }

    public List<UUID> sendBatch(List<Message> input) {
        List<Message> batch = input.stream().map(RippleTrace::inherit).toList();
        if (batch.isEmpty()) {
            throw new IllegalArgumentException("Empty batch");
        }
        long start = System.nanoTime();
        try {
            batch.forEach(this::validateWrite);
            List<UUID> ids = storage.appendBatch(batch);
            for (int i = 0; i < batch.size(); i++) {
                events.emit("APPEND", batch.get(i), "", ids.get(i), 0, start, null);
            }
            return ids;
        } catch (RuntimeException failure) {
            for (Message m : batch) {
                events.emit("APPEND_ERROR", m, "", null, 0, start, failure);
            }
            throw failure;
        }
    }

    void validateWrite(Message message) {
        checkWrite();
        if (message.payload().getBytes(StandardCharsets.UTF_8).length > maxBytes) {
            throw new IllegalArgumentException("Payload exceeds " + maxBytes + " bytes");
        }
    }

    void checkWrite() {
        if (rule == RippleAdmin.Rule.READ || rule == RippleAdmin.Rule.DENY) {
            throw new IllegalStateException("Broker write disabled");
        }
        if (closed) {
            throw new IllegalStateException("Broker closed");
        }
    }

    public Set<String> subscribedTopics() {
        Set<String> topics = new HashSet<>();
        clients.values().forEach(client -> topics.add(client.worker.topic()));
        return Set.copyOf(topics);
    }

    void reportCheck(MessageTransactions.Check check, String outcome, long start, Throwable error) {
        events.emit("CHECK_" + outcome, check.message(), "", check.transactionId(),
                check.attempt(), start, error);
    }

    public Set<String> getSubGroups() {
        HashSet<String> groups = new HashSet<String>();
        clients.values().forEach(client -> groups.add(client.group));
        return Set.copyOf(groups);
    }

    private void guarded(Runnable task) {
        try {
            task.run();
        } catch (RuntimeException error) {
            LOG.log(System.Logger.Level.WARNING, "Broker maintenance failed", error);
        }
    }

    @Override
    public synchronized void start() {
        if (closed) {
            throw new IllegalStateException("Broker closed");
        }
        if (started) {
            return;
        }
        timers = new ScheduledThreadPoolExecutor(2, new NamedThreadFactory("ripple-lease"));
        timers.setRemoveOnCancelPolicy(true);
        maintenance =
                Executors.newSingleThreadScheduledExecutor(
                        new NamedThreadFactory("ripple-maintenance"));
        long heartbeat = timing.heartbeat().toMillis();
        maintenance.scheduleWithFixedDelay(
                () -> clients.values().forEach(client -> guarded(client::renew)),
                heartbeat,
                heartbeat,
                TimeUnit.MILLISECONDS);
        if (retention > 0) {
            maintenance.scheduleWithFixedDelay(
                    () -> guarded(() -> storage.purge(Instant.now().minusSeconds(retention))),
                    1000,
                    timing.purgeInterval().toMillis(),
                    TimeUnit.MILLISECONDS);
        }
        started = true;
    }

    public String groupKey(String group, GroupType mode) {
        return Objects.requireNonNull(mode) == GroupType.BROADCASTING
                ? RippleAdmin.broadcast(group, instance)
                : group;
    }

    public synchronized Subscription subscribe(
            String topic,
            String group,
            GroupType mode,
            int threads,
            Duration lease,
            Duration delay,
            int retries,
            Consumer<StorageEngine.Delivery> handler) {
        return subscribe(
                topic, group, mode, threads, lease, RetryPolicy.fixed(delay), retries, handler);
    }

    public synchronized Subscription subscribe(
            String topic,
            String group,
            GroupType mode,
            int threads,
            Duration lease,
            RetryPolicy policy,
            int retries,
            Consumer<StorageEngine.Delivery> handler) {
        if (threads < 1 || group.isBlank() || topic.isBlank()) {
            throw new IllegalArgumentException("Invalid subscription");
        }
        if (rule == RippleAdmin.Rule.WRITE || rule == RippleAdmin.Rule.DENY) {
            throw new IllegalStateException("Broker read disabled");
        }
        start();
        String key = groupKey(group, mode);
        RippleWorker worker =
                new RippleWorker(
                        storage, topic, key, lease, policy, handler, retries, timers, events);
        storage.subscribe(topic, key);
        if (notifications && listener == null) {
            listener = storage.listen(() -> clients.values().forEach(Subscription::wake));
        }
        DefaultBroker.Subscription client = new Subscription(worker, threads);
        clients.put(client.id, client);
        try {
            guarded(client::renew);
            client.launch();
            return client;
        } catch (RuntimeException | Error failure) {
            client.close();
            throw failure;
        }
    }

    @Override
    public synchronized void stop() {
        if (!started) {
            return;
        }
        started = false;
        maintenance.shutdownNow();
        List<DefaultBroker.Subscription> active = List.copyOf(clients.values());
        active.forEach(Subscription::quiesce);
        long deadline = System.nanoTime() + timing.shutdownTimeout().toNanos();
        active.forEach(client -> client.drain(deadline));
        timers.shutdownNow();
        if (listener != null) {
            try {
                listener.close();
            } catch (Exception e) {
                LOG.log(System.Logger.Level.WARNING, "Notification shutdown failed", e);
            }
            listener = null;
        }
    }

    @Override
    public synchronized void close() {
        closed = true;
        stop();
    }

    public final class Subscription implements AutoCloseable {
        private final UUID id = UUID.randomUUID();
        private final RippleWorker worker;
        private final String group;
        private final ExecutorService pool;
        private final List<Semaphore> signals;
        private volatile boolean running = true;

        private Subscription(RippleWorker worker, int threads) {
            this.worker = worker;
            group = worker.group();
            pool =
                    Executors.newFixedThreadPool(
                            threads, new NamedThreadFactory(worker.topic() + "-" + group));
            signals =
                    IntStream.range(0, threads)
                            .mapToObj(i -> new Semaphore(0))
                            .toList();
        }

        public boolean isRunning() {
            return running;
        }

        private void launch() {
            for (Semaphore signal : signals) {
                pool.execute(() -> worker.run(signal, () -> running, timing.idlePoll(), capacity));
            }
        }

        private void renew() {
            storage.admin()
                    .heartbeat(
                            worker.topic(), group, instance.isBlank() ? id.toString() : instance);
        }

        private void wake() {
            signals.forEach(s -> {
                if (s.availablePermits() == 0) {
                    s.release();
                }
            });
        }

        private synchronized void quiesce() {
            if (!running) {
                return;
            }
            running = false;
            clients.remove(id);
            wake();
            pool.shutdown();
        }

        public void close() {
            quiesce();
            drain(System.nanoTime() + timing.shutdownTimeout().toNanos());
        }

        private void drain(long deadline) {
            try {
                if (!pool.awaitTermination(
                        Math.max(0, deadline - System.nanoTime()), TimeUnit.NANOSECONDS)) {
                    pool.shutdownNow();
                }
            } catch (InterruptedException e) {
                pool.shutdownNow();
                Thread.currentThread().interrupt();
            }
        }
    }
}
