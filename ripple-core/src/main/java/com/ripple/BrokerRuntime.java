package com.ripple;

import com.ripple.api.util.NamedThreadFactory;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.logging.Level;
import java.util.logging.Logger;

/** Lifecycle calls are serialized by DefaultBroker. Subscription handles may close independently. */
final class BrokerRuntime {
    private static final Logger LOG = Logger.getLogger(BrokerRuntime.class.getName());
    private final FlowControl flow;
    private final StorageEngine storage;
    private final String instance;
    private final boolean notifications;
    private final long retention;
    private final BrokerTiming timing;
    private final Semaphore capacity;
    private final Map<UUID, Subscription> clients = new ConcurrentHashMap<>();
    private ScheduledThreadPoolExecutor timers;
    private ScheduledExecutorService maintenance;
    private AutoCloseable listener;
    private boolean started;

    BrokerRuntime(
            StorageEngine storage,
            String instance,
            boolean notifications,
            long retention,
            BrokerTiming timing,
            int maxInFlight,
            FlowControl flow) {
        this.flow = flow;
        this.storage = storage;
        this.instance = instance;
        this.notifications = notifications;
        this.retention = retention;
        this.timing = timing;
        capacity = maxInFlight == 0 ? null : new Semaphore(maxInFlight, true);
    }

    Set<String> subscribedTopics() {
        Set<String> topics = new HashSet<>();
        clients.values().forEach(client -> topics.add(client.worker.topic()));
        return Collections.unmodifiableSet(topics);
    }

    Set<String> getSubGroups() {
        HashSet<String> groups = new HashSet<String>();
        clients.values().forEach(client -> groups.add(client.group));
        return Collections.unmodifiableSet(groups);
    }

    private void guarded(Runnable task) {
        try {
            task.run();
        } catch (RuntimeException error) {
            LOG.log(Level.WARNING, "Broker maintenance failed", error);
        }
    }

    void start() {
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

    ScheduledExecutorService timers() {
        return timers;
    }

    int resize(String topic, String group, int threads) {
        SubscriptionPool.validate(threads);
        int changed = 0;
        for (Subscription client : clients.values()) {
            if (client.worker.topic().equals(topic) && client.worker.group().equals(group)
                    && client.pool.resize(threads)) {
                changed++;
            }
        }
        return changed;
    }

    Subscription attach(RippleWorker worker, int threads) {
        String contract = worker.handler() instanceof DeliveryHandler
                ? ((DeliveryHandler) worker.handler()).subscriptionContract()
                : "";
        storage.subscribe(worker.topic(), worker.group(), contract);
        if (notifications && listener == null) {
            listener = storage.listen(() -> clients.values().forEach(Subscription::wake));
        }
        Subscription client = new Subscription(worker, threads);
        clients.put(client.id, client);
        try {
            guarded(client::renew);
            client.pool.launch();
            return client;
        } catch (RuntimeException | Error failure) {
            client.close();
            throw failure;
        }
    }

    void stop() {
        if (!started) {
            return;
        }
        started = false;
        maintenance.shutdownNow();
        List<Subscription> active = Collections.unmodifiableList(new ArrayList<>(clients.values()));
        active.forEach(Subscription::quiesce);
        long deadline = System.nanoTime() + timing.shutdownTimeout().toNanos();
        active.forEach(client -> client.pool.drain(deadline));
        timers.shutdownNow();
        if (listener != null) {
            try {
                listener.close();
            } catch (Exception e) {
                LOG.log(Level.WARNING, "Notification shutdown failed", e);
            }
            listener = null;
        }
    }

    final class Subscription implements AutoCloseable {
        private final UUID id = UUID.randomUUID();
        private final RippleWorker worker;
        private final String group;
        final SubscriptionPool pool;

        private Subscription(RippleWorker worker, int threads) {
            this.worker = worker;
            group = worker.group();
            pool = new SubscriptionPool(worker, threads, timing, capacity, flow);
        }

        boolean isRunning() {
            return pool.isRunning();
        }

        private void renew() {
            storage.admin()
                    .heartbeat(
                            worker.topic(),
                            group,
                            instance == null || RippleStrings.isBlank(instance) ? id.toString() : instance);
        }

        private void wake() {
            pool.wake();
        }

        private synchronized void quiesce() {
            pool.quiesce();
            clients.remove(id);
        }

        public void close() {
            quiesce();
            pool.drain(System.nanoTime() + timing.shutdownTimeout().toNanos());
        }
    }
}
