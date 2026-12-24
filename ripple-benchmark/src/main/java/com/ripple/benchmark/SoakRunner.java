package com.ripple.benchmark;

import com.ripple.DefaultBroker;
import com.ripple.Message;
import com.ripple.RippleTemplate;
import com.ripple.StorageEngine;
import com.ripple.api.GroupType;
import com.ripple.api.util.StringPool;
import com.zaxxer.hikari.HikariDataSource;
import com.zaxxer.hikari.HikariPoolMXBean;

import java.lang.management.ManagementFactory;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.Statement;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

final class SoakRunner {
    private static final int MAX_SAMPLES = 100_000;
    private final BenchmarkConfig config;
    private final DefaultBroker broker;
    private final RippleTemplate template;
    private final StorageEngine storage;
    private final HikariDataSource dataSource;

    SoakRunner(
            BenchmarkConfig config,
            DefaultBroker broker,
            RippleTemplate template,
            StorageEngine storage,
            HikariDataSource dataSource) {
        this.config = config;
        this.broker = broker;
        this.template = template;
        this.storage = storage;
        this.dataSource = dataSource;
    }

    List<LatencyStats> run(String payload) throws Exception {
        String suffix = UUID.randomUUID().toString().substring(0, 8);
        String stdTopic = "soak-std-" + suffix;
        String ordTopic = "soak-ord-" + suffix;
        String rpcTopic = "soak-rpc-" + suffix;
        int keyCount = Math.max(4, config.keys());

        DeliveryAudit ordinary = new DeliveryAudit(0);
        DeliveryAudit ordered = new DeliveryAudit(keyCount);
        AtomicLong stdProduced = new AtomicLong();
        AtomicLong stdConsumed = new AtomicLong();
        AtomicLong ordProduced = new AtomicLong();
        AtomicLong ordConsumed = new AtomicLong();
        AtomicLong rpcCompleted = new AtomicLong();
        AtomicLong totalPurged = new AtomicLong();
        AtomicLong totalRedriven = new AtomicLong();
        AtomicBoolean running = new AtomicBoolean(true);
        Set<UUID> redrivenIds = ConcurrentHashMap.newKeySet();

        SampleRing sendSamples = new SampleRing(MAX_SAMPLES);
        SampleRing rpcSamples = new SampleRing(MAX_SAMPLES);

        DefaultBroker.Subscription stdSub = broker.subscribe(
                stdTopic,
                "g0",
                GroupType.CLUSTER,
                Math.max(2, config.consumers()),
                Duration.ofSeconds(15),
                Duration.ofMillis(100),
                3,
                delivery -> {
                    String body = delivery.message().payload();
                    ordinary.accept(Long.parseLong(body.substring(0, body.indexOf(':'))), null);
                    stdConsumed.incrementAndGet();
                });
        DefaultBroker.Subscription ordSub = broker.subscribe(
                ordTopic,
                "g0",
                GroupType.CLUSTER,
                Math.max(2, config.consumers()),
                Duration.ofSeconds(15),
                Duration.ofMillis(50),
                1,
                delivery -> {
                    String body = delivery.message().payload();
                    if (body.startsWith("dead:") && !redrivenIds.remove(delivery.id())) {
                        throw new IllegalStateException("Injected DLQ soak failure");
                    }
                    if (body.startsWith("fail:") && delivery.attempt() == 1) {
                        throw new IllegalStateException("Injected transient soak failure");
                    }
                    ordered.accept(Long.parseLong(body.substring(body.indexOf(':') + 1)),
                            delivery.message().orderKey());
                    ordConsumed.incrementAndGet();
                });
        DefaultBroker.Subscription rpcSub = broker.subscribe(
                rpcTopic,
                "responder",
                GroupType.CLUSTER,
                2,
                Duration.ofSeconds(15),
                Duration.ofMillis(100),
                2,
                delivery -> template.reply(delivery, "pong"));

        long startNanos = System.nanoTime();
        long deadlineMillis = System.currentTimeMillis() + Math.max(1, config.soakSeconds()) * 1000L;
        int intervalMillis = Math.max(1, config.soakIntervalSeconds()) * 1000;
        ExecutorService producers = Executors.newFixedThreadPool(3);
        try {
            Future<Void> stdProducer = producers.submit(() -> {
                int batchSize = Math.max(1, Math.min(16, config.batchSize()));
                while (running.get() && System.currentTimeMillis() < deadlineMillis) {
                    List<Message> batch = new ArrayList<>(batchSize);
                    for (int i = 0; i < batchSize; i++) {
                        batch.add(new Message(stdTopic, (stdProduced.get() + i) + ":" + payload));
                    }
                    long opStart = System.nanoTime();
                    template.sendBatch(batch);
                    sendSamples.record(System.nanoTime() - opStart);
                    stdProduced.addAndGet(batchSize);
                    Thread.sleep(20);
                }
                return null;
            });
            Future<Void> ordProducer = producers.submit(() -> {
                long seq = 0L;
                while (running.get() && System.currentTimeMillis() < deadlineMillis) {
                    long current = seq++;
                    String body;
                    if (current % 60 == 0) {
                        body = "dead:" + current;
                    } else if (current % 30 == 0) {
                        body = "fail:" + current;
                    } else {
                        body = "ok:" + current;
                    }
                    template.send(new Message(ordTopic, body).ordered("k" + (current % keyCount)));
                    ordProduced.incrementAndGet();
                    Thread.sleep(10);
                }
                return null;
            });
            Future<Void> rpcCaller = producers.submit(() -> {
                while (running.get() && System.currentTimeMillis() < deadlineMillis) {
                    long opStart = System.nanoTime();
                    String reply = template.request(new Message(rpcTopic, "ping"), Duration.ofSeconds(5));
                    if (!"pong".equals(reply)) {
                        throw new IllegalStateException("Unexpected soak reply: " + reply);
                    }
                    rpcSamples.record(System.nanoTime() - opStart);
                    rpcCompleted.incrementAndGet();
                    Thread.sleep(25);
                }
                return null;
            });

            int sampleIndex = 0;
            while (System.currentTimeMillis() < deadlineMillis) {
                long remaining = deadlineMillis - System.currentTimeMillis();
                Thread.sleep(Math.min(intervalMillis, Math.max(50L, remaining)));
                totalRedriven.addAndGet(redriveAll(ordTopic, "g0", redrivenIds));
                int purged = config.purge() ? storage.purge(Instant.now().minusSeconds(1)) : 0;
                totalPurged.addAndGet(purged);
                logSample(++sampleIndex, startNanos, stdProduced.get() + ordProduced.get(),
                        stdConsumed.get() + ordConsumed.get(), rpcCompleted.get(),
                        totalRedriven.get(), totalPurged.get(),
                        storage.pending(stdTopic, "g0", false) + storage.pending(ordTopic, "g0", false),
                        storage.pending(ordTopic, "g0", true));
            }
            running.set(false);
            stdProducer.get(30, TimeUnit.SECONDS);
            ordProducer.get(30, TimeUnit.SECONDS);
            rpcCaller.get(30, TimeUnit.SECONDS);

            waitForDrain(stdTopic, ordTopic, rpcTopic, stdProduced.get(), ordProduced.get(),
                    stdConsumed, ordConsumed, redrivenIds, totalRedriven);
        } finally {
            running.set(false);
            producers.shutdownNow();
            stdSub.close();
            ordSub.close();
            rpcSub.close();
        }

        ordinary.verify(stdProduced.get());
        ordered.verify(ordProduced.get());
        if (config.purge()) {
            totalPurged.addAndGet(storage.purge(Instant.now().plusSeconds(1)));
        }
        verifyConverged(stdTopic, ordTopic, rpcTopic, totalRedriven.get());

        long elapsed = System.nanoTime() - startNanos;
        List<LatencyStats> stats = new ArrayList<>();
        stats.add(LatencyStats.of("soak-send-batch", stdProduced.get(), elapsed, sendSamples.snapshot()));
        stats.add(LatencyStats.of("soak-rpc", rpcCompleted.get(), elapsed, rpcSamples.snapshot()));
        stats.add(LatencyStats.of("soak-total-consumed",
                stdConsumed.get() + ordConsumed.get(), elapsed, new long[]{elapsed}));
        stats.add(LatencyStats.of("soak-total-purged", totalPurged.get(), elapsed, new long[]{elapsed}));
        stats.add(LatencyStats.of("soak-dlq-redriven", totalRedriven.get(), elapsed, new long[]{elapsed}));
        return stats;
    }

    private void waitForDrain(
            String stdTopic,
            String ordTopic,
            String rpcTopic,
            long expectedStd,
            long expectedOrd,
            AtomicLong stdConsumed,
            AtomicLong ordConsumed,
            Set<UUID> redrivenIds,
            AtomicLong totalRedriven) throws InterruptedException {
        long deadline = System.currentTimeMillis() + 30_000L;
        while (System.currentTimeMillis() < deadline) {
            totalRedriven.addAndGet(redriveAll(ordTopic, "g0", redrivenIds));
            long pending = storage.pending(stdTopic, "g0", false)
                    + storage.pending(ordTopic, "g0", false)
                    + storage.pending(rpcTopic, "responder", false);
            long dead = storage.pending(stdTopic, "g0", true)
                    + storage.pending(ordTopic, "g0", true)
                    + storage.pending(rpcTopic, "responder", true);
            if (pending == 0 && dead == 0
                    && stdConsumed.get() >= expectedStd
                    && ordConsumed.get() >= expectedOrd) {
                return;
            }
            Thread.sleep(50);
        }
        throw new IllegalStateException("Soak drain timed out: std=" + stdConsumed.get() + "/" + expectedStd
                + " ord=" + ordConsumed.get() + "/" + expectedOrd);
    }

    private int redriveAll(String topic, String group, Set<UUID> redrivenIds) {
        List<UUID> dead = storage.deadLetters(topic, group, 100);
        int count = 0;
        for (UUID id : dead) {
            redrivenIds.add(id);
            if (storage.redrive(id, group)) {
                count++;
            } else {
                redrivenIds.remove(id);
            }
        }
        return count;
    }

    private void verifyConverged(String stdTopic, String ordTopic, String rpcTopic, long redriven) throws Exception {
        if (redriven < 1L) {
            throw new IllegalStateException("Expected at least one DLQ redrive during soak");
        }
        long pending = storage.pending(stdTopic, "g0", false)
                + storage.pending(ordTopic, "g0", false)
                + storage.pending(rpcTopic, "responder", false);
        long dead = storage.pending(stdTopic, "g0", true)
                + storage.pending(ordTopic, "g0", true)
                + storage.pending(rpcTopic, "responder", true);
        if (pending != 0 || dead != 0) {
            throw new IllegalStateException("Soak left residual deliveries: pending=" + pending + " dead=" + dead);
        }
        if (config.purge() && dataSource != null) {
            verifyJdbcTablesEmpty();
        }
    }

    private void verifyJdbcTablesEmpty() throws Exception {
        String[] tables = StringPool.STORAGE_POSTGRESQL.equals(config.storage())
                ? new String[]{"ripple.message", "ripple.delivery", "ripple.events",
                        "ripple.consumer_dedup", "ripple.replies"}
                : new String[]{"ripple_history", "ripple_queue", "ripple_events",
                        "ripple_consumer_dedup", "ripple_replies"};
        try (Connection c = dataSource.getConnection();
             Statement s = c.createStatement()) {
            for (String table : tables) {
                try (ResultSet rows = s.executeQuery("SELECT count(*) FROM " + table)) {
                    rows.next();
                    long count = rows.getLong(1);
                    if (count != 0L) {
                        throw new IllegalStateException("Expected 0 rows in " + table + " after purge, got " + count);
                    }
                }
            }
        }
    }

    private void logSample(
            int index,
            long startNanos,
            long produced,
            long consumed,
            long rpc,
            long redriven,
            long purged,
            long pending,
            long dead) {
        Runtime runtime = Runtime.getRuntime();
        long heapMb = (runtime.totalMemory() - runtime.freeMemory()) / (1024L * 1024L);
        int threads = ManagementFactory.getThreadMXBean().getThreadCount();
        String poolInfo = "";
        if (dataSource != null && dataSource.getHikariPoolMXBean() != null) {
            HikariPoolMXBean pool = dataSource.getHikariPoolMXBean();
            poolInfo = " pool=" + pool.getActiveConnections() + "/" + pool.getTotalConnections()
                    + "(wait=" + pool.getThreadsAwaitingConnection() + ")";
        }
        double elapsedSec = (System.nanoTime() - startNanos) / 1_000_000_000.0;
        System.out.printf(
                Locale.ROOT,
                "SOAK[%d] t=%.1fs produced=%d consumed=%d rpc=%d redriven=%d purged=%d pending=%d dead=%d heap=%dMB threads=%d%s%n",
                index, elapsedSec, produced, consumed, rpc, redriven, purged, pending, dead, heapMb, threads, poolInfo);
    }

    private static final class SampleRing {
        private final long[] ring;
        private int cursor;
        private int size;

        SampleRing(int capacity) {
            this.ring = new long[capacity];
        }

        synchronized void record(long value) {
            ring[cursor] = value;
            cursor = (cursor + 1) % ring.length;
            if (size < ring.length) {
                size++;
            }
        }

        synchronized long[] snapshot() {
            return Arrays.copyOf(ring, size);
        }
    }
}
