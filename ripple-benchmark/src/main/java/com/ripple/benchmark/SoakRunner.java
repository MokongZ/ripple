package com.ripple.benchmark;

import com.ripple.DefaultBroker;
import com.ripple.Message;
import com.ripple.RippleTemplate;
import com.ripple.StorageEngine;
import com.ripple.api.GroupType;
import com.zaxxer.hikari.HikariDataSource;
import com.zaxxer.hikari.HikariPoolMXBean;

import java.lang.management.ManagementFactory;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.Statement;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Locale;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

final class SoakRunner {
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

        AtomicLong stdProduced = new AtomicLong();
        AtomicLong stdConsumed = new AtomicLong();
        AtomicLong ordProduced = new AtomicLong();
        AtomicLong ordConsumed = new AtomicLong();
        AtomicLong rpcCompleted = new AtomicLong();
        AtomicLong totalPurged = new AtomicLong();
        AtomicInteger injectedFailures = new AtomicInteger();
        AtomicBoolean running = new AtomicBoolean(true);

        List<Long> sendSamples = Collections.synchronizedList(new ArrayList<>());
        List<Long> rpcSamples = Collections.synchronizedList(new ArrayList<>());

        DefaultBroker.Subscription stdSub = broker.subscribe(
                stdTopic,
                "g0",
                GroupType.CLUSTER,
                Math.max(2, config.consumers()),
                Duration.ofSeconds(15),
                Duration.ofMillis(100),
                3,
                delivery -> stdConsumed.incrementAndGet());
        DefaultBroker.Subscription ordSub = broker.subscribe(
                ordTopic,
                "g0",
                GroupType.CLUSTER,
                Math.max(2, config.consumers()),
                Duration.ofSeconds(15),
                Duration.ofMillis(50),
                1,
                delivery -> {
                    if (delivery.message().payload().startsWith("fail:") && delivery.attempt() == 1) {
                        injectedFailures.incrementAndGet();
                        throw new IllegalStateException("Injected transient soak failure");
                    }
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
                        batch.add(new Message(stdTopic, payload));
                    }
                    long opStart = System.nanoTime();
                    template.sendBatch(batch);
                    sendSamples.add(System.nanoTime() - opStart);
                    stdProduced.addAndGet(batchSize);
                    Thread.sleep(20);
                }
                return null;
            });
            Future<Void> ordProducer = producers.submit(() -> {
                long seq = 0L;
                while (running.get() && System.currentTimeMillis() < deadlineMillis) {
                    long current = seq++;
                    String body = (current % 40 == 0) ? "fail:" + current : "ok:" + current;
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
                    rpcSamples.add(System.nanoTime() - opStart);
                    rpcCompleted.incrementAndGet();
                    Thread.sleep(25);
                }
                return null;
            });

            int sampleIndex = 0;
            while (System.currentTimeMillis() < deadlineMillis) {
                long remaining = deadlineMillis - System.currentTimeMillis();
                Thread.sleep(Math.min(intervalMillis, Math.max(50L, remaining)));
                redriveAll(ordTopic, "g0");
                int purged = storage.purge(Instant.now().minusSeconds(1));
                totalPurged.addAndGet(purged);
                logSample(++sampleIndex, startNanos, stdProduced.get() + ordProduced.get(),
                        stdConsumed.get() + ordConsumed.get(), rpcCompleted.get(), totalPurged.get(),
                        storage.pending(stdTopic, "g0", false) + storage.pending(ordTopic, "g0", false),
                        storage.pending(ordTopic, "g0", true));
            }
            running.set(false);
            stdProducer.get();
            ordProducer.get();
            rpcCaller.get();

            waitForDrain(stdTopic, ordTopic, rpcTopic, stdProduced.get(), ordProduced.get(),
                    stdConsumed, ordConsumed);
        } finally {
            running.set(false);
            producers.shutdownNow();
            stdSub.close();
            ordSub.close();
            rpcSub.close();
        }

        totalPurged.addAndGet(storage.purge(Instant.now().plusSeconds(1)));
        verifyConverged(stdTopic, ordTopic, rpcTopic);

        long elapsed = System.nanoTime() - startNanos;
        List<LatencyStats> stats = new ArrayList<>();
        stats.add(LatencyStats.of("soak-send-batch", stdProduced.get(), elapsed, toArray(sendSamples)));
        stats.add(LatencyStats.of("soak-rpc", rpcCompleted.get(), elapsed, toArray(rpcSamples)));
        stats.add(LatencyStats.of("soak-total-consumed",
                stdConsumed.get() + ordConsumed.get(), elapsed, new long[]{elapsed}));
        stats.add(LatencyStats.of("soak-total-purged", totalPurged.get(), elapsed, new long[]{elapsed}));
        return stats;
    }

    private void waitForDrain(
            String stdTopic,
            String ordTopic,
            String rpcTopic,
            long expectedStd,
            long expectedOrd,
            AtomicLong stdConsumed,
            AtomicLong ordConsumed) throws InterruptedException {
        long deadline = System.currentTimeMillis() + 30_000L;
        while (System.currentTimeMillis() < deadline) {
            redriveAll(ordTopic, "g0");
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

    private void redriveAll(String topic, String group) {
        List<UUID> dead = storage.deadLetters(topic, group, 100);
        for (UUID id : dead) {
            storage.redrive(id, group);
        }
    }

    private void verifyConverged(String stdTopic, String ordTopic, String rpcTopic) throws Exception {
        long pending = storage.pending(stdTopic, "g0", false)
                + storage.pending(ordTopic, "g0", false)
                + storage.pending(rpcTopic, "responder", false);
        long dead = storage.pending(stdTopic, "g0", true)
                + storage.pending(ordTopic, "g0", true)
                + storage.pending(rpcTopic, "responder", true);
        if (pending != 0 || dead != 0) {
            throw new IllegalStateException("Soak left residual deliveries: pending=" + pending + " dead=" + dead);
        }
        if (dataSource != null) {
            HikariPoolMXBean pool = dataSource.getHikariPoolMXBean();
            if (pool != null && (pool.getActiveConnections() > 1 || pool.getThreadsAwaitingConnection() > 0)) {
                throw new IllegalStateException("HikariCP connection leak suspected: active="
                        + pool.getActiveConnections() + " awaiting=" + pool.getThreadsAwaitingConnection());
            }
            verifyJdbcTablesEmpty();
        }
    }

    private void verifyJdbcTablesEmpty() throws Exception {
        String[] tables = "postgresql".equals(config.storage())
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
                "SOAK[%d] t=%.1fs produced=%d consumed=%d rpc=%d purged=%d pending=%d dead=%d heap=%dMB threads=%d%s%n",
                index, elapsedSec, produced, consumed, rpc, purged, pending, dead, heapMb, threads, poolInfo);
    }

    private static long[] toArray(List<Long> values) {
        long[] array = new long[values.size()];
        for (int i = 0; i < values.size(); i++) {
            array[i] = values.get(i);
        }
        return array;
    }
}
