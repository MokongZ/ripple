package com.ripple.benchmark;

import com.ripple.BrokerTiming;
import com.ripple.DefaultBroker;
import com.ripple.FlowPolicy;
import com.ripple.Message;
import com.ripple.RippleAdmin;
import com.ripple.RippleConsumer;
import com.ripple.RippleTemplate;
import com.ripple.SendPolicy;
import com.ripple.StorageEngine;
import com.ripple.StorageEngine.Delivery;
import com.ripple.StorageProvider;
import com.ripple.api.GroupType;
import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import com.zaxxer.hikari.HikariPoolMXBean;

import java.lang.management.ManagementFactory;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.sql.Connection;
import java.sql.Statement;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ExecutorCompletionService;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicInteger;

public final class RippleBenchmark {
    private final BenchmarkConfig config;

    public RippleBenchmark(BenchmarkConfig config) {
        this.config = config;
    }

    public static void main(String[] args) throws Exception {
        BenchmarkConfig config = BenchmarkConfig.parse(args);
        List<LatencyStats> results = new RippleBenchmark(config).run();
        System.out.println("=== RippleMQ Benchmark Summary ===");
        for (LatencyStats stats : results) {
            System.out.println(stats.format());
        }
    }

    public List<LatencyStats> run() throws Exception {
        int baselineThreads = ManagementFactory.getThreadMXBean().getThreadCount();
        if ("file".equals(config.storage())) {
            Files.createFile(Paths.get(config.file()));
        }
        try (HikariDataSource dataSource = openDataSource()) {
            if (dataSource != null && config.purge()) {
                try (Connection connection = dataSource.getConnection();
                     Statement check = connection.createStatement()) {
                    check.executeQuery("SELECT id FROM ripple_benchmark_disposable WHERE 1=0").close();
                }
            }
            StorageEngine storage = openStorage(dataSource);
            try (AutoCloseable resource = storage instanceof AutoCloseable ? (AutoCloseable) storage : null) {
                if (!storage.admin().topics().isEmpty()) {
                    throw new IllegalStateException("Benchmark requires an empty dedicated database");
                }
                return execute(storage, dataSource);
            }
        } finally {
            if ("soak".equals(config.mode())) {
                verifyNoThreadLeak(baselineThreads);
            }
        }
    }

    private List<LatencyStats> execute(StorageEngine storage, HikariDataSource dataSource) throws Exception {
        FlowPolicy flow = config.maxBacklog() > 0
                ? new FlowPolicy(0, 0, 0, 0, config.maxBacklog(), 0, 5000,
                        Collections.emptyMap(), Collections.emptyMap(), Collections.emptyMap())
                : FlowPolicy.UNLIMITED;
        DefaultBroker broker = new DefaultBroker(
                storage,
                "bench-" + UUID.randomUUID().toString().substring(0, 8),
                4 * 1024 * 1024,
                config.notifications(),
                0L,
                RippleAdmin.Rule.FULL,
                BrokerTiming.DEFAULT,
                0,
                SendPolicy.DEFAULT,
                flow);
        broker.start();
        List<LatencyStats> results = new ArrayList<>();
        try {
            RippleTemplate template = new RippleTemplate(broker);
            String payload = repeat('x', Math.max(1, config.payloadBytes()));
            String mode = config.mode();
            if ("all".equals(mode) || "throughput".equals(mode)) {
                results.addAll(runThroughput(template, payload));
            }
            if ("all".equals(mode) || "backlog".equals(mode)) {
                results.addAll(runBacklog(template, storage, payload));
            }
            if ("all".equals(mode) || "request-reply".equals(mode)) {
                results.add(runRequestReply(broker, template, payload));
            }
            if ("soak".equals(mode)) {
                results.addAll(new SoakRunner(config, broker, template, storage, dataSource).run(payload));
            }
            reportPool(dataSource);
            return Collections.unmodifiableList(new ArrayList<>(results));
        } finally {
            broker.close();
            if ("soak".equals(config.mode()) && dataSource != null) {
                verifyNoConnectionLeak(dataSource);
            }
        }
    }

    private HikariDataSource openDataSource() {
        if ("file".equals(config.storage())) {
            return null;
        }
        HikariConfig hikari = new HikariConfig();
        hikari.setJdbcUrl(config.url());
        hikari.setUsername(config.user());
        hikari.setPassword(config.password());
        hikari.setMaximumPoolSize(config.poolSize());
        hikari.setPoolName("ripple-bench");
        return new HikariDataSource(hikari);
    }

    private StorageEngine openStorage(HikariDataSource dataSource) {
        StorageProvider provider = StorageProvider.select(config.storage());
        Path file = "file".equals(config.storage()) ? Paths.get(config.file()) : null;
        return provider.open(() -> dataSource, file);
    }

    private List<LatencyStats> runThroughput(RippleTemplate template, String payload) throws Exception {
        String topic = "bench-tp-" + UUID.randomUUID().toString().substring(0, 8);
        List<String> groups = provisionGroups(template.storage(), topic);
        // Warmup
        if (config.warmup() > 0) {
            sendSingle(template, topic, payload, config.warmup(), 1);
            drainGroups(template, topic, groups, config.warmup(), config.claimBatch(), 1);
        }
        List<LatencyStats> stats = new ArrayList<>();
        stats.add(sendSingle(template, topic, payload, config.messages(), config.producers()));
        stats.add(drainGroups(template, topic, groups, config.messages(), 1, config.consumers()));
        stats.add(sendBatched(template, topic, payload, config.messages(), config.batchSize(), config.producers()));
        stats.add(drainGroups(template, topic, groups, config.messages(), config.claimBatch(), config.consumers()));
        if (config.purge()) {
            stats.add(measurePurge(template.storage(), "throughput-purge"));
        }
        return stats;
    }

    private List<LatencyStats> runBacklog(RippleTemplate template, StorageEngine storage, String payload)
            throws Exception {
        String topic = "bench-bl-" + UUID.randomUUID().toString().substring(0, 8);
        List<String> groups = provisionGroups(storage, topic);
        List<LatencyStats> stats = new ArrayList<>();
        stats.add(sendBatched(template, topic, payload, config.messages(), config.batchSize(), config.producers()));
        stats.add(measureBacklogQuery(storage, topic, 20));
        stats.add(drainGroups(template, topic, groups, config.messages(), config.claimBatch(), config.consumers()));
        if (config.purge()) {
            stats.add(measurePurge(storage, "backlog-purge"));
        }
        return stats;
    }

    private LatencyStats runRequestReply(DefaultBroker broker, RippleTemplate template, String payload)
            throws Exception {
        String topic = "bench-rr-" + UUID.randomUUID().toString().substring(0, 8);
        String group = "responder";
        AutoCloseable subscription = broker.subscribe(
                topic,
                group,
                GroupType.CLUSTER,
                Math.max(1, config.consumers()),
                Duration.ofSeconds(30),
                Duration.ofMillis(200),
                3,
                delivery -> template.reply(delivery, "ok:" + delivery.message().payload().length()));
        try {
            int warmup = Math.min(20, Math.max(1, config.requests() / 5));
            for (int i = 0; i < warmup; i++) {
                template.request(new Message(topic, payload), Duration.ofSeconds(5));
            }
            int total = config.requests();
            long[] samples = new long[total];
            long start = System.nanoTime();
            for (int i = 0; i < total; i++) {
                long opStart = System.nanoTime();
                template.request(new Message(topic, payload), Duration.ofSeconds(5));
                samples[i] = System.nanoTime() - opStart;
            }
            return LatencyStats.of("request-reply", total, System.nanoTime() - start, samples);
        } finally {
            subscription.close();
        }
    }

    private List<String> provisionGroups(StorageEngine storage, String topic) {
        List<String> groups = new ArrayList<>();
        for (int i = 0; i < config.groups(); i++) {
            String group = "g" + i;
            storage.provision(topic, group);
            groups.add(group);
        }
        return groups;
    }

    private Message createMessage(String topic, String payload, int index) {
        Message message = new Message(topic, payload);
        if (config.keys() > 0) {
            return message.ordered("k" + (index % config.keys()));
        }
        return message;
    }

    private LatencyStats sendSingle(
            RippleTemplate template, String topic, String payload, int total, int threads) throws Exception {
        AtomicInteger cursor = new AtomicInteger();
        List<Long> samples = Collections.synchronizedList(new ArrayList<>(total));
        long start = System.nanoTime();
        runParallel(threads, () -> {
            while (true) {
                if (Thread.interrupted()) {
                    throw new InterruptedException();
                }
                int index = cursor.getAndIncrement();
                if (index >= total) {
                    return null;
                }
                long opStart = System.nanoTime();
                template.send(createMessage(topic, payload, index));
                samples.add(System.nanoTime() - opStart);
            }
        });
        return LatencyStats.of("send-single", total, System.nanoTime() - start, toArray(samples));
    }

    private LatencyStats sendBatched(
            RippleTemplate template, String topic, String payload, int total, int batchSize, int threads)
            throws Exception {
        AtomicInteger cursor = new AtomicInteger();
        List<Long> samples = Collections.synchronizedList(new ArrayList<>((total / batchSize) + 1));
        long start = System.nanoTime();
        runParallel(threads, () -> {
            while (true) {
                if (Thread.interrupted()) {
                    throw new InterruptedException();
                }
                int offset = cursor.getAndAdd(batchSize);
                if (offset >= total) {
                    return null;
                }
                int count = Math.min(batchSize, total - offset);
                List<Message> batch = new ArrayList<>(count);
                for (int i = 0; i < count; i++) {
                    batch.add(createMessage(topic, payload, offset + i));
                }
                long opStart = System.nanoTime();
                template.sendBatch(batch);
                samples.add(System.nanoTime() - opStart);
            }
        });
        return LatencyStats.of("send-batch(" + batchSize + ")", total, System.nanoTime() - start, toArray(samples));
    }

    private LatencyStats drainGroups(
            RippleTemplate template, String topic, List<String> groups, int perGroup, int claimBatch, int threads)
            throws Exception {
        int totalExpected = Math.multiplyExact(perGroup, groups.size());
        AtomicLong progress = new AtomicLong(System.nanoTime());
        AtomicInteger consumed = new AtomicInteger();
        List<Long> samples = Collections.synchronizedList(new ArrayList<>(totalExpected));
        long start = System.nanoTime();
        runParallel(threads * groups.size(), index -> {
            String group = groups.get(index % groups.size());
            RippleConsumer consumer = template.consumer(topic, group);
            while (consumed.get() < totalExpected) {
                if (Thread.interrupted()) {
                    throw new InterruptedException();
                }
                if (System.nanoTime() - progress.get() > TimeUnit.SECONDS.toNanos(60)) {
                    throw new TimeoutException("No ACK for 60s: " + consumed.get() + "/" + totalExpected);
                }
                long opStart = System.nanoTime();
                List<Delivery> deliveries = consumer.receive(claimBatch, Duration.ofSeconds(30));
                if (deliveries.isEmpty()) {
                    if (consumed.get() >= totalExpected) {
                        break;
                    }
                    Thread.sleep(2);
                    continue;
                }
                for (Delivery delivery : deliveries) {
                    if (consumer.ack(delivery)) {
                        consumed.incrementAndGet();
                        progress.set(System.nanoTime());
                    }
                }
                samples.add(System.nanoTime() - opStart);
            }
            return null;
        });
        String name = claimBatch == 1 ? "consume-single" : "consume-batch(" + claimBatch + ")";
        return LatencyStats.of(name, consumed.get(), System.nanoTime() - start, toArray(samples));
    }

    private LatencyStats measureBacklogQuery(StorageEngine storage, String topic, int iterations) {
        long[] samples = new long[iterations];
        long start = System.nanoTime();
        for (int i = 0; i < iterations; i++) {
            long opStart = System.nanoTime();
            storage.admin().groups(topic);
            samples[i] = System.nanoTime() - opStart;
        }
        return LatencyStats.of("admin-groups-query", iterations, System.nanoTime() - start, samples);
    }

    private LatencyStats measurePurge(StorageEngine storage, String name) {
        long start = System.nanoTime();
        int removed = storage.purge(Instant.now().plusSeconds(1));
        long elapsed = System.nanoTime() - start;
        return LatencyStats.of(name, removed, elapsed, new long[]{elapsed});
    }

    private static void verifyNoConnectionLeak(HikariDataSource dataSource) throws InterruptedException {
        HikariPoolMXBean pool = dataSource.getHikariPoolMXBean();
        if (pool == null) {
            return;
        }
        long deadline = System.currentTimeMillis() + 3_000L;
        while ((pool.getActiveConnections() > 0 || pool.getThreadsAwaitingConnection() > 0)
                && System.currentTimeMillis() < deadline) {
            Thread.sleep(50);
        }
        if (pool.getActiveConnections() != 0 || pool.getThreadsAwaitingConnection() != 0) {
            throw new IllegalStateException("HikariCP connection leak after broker close: active="
                    + pool.getActiveConnections() + " awaiting=" + pool.getThreadsAwaitingConnection());
        }
    }

    private static void verifyNoThreadLeak(int baselineThreads) throws InterruptedException {
        long deadline = System.currentTimeMillis() + 3_000L;
        int current = ManagementFactory.getThreadMXBean().getThreadCount();
        while (current > baselineThreads + 4 && System.currentTimeMillis() < deadline) {
            Thread.sleep(100);
            current = ManagementFactory.getThreadMXBean().getThreadCount();
        }
        if (current > baselineThreads + 4) {
            throw new IllegalStateException("Possible thread leak after close: baseline="
                    + baselineThreads + " current=" + current);
        }
    }

    private void reportPool(HikariDataSource dataSource) {
        if (dataSource == null) {
            return;
        }
        HikariPoolMXBean pool = dataSource.getHikariPoolMXBean();
        if (pool != null) {
            System.out.println("HikariPool[" + dataSource.getPoolName() + "] total="
                    + pool.getTotalConnections() + " active=" + pool.getActiveConnections()
                    + " idle=" + pool.getIdleConnections() + " awaiting=" + pool.getThreadsAwaitingConnection());
        }
    }

    private void runParallel(int threads, Callable<Void> task) throws Exception {
        runParallel(threads, ignored -> task.call());
    }

    private void runParallel(int threads, IndexedTask task) throws Exception {
        parallel(threads, task, Duration.ofMinutes(30));
    }

    static void parallel(int threads, IndexedTask task, Duration timeout) throws Exception {
        ExecutorService executor = Executors.newFixedThreadPool(threads);
        ExecutorCompletionService<Void> completed = new ExecutorCompletionService<>(executor);
        long deadline = System.nanoTime() + timeout.toNanos();
        try {
            for (int i = 0; i < threads; i++) {
                int index = i;
                completed.submit(() -> task.run(index));
            }
            for (int i = 0; i < threads; i++) {
                Future<Void> future = completed.poll(deadline - System.nanoTime(), TimeUnit.NANOSECONDS);
                if (future == null) {
                    throw new TimeoutException("Benchmark phase exceeded " + timeout);
                }
                future.get();
            }
        } finally {
            executor.shutdownNow();
            if (!executor.awaitTermination(5, TimeUnit.SECONDS)) {
                System.err.println("Benchmark workers still blocked after cancellation");
            }
        }
    }

    private static long[] toArray(List<Long> values) {
        long[] array = new long[values.size()];
        for (int i = 0; i < values.size(); i++) {
            array[i] = values.get(i);
        }
        return array;
    }

    private static String repeat(char ch, int count) {
        char[] chars = new char[count];
        Arrays.fill(chars, ch);
        return new String(chars);
    }

    interface IndexedTask {
        Void run(int index) throws Exception;
    }
}
