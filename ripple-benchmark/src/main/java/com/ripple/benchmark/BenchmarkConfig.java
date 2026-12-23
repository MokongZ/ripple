package com.ripple.benchmark;

import com.ripple.RippleStrings;

import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;

public final class BenchmarkConfig {
    private final String storage;
    private final String url;
    private final String user;
    private final String password;
    private final String file;
    private final String mode;
    private final int warmup;
    private final int messages;
    private final int batchSize;
    private final int claimBatch;
    private final int producers;
    private final int consumers;
    private final int groups;
    private final int keys;
    private final int payloadBytes;
    private final int poolSize;
    private final long maxBacklog;
    private final int requests;
    private final boolean notifications;
    private final boolean purge;
    private final int soakSeconds;
    private final int soakIntervalSeconds;

    public BenchmarkConfig(
            String storage,
            String url,
            String user,
            String password,
            String file,
            String mode,
            int warmup,
            int messages,
            int batchSize,
            int claimBatch,
            int producers,
            int consumers,
            int groups,
            int keys,
            int payloadBytes,
            int poolSize,
            long maxBacklog,
            int requests,
            boolean notifications,
            boolean purge,
            int soakSeconds,
            int soakIntervalSeconds) {
        this.storage = storage;
        this.url = url;
        this.user = user;
        this.password = password;
        this.file = file;
        this.mode = mode;
        this.warmup = warmup;
        this.messages = messages;
        this.batchSize = batchSize;
        this.claimBatch = claimBatch;
        this.producers = producers;
        this.consumers = consumers;
        this.groups = groups;
        this.keys = keys;
        this.payloadBytes = payloadBytes;
        this.poolSize = poolSize;
        this.maxBacklog = maxBacklog;
        this.requests = requests;
        this.notifications = notifications;
        this.purge = purge;
        this.soakSeconds = soakSeconds;
        this.soakIntervalSeconds = soakIntervalSeconds;
    }

    public String storage() {
        return storage;
    }

    public String url() {
        return url;
    }

    public String user() {
        return user;
    }

    public String password() {
        return password;
    }

    public String file() {
        return file;
    }

    public String mode() {
        return mode;
    }

    public int warmup() {
        return warmup;
    }

    public int messages() {
        return messages;
    }

    public int batchSize() {
        return batchSize;
    }

    public int claimBatch() {
        return claimBatch;
    }

    public int producers() {
        return producers;
    }

    public int consumers() {
        return consumers;
    }

    public int groups() {
        return groups;
    }

    public int keys() {
        return keys;
    }

    public int payloadBytes() {
        return payloadBytes;
    }

    public int poolSize() {
        return poolSize;
    }

    public long maxBacklog() {
        return maxBacklog;
    }

    public int requests() {
        return requests;
    }

    public boolean notifications() {
        return notifications;
    }

    public boolean purge() {
        return purge;
    }

    public int soakSeconds() {
        return soakSeconds;
    }

    public int soakIntervalSeconds() {
        return soakIntervalSeconds;
    }

    public static BenchmarkConfig parse(String[] args) {
        Map<String, String> flags = new HashMap<>();
        for (String arg : args) {
            if (arg.startsWith("--") && arg.contains("=")) {
                int split = arg.indexOf('=');
                flags.put(arg.substring(2, split), arg.substring(split + 1));
            }
        }
        return new BenchmarkConfig(
                read(flags, "storage", "RIPPLE_BENCH_STORAGE", "file"),
                read(flags, "url", "RIPPLE_BENCH_URL", ""),
                read(flags, "user", "RIPPLE_BENCH_USER", "ripple"),
                read(flags, "password", "RIPPLE_BENCH_PASSWORD", ""),
                read(flags, "file", "RIPPLE_BENCH_FILE", "ripple-bench-" + UUID.randomUUID() + ".db"),
                read(flags, "mode", "RIPPLE_BENCH_MODE", "all"),
                readInt(flags, "warmup", "RIPPLE_BENCH_WARMUP", 200),
                readInt(flags, "messages", "RIPPLE_BENCH_MESSAGES", 2000),
                readInt(flags, "batch", "RIPPLE_BENCH_BATCH", 64),
                readInt(flags, "claim-batch", "RIPPLE_BENCH_CLAIM_BATCH", 32),
                readInt(flags, "producers", "RIPPLE_BENCH_PRODUCERS", 4),
                readInt(flags, "consumers", "RIPPLE_BENCH_CONSUMERS", 4),
                readInt(flags, "groups", "RIPPLE_BENCH_GROUPS", 1),
                readInt(flags, "keys", "RIPPLE_BENCH_KEYS", 0),
                readInt(flags, "payload-bytes", "RIPPLE_BENCH_PAYLOAD_BYTES", 256),
                readInt(flags, "pool-size", "RIPPLE_BENCH_POOL_SIZE", 16),
                readLong(flags, "max-backlog", "RIPPLE_BENCH_MAX_BACKLOG", 0L),
                readInt(flags, "requests", "RIPPLE_BENCH_REQUESTS", 100),
                readBool(flags, "notifications", "RIPPLE_BENCH_NOTIFICATIONS", false),
                Boolean.parseBoolean(flags.get("purge")),
                readInt(flags, "soak-seconds", "RIPPLE_BENCH_SOAK_SECONDS", 20),
                readInt(flags, "soak-interval-seconds", "RIPPLE_BENCH_SOAK_INTERVAL_SECONDS", 5));
    }

    private static String read(Map<String, String> flags, String key, String env, String fallback) {
        if (flags.containsKey(key)) {
            return flags.get(key);
        }
        String value = System.getenv(env);
        return value == null || RippleStrings.isBlank(value) ? fallback : value;
    }

    private static int readInt(Map<String, String> flags, String key, String env, int fallback) {
        return Integer.parseInt(read(flags, key, env, Integer.toString(fallback)));
    }

    private static long readLong(Map<String, String> flags, String key, String env, long fallback) {
        return Long.parseLong(read(flags, key, env, Long.toString(fallback)));
    }

    private static boolean readBool(Map<String, String> flags, String key, String env, boolean fallback) {
        return Boolean.parseBoolean(read(flags, key, env, Boolean.toString(fallback)));
    }

    @Override
    public boolean equals(Object other) {
        if (this == other) {
            return true;
        }
        if (!(other instanceof BenchmarkConfig)) {
            return false;
        }
        BenchmarkConfig that = (BenchmarkConfig) other;
        return warmup == that.warmup
                && messages == that.messages
                && batchSize == that.batchSize
                && claimBatch == that.claimBatch
                && producers == that.producers
                && consumers == that.consumers
                && groups == that.groups
                && keys == that.keys
                && payloadBytes == that.payloadBytes
                && poolSize == that.poolSize
                && maxBacklog == that.maxBacklog
                && requests == that.requests
                && notifications == that.notifications
                && purge == that.purge
                && soakSeconds == that.soakSeconds
                && soakIntervalSeconds == that.soakIntervalSeconds
                && Objects.equals(storage, that.storage)
                && Objects.equals(url, that.url)
                && Objects.equals(user, that.user)
                && Objects.equals(password, that.password)
                && Objects.equals(file, that.file)
                && Objects.equals(mode, that.mode);
    }

    @Override
    public int hashCode() {
        return Objects.hash(storage, url, user, password, file, mode, warmup, messages, batchSize,
                claimBatch, producers, consumers, groups, keys, payloadBytes, poolSize, maxBacklog,
                requests, notifications, purge, soakSeconds, soakIntervalSeconds);
    }

    @Override
    public String toString() {
        return "BenchmarkConfig[storage=" + storage + ", mode=" + mode + ", messages=" + messages + "]";
    }
}
