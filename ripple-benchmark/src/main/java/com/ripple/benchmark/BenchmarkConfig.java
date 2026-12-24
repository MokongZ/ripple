package com.ripple.benchmark;

import com.ripple.api.util.StringPool;

import java.util.HashMap;
import java.util.Map;
import java.util.UUID;

public record BenchmarkConfig(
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

    public static BenchmarkConfig parse(String[] args) {
        Map<String, String> flags = new HashMap<>();
        for (String arg : args) {
            if (arg.startsWith("--") && arg.contains("=")) {
                int split = arg.indexOf('=');
                flags.put(arg.substring(2, split), arg.substring(split + 1));
            }
        }
        return new BenchmarkConfig(
                read(flags, "storage", "RIPPLE_BENCH_STORAGE", StringPool.STORAGE_FILE),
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
        return value == null || value.isBlank() ? fallback : value;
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
}
