package com.ripple.benchmark;

import java.util.Arrays;
import java.util.Locale;

public record LatencyStats(
        String name,
        long operations,
        long items,
        long elapsedNanos,
        double tps,
        double p50Ms,
        double p95Ms,
        double p99Ms,
        double maxMs) {

    public static LatencyStats of(String name, long items, long elapsedNanos, long[] sampleNanos) {
        long[] sorted = Arrays.copyOf(sampleNanos, sampleNanos.length);
        Arrays.sort(sorted);
        double seconds = Math.max(elapsedNanos, 1L) / 1_000_000_000.0;
        double tps = items / seconds;
        return new LatencyStats(
                name,
                sorted.length,
                items,
                elapsedNanos,
                tps,
                percentile(sorted, 0.50),
                percentile(sorted, 0.95),
                percentile(sorted, 0.99),
                sorted.length == 0 ? 0.0 : sorted[sorted.length - 1] / 1_000_000.0);
    }

    private static double percentile(long[] sorted, double ratio) {
        if (sorted.length == 0) {
            return 0.0;
        }
        int index = (int) Math.ceil(sorted.length * ratio) - 1;
        int clamped = Math.max(0, Math.min(sorted.length - 1, index));
        return sorted[clamped] / 1_000_000.0;
    }

    public String format() {
        return String.format(
                Locale.ROOT,
                "%-28s items=%-8d ops=%-7d elapsed=%7.1fms tps=%9.1f p50=%6.2fms p95=%6.2fms p99=%6.2fms max=%6.2fms",
                name,
                items,
                operations,
                elapsedNanos / 1_000_000.0,
                tps,
                p50Ms,
                p95Ms,
                p99Ms,
                maxMs);
    }
}
