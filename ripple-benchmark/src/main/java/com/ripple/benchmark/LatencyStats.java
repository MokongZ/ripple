package com.ripple.benchmark;

import java.util.Arrays;
import java.util.Locale;
import java.util.Objects;

public final class LatencyStats {
    private final String name;
    private final long operations;
    private final long items;
    private final long elapsedNanos;
    private final double tps;
    private final double p50Ms;
    private final double p95Ms;
    private final double p99Ms;
    private final double maxMs;

    public LatencyStats(
            String name,
            long operations,
            long items,
            long elapsedNanos,
            double tps,
            double p50Ms,
            double p95Ms,
            double p99Ms,
            double maxMs) {
        this.name = name;
        this.operations = operations;
        this.items = items;
        this.elapsedNanos = elapsedNanos;
        this.tps = tps;
        this.p50Ms = p50Ms;
        this.p95Ms = p95Ms;
        this.p99Ms = p99Ms;
        this.maxMs = maxMs;
    }

    public String name() {
        return name;
    }

    public long operations() {
        return operations;
    }

    public long items() {
        return items;
    }

    public long elapsedNanos() {
        return elapsedNanos;
    }

    public double tps() {
        return tps;
    }

    public double p50Ms() {
        return p50Ms;
    }

    public double p95Ms() {
        return p95Ms;
    }

    public double p99Ms() {
        return p99Ms;
    }

    public double maxMs() {
        return maxMs;
    }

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

    @Override
    public boolean equals(Object other) {
        if (this == other) {
            return true;
        }
        if (!(other instanceof LatencyStats)) {
            return false;
        }
        LatencyStats that = (LatencyStats) other;
        return operations == that.operations
                && items == that.items
                && elapsedNanos == that.elapsedNanos
                && Double.compare(tps, that.tps) == 0
                && Double.compare(p50Ms, that.p50Ms) == 0
                && Double.compare(p95Ms, that.p95Ms) == 0
                && Double.compare(p99Ms, that.p99Ms) == 0
                && Double.compare(maxMs, that.maxMs) == 0
                && Objects.equals(name, that.name);
    }

    @Override
    public int hashCode() {
        return Objects.hash(name, operations, items, elapsedNanos, tps, p50Ms, p95Ms, p99Ms, maxMs);
    }

    @Override
    public String toString() {
        return format();
    }
}
