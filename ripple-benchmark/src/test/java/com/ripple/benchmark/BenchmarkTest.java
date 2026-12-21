package com.ripple.benchmark;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.List;

class BenchmarkTest {
    @Test
    void runsAllBenchmarkModesOnSqlite(@TempDir Path dir) throws Exception {
        Path db = dir.resolve("bench.db");
        BenchmarkConfig config = BenchmarkConfig.parse(new String[]{
                "--storage=file",
                "--file=" + db,
                "--mode=all",
                "--warmup=10",
                "--messages=60",
                "--batch=20",
                "--claim-batch=10",
                "--producers=2",
                "--consumers=2",
                "--groups=1",
                "--keys=4",
                "--payload-bytes=128",
                "--requests=5",
                "--purge=true"
        });
        List<LatencyStats> results = new RippleBenchmark(config).run();
        assertFalse(results.isEmpty());
        for (LatencyStats stats : results) {
            assertTrue(stats.elapsedNanos() > 0, stats.name());
            assertTrue(stats.tps() >= 0.0, stats.name());
        }
        assertEquals(10, results.size());
    }

    @Test
    void runsSoakModeWithConvergenceChecksOnSqlite(@TempDir Path dir) throws Exception {
        Path db = dir.resolve("soak.db");
        BenchmarkConfig config = BenchmarkConfig.parse(new String[]{
                "--storage=file",
                "--file=" + db,
                "--mode=soak",
                "--soak-seconds=3",
                "--soak-interval-seconds=1",
                "--batch=8",
                "--consumers=2",
                "--keys=4",
                "--payload-bytes=64"
        });
        List<LatencyStats> results = new RippleBenchmark(config).run();
        assertEquals(5, results.size());
        assertTrue(results.get(2).items() > 0, "Expected soak messages consumed");
        assertTrue(results.get(4).items() > 0, "Expected soak DLQ redrive exercised");
    }
}
