package com.ripple.benchmark;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.assertThrows;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.charset.StandardCharsets;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeoutException;
import java.util.List;

class BenchmarkTest {
    @Test
    void soakWithExplicitPurge(@TempDir Path dir) throws Exception {
        BenchmarkConfig config = BenchmarkConfig.parse(new String[]{
                "--storage=file", "--file=" + dir.resolve("disposable.db"), "--mode=soak",
                "--soak-seconds=2", "--soak-interval-seconds=1", "--purge=true"});
        List<LatencyStats> results = new RippleBenchmark(config).run();
        assertTrue(results.get(3).items() > 0);
    }

    @Test
    void existingFileIsUntouched(@TempDir Path dir) throws Exception {
        Path file = Files.write(dir.resolve("existing.db"), "sentinel".getBytes(StandardCharsets.UTF_8));
        BenchmarkConfig config = BenchmarkConfig.parse(new String[]{
                "--storage=file", "--file=" + file, "--mode=soak", "--purge=true"});
        assertThrows(FileAlreadyExistsException.class, () -> new RippleBenchmark(config).run());
        assertEquals("sentinel", new String(Files.readAllBytes(file), StandardCharsets.UTF_8));
    }

    @Test
    void auditRejectsDuplicatesGapsAndInversions() {
        DeliveryAudit ordinary = new DeliveryAudit(0);
        ordinary.accept(1, null);
        ordinary.accept(0, null);
        ordinary.verify(2);
        ordinary.accept(1, null);
        assertThrows(IllegalStateException.class, () -> ordinary.verify(3));
        assertThrows(IllegalStateException.class, () -> ordinary.verify(2));
        DeliveryAudit ordered = new DeliveryAudit(2);
        ordered.accept(2, "k0");
        ordered.accept(0, "k0");
        ordered.accept(1, "k1");
        assertThrows(IllegalStateException.class, () -> ordered.verify(3));
        DeliveryAudit wrap = new DeliveryAudit(0);
        for (int i = 0; i < 150000; i++) {
            wrap.accept(i, null);
        }
        wrap.verify(150000);
    }

    @Test
    void parallelReportsFirstFailureOrDeadline() {
        assertThrows(ExecutionException.class, () -> RippleBenchmark.parallel(2, index -> {
            if (index == 1) {
                throw new IllegalStateException("failed");
            }
            Thread.sleep(10000);
            return null;
        }, Duration.ofSeconds(2)));
        assertThrows(TimeoutException.class, () -> RippleBenchmark.parallel(1, index -> {
            Thread.sleep(10000);
            return null;
        }, Duration.ofMillis(50)));
    }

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
        assertFalse(config.purge());
        assertEquals(0, results.get(3).items());
        assertEquals(5, results.size());
        assertTrue(results.get(2).items() > 0, "Expected soak messages consumed");
        assertTrue(results.get(4).items() > 0, "Expected soak DLQ redrive exercised");
    }
}
