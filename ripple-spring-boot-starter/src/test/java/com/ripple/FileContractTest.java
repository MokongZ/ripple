package com.ripple;

import static org.junit.jupiter.api.Assertions.*;

import com.ripple.tck.*;

import org.junit.jupiter.api.*;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.UUID;

class FileContractTest {
    @Test
    void lazyResources(@TempDir Path dir) {
        Path file = dir.resolve("context.db");
        StorageContext context =
                new StorageContext(
                        key -> "path".equals(key) ? file.toString() : null,
                        resource -> {
                            throw new AssertionError("File provider requested " + resource);
                        });
        assertInstanceOf(FileStorage.class, StorageProvider.select("file").open(context));
        assertTrue(Files.exists(file));
        assertThrows(
                IllegalStateException.class,
                () ->
                        StorageProvider.select("postgresql")
                                .open(new StorageContext(key -> null, type -> null)));
    }

    @Test
    void contract(@TempDir Path dir) throws Exception {
        assertThrows(IllegalStateException.class, () -> StorageProvider.select(""));
        Path file = dir.resolve("messages.db");
        StorageEngine store = StorageProvider.select("file").open(() -> null, file);
        StoreContract.verify(store);
        AdminContract.check(store);
        store.subscribe("restart", "g");
        UUID id = store.append(new Message("restart", "saved"));
        StorageEngine.Delivery before =
                store.claim("restart", "g", Duration.ofMillis(100)).orElseThrow();
        Thread.sleep(150);
        FileStorage reopened = new FileStorage(file);
        assertFalse(reopened.ack(before));
        assertEquals(id, reopened.claim("restart", "g", Duration.ofSeconds(3)).orElseThrow().id());
    }

    @Test
    void rocketMqIntervals() {
        RetryPolicy policy = RetryPolicy.rocketMq(Duration.ofMillis(750));
        long[] seconds = {
                10, 30, 60, 120, 180, 240, 300, 360, 420, 480, 540, 600, 1200, 1800, 3600, 7200
        };
        for (int i = 0; i < seconds.length; i++) {
            assertEquals(Duration.ofSeconds(seconds[i]), policy.delay(i + 1));
            assertEquals(Duration.ofMillis(750), policy.delay(i + 1, true));
        }
        assertEquals(Duration.ofHours(2), policy.delay(Integer.MAX_VALUE));
        assertThrows(IllegalArgumentException.class, () -> policy.delay(0));
        RetryPolicy capped =
                new RetryPolicy(
                        Duration.ofSeconds(1), 1, Duration.ofMinutes(5), RetryPolicy.Mode.ROCKETMQ);
        assertEquals(Duration.ofMinutes(5), capped.delay(16));
    }

    @Test
    void retryLimits() {
        RetryPolicy policy = new RetryPolicy(Duration.ofMillis(250), 2, Duration.ofSeconds(1));
        assertEquals(250, policy.delay(1).toMillis());
        assertEquals(500, policy.delay(2).toMillis());
        assertEquals(1000, policy.delay(Integer.MAX_VALUE).toMillis());
        assertThrows(
                IllegalArgumentException.class,
                () -> new RetryPolicy(Duration.ZERO, 0, Duration.ZERO));
    }
}
