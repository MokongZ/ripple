package com.ripple;

import static org.junit.jupiter.api.Assertions.*;

import com.ripple.tck.*;

import org.junit.jupiter.api.*;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.Statement;
import java.time.Duration;
import java.util.NoSuchElementException;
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
        StoreContract.verifyBatchClaims(store, new FileStorage(file));
        TransactionContract.verify(store, new FileStorage(file));
        AdminContract.check(store);
        store.subscribe("restart", "g");
        UUID id = store.append(new Message("restart", "saved"));
        StorageEngine.Delivery before =
                store.claim("restart", "g", Duration.ofMillis(100)).orElseThrow(NoSuchElementException::new);
        Thread.sleep(150);
        FileStorage reopened = new FileStorage(file);
        assertFalse(reopened.ack(before));
        assertEquals(id, reopened.claim("restart", "g", Duration.ofSeconds(3))
                .orElseThrow(NoSuchElementException::new).id());
    }

    @Test
    void legacySchemaUpgrades(@TempDir Path dir) throws Exception {
        Path file = dir.resolve("legacy.db");
        try (Connection c = DriverManager.getConnection("jdbc:sqlite:" + file.toAbsolutePath());
             Statement s = c.createStatement()) {
            s.execute(
                    "CREATE TABLE queue(seq INTEGER PRIMARY KEY AUTOINCREMENT,id TEXT,topic TEXT,grp TEXT,body TEXT,ordering TEXT,due INTEGER,available INTEGER,lease TEXT,attempts INTEGER DEFAULT 0,dead INTEGER DEFAULT 0,UNIQUE(id,grp))");
            s.execute(
                    "CREATE TABLE history(seq INTEGER PRIMARY KEY AUTOINCREMENT,id TEXT UNIQUE,topic TEXT,body TEXT,ordering TEXT,due INTEGER,sender TEXT,created BIGINT)");
            s.execute("CREATE TABLE sub(topic TEXT,grp TEXT,PRIMARY KEY(topic,grp))");
        }
        FileStorage store = new FileStorage(file);
        store.subscribe("old", "g");
        store.append(new Message("old", "saved").header("k", "v"));
        StorageEngine.Delivery delivery =
                store.claim("old", "g", Duration.ofSeconds(3)).orElseThrow(NoSuchElementException::new);
        assertEquals("v", delivery.message().headers().get("k"));
        assertTrue(store.ack(delivery));
        new FileStorage(file);
        try (Connection c = DriverManager.getConnection("jdbc:sqlite:" + file.toAbsolutePath());
             Statement s = c.createStatement();
             ResultSet r = s.executeQuery("PRAGMA user_version")) {
            assertTrue(r.next());
            assertEquals(9, r.getInt(1));
        }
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
