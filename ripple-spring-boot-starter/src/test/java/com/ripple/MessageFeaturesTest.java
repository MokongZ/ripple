package com.ripple;

import static org.junit.jupiter.api.Assertions.*;

import org.awaitility.Awaitility;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;

import java.lang.reflect.Proxy;
import java.nio.file.Path;
import java.sql.*;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;

class MessageFeaturesTest {
    @Test
    void validatesHeadersAndUnicodeWhitespaceAtConstruction() {
        Message message = new Message("topic", "body");
        assertThrows(NullPointerException.class, () -> message.header(null, "value"));
        assertThrows(NullPointerException.class, () -> message.header("name", null));
        assertThrows(NullPointerException.class, () -> new Message(
                "topic", "body", null, null, Collections.singletonMap("key", null)));
        String blank = " \u3000\t";
        assertThrows(RippleArgumentException.class, () -> new Message(blank, "body"));
        assertThrows(RippleArgumentException.class, () -> new Message("topic", "body", blank, null));
        assertThrows(RippleArgumentException.class, () -> message.businessKey(blank));
        assertThrows(RippleArgumentException.class, () -> message.sequenced(blank, 1));
        assertFalse(RippleStrings.isBlank("\u00a0"));
    }

    static class Filtered {
        final List<String> seen = new CopyOnWriteArrayList<>();

        @RippleListener(topic = "prices", group = "g", tags = {"paid", "open"},
                selector = "amount >= 10 AND (region = 'CN' OR region = 'EU')")
        public void receive(String body) {
            seen.add(body);
        }
    }

    static class Conflict {
        @RippleListener(topic = "prices", group = "g", tag = "open")
        public void receive(String body) {
            fail("Mismatched subscription started");
        }
    }

    static class Invalid {
        @RippleListener(topic = "bad", group = "g", selector = "amount > 1; DELETE")
        public void receive(String body) {
            fail("Invalid filter started");
        }
    }

    @Test
    void filtersAndPersistentContract(@TempDir Path dir) {
        ApplicationContextRunner runner = new ApplicationContextRunner()
                .withConfiguration(AutoConfigurations.of(RippleAutoConfiguration.class))
                .withPropertyValues("ripple.storage.type=file", "ripple.storage.path=" + dir.resolve("tags.db"));
        runner.withBean(Filtered.class).run(ctx -> {
            RippleTemplate template = ctx.getBean(RippleTemplate.class);
            for (String tag : Arrays.asList("open", "paid", "closed")) {
                template.send(new Message("prices", tag).ordered("x").header("tag", tag)
                        .header("amount", "10.0").header("region", "EU"));
            }
            template.send(new Message("prices", "small").ordered("x").header("tag", "paid")
                    .header("amount", "9").header("region", "EU"));
            template.send(new Message("prices", "missing").header("tag", "open"));
            Awaitility.await().until(() -> template.storage().pending("prices", "g", false) == 0);
            assertEquals(Arrays.asList("open", "paid"), ctx.getBean(Filtered.class).seen);
        });
        runner.withBean(Conflict.class).run(ctx -> {
            Throwable error = ctx.getStartupFailure();
            while (error != null && !(error instanceof RippleException)) {
                error = error.getCause();
            }
            assertEquals(RippleFailure.Code.SUBSCRIPTION_CONFLICT,
                    assertInstanceOf(RippleException.class, error).code());
        });
        runner.withBean(Invalid.class).run(ctx -> assertNotNull(ctx.getStartupFailure()));
    }

    @Test
    void persistentFilterWithPrecreatedGroup(@TempDir Path dir) {
        Path file = dir.resolve("precreated.db");
        FileStorage store = new FileStorage(file);
        store.provision("prices", "g");
        new ApplicationContextRunner()
                .withConfiguration(AutoConfigurations.of(RippleAutoConfiguration.class))
                .withPropertyValues("ripple.storage.type=file", "ripple.storage.path=" + file)
                .withBean(Filtered.class).run(ctx -> {
                    assertNull(ctx.getStartupFailure());
                    assertThrows(RippleException.class, () -> new RippleTemplate(store).consumer("prices", "g"));
                });
    }

    @Test
    void compressedHistoryAndTransactionsSurviveRestart(@TempDir Path dir) throws Exception {
        Path file = dir.resolve("compressed.db");
        StorageEngine store = new FileProvider().open(new StorageContext(
                key -> key.equals("path") ? file.toString() : "128", type -> null));
        store.subscribe("compressed", "g");
        Message message = new Message("compressed", String.join("", Collections.nCopies(3000, "订单")))
                .header("!gzip", "1");
        UUID id = store.append(message);
        RippleTemplate template = new RippleTemplate(store);
        UUID prepared = template.prepare(message, Duration.ofMinutes(1));
        try (Connection c = DriverManager.getConnection("jdbc:sqlite:" + file);
             Statement query = c.createStatement();
             ResultSet rows = query.executeQuery("SELECT length(body) FROM history")) {
            assertTrue(rows.next());
            assertTrue(rows.getInt(1) < 500);
        }
        FileStorage reopened = new FileStorage(file);
        assertEquals(message, reopened.admin().find(id).orElseThrow(NoSuchElementException::new).message());
        new RippleTemplate(reopened).commit(prepared);
        List<StorageEngine.Delivery> batch = reopened.claimBatch("compressed", "g", Duration.ofSeconds(5), 2);
        assertEquals(2, batch.size());
        for (StorageEngine.Delivery delivery : batch) {
            assertEquals(message, delivery.message());
        }
    }

    private DefaultBroker producer(Supplier<UUID> append, SendPolicy policy) {
        StorageEngine stub = (StorageEngine) Proxy.newProxyInstance(getClass().getClassLoader(),
                new Class<?>[]{StorageEngine.class}, (proxy, method, args) -> {
                    switch (method.getName()) {
                        case "inTransaction":
                            return false;
                        case "append":
                            return append.get();
                        default:
                            throw new AssertionError(method);
                    }
                });
        return new DefaultBroker(stub, "", 4096, false, 0, RippleAdmin.Rule.FULL,
                BrokerTiming.DEFAULT, 0, policy);
    }

    @Test
    void retryOnlyTransientKeyedWrites() {
        AtomicInteger attempts = new AtomicInteger();
        UUID expected = UUID.randomUUID();
        try (DefaultBroker broker = producer(() -> {
            if (attempts.incrementAndGet() <= 2) {
                throw new RippleException(RippleFailure.Code.STORAGE, "busy", new SQLTransientException());
            }
            return expected;
        }, new SendPolicy(2, Duration.ZERO, Duration.ZERO))) {
            Message message = new Message("send", "one");
            assertThrows(RippleException.class, () -> broker.send(message));
            assertEquals(1, attempts.get());
            assertEquals(expected, broker.send(message.businessKey("key")));
            assertEquals(3, attempts.get());
        }
    }

    @Test
    void boundedSend() {
        try (DefaultBroker broker = producer(() -> {
            try {
                Thread.sleep(5000);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            return UUID.randomUUID();
        }, new SendPolicy(0, Duration.ZERO, Duration.ofMillis(50)))) {
            assertEquals(RippleFailure.Code.TIMEOUT, assertThrows(RippleException.class,
                    () -> broker.send(new Message("slow", "value"))).code());
        }
    }

    @Test
    void requestAcrossInstancesAndLateResponse(@TempDir Path dir) throws Exception {
        Path file = dir.resolve("rpc.db");
        RippleTemplate client = new RippleTemplate(new FileStorage(file));
        RippleTemplate server = new RippleTemplate(new FileStorage(file));
        RippleConsumer consumer = server.consumer("rpc", "worker");
        Duration timeout = Duration.ofSeconds(5);
        CompletableFuture<String> result = client.requestAsync(new Message("rpc", "ping"),
                timeout, ForkJoinPool.commonPool());
        Awaitility.await().until(() -> server.storage().pending("rpc", "worker", false) == 1);
        StorageEngine.Delivery delivery = consumer.receive(1, timeout).get(0);
        assertTrue(server.reply(delivery, "pong"));
        assertFalse(server.reply(delivery, "duplicate"));
        assertTrue(consumer.ack(delivery));
        assertEquals("pong", result.get(5, TimeUnit.SECONDS));
        assertEquals(RippleFailure.Code.TIMEOUT, assertThrows(RippleException.class, () ->
                client.request(new Message("rpc", "late"), Duration.ofMillis(100))).code());
        assertFalse(server.reply(consumer.receive(1, timeout).get(0), "late"));
    }
}
