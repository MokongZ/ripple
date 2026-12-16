package com.ripple;

import static org.junit.jupiter.api.Assertions.*;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.*;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;

import java.nio.file.Path;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;

class ReliabilityTest {
    @Test
    void metrics(@TempDir Path dir) {
        new ApplicationContextRunner()
                .withConfiguration(
                        AutoConfigurations.of(
                                RippleAutoConfiguration.class, RippleMetricsConfiguration.class))
                .withBean(SimpleMeterRegistry.class, () -> new SimpleMeterRegistry())
                .withPropertyValues(
                        "ripple.storage.type=file", "ripple.storage.path=" + dir.resolve("test.db"))
                .run(c -> {
                    DefaultBroker broker = c.getBean(DefaultBroker.class);
                    SimpleMeterRegistry registry = c.getBean(SimpleMeterRegistry.class);
                    CopyOnWriteArrayList<RippleObserver.Event> received =
                            new java.util.concurrent.CopyOnWriteArrayList<RippleObserver.Event>();
                    broker.observe(e -> {
                        throw new IllegalStateException();
                    });
                    broker.observe(received::add);
                    broker.subscribe(
                            "metrics",
                            "g",
                            com.ripple.api.GroupType.CLUSTER,
                            1,
                            Duration.ofSeconds(5),
                            Duration.ZERO,
                            0,
                            d -> {
                            });
                    broker.send(new Message("metrics", "test").header("traceId", "abc"));
                    org.awaitility.Awaitility.await()
                            .until(() ->
                                    received.stream()
                                            .anyMatch(e ->
                                                    e.action().equals("ACK")
                                                    && "abc".equals(e.traceId())));
                    assertEquals(
                            1,
                            registry.get("ripple.events")
                                    .tag("action", "APPEND")
                                    .counter()
                                    .count());
                    assertEquals(
                            1,
                            registry.get("ripple.delivery").tag("action", "ACK").timer().count());
                });
    }

    @Test
    void customRetry() {
        RetryPolicy ladder = RetryPolicy.ladder(20, 30, 500);
        assertEquals(Duration.ofMillis(30), ladder.delay(2, true));
        assertThrows(IllegalArgumentException.class, () -> RetryPolicy.ladder(20, -1));
    }

    @Test
    void ackStorageFailure(@TempDir Path dir) throws Exception {
        FileStorage storage = new FileStorage(dir.resolve("fault.db"));
        storage.subscribe("fault", "g");
        UUID id = storage.append(new Message("fault", "data"));
        StorageEngine proxy =
                (StorageEngine)
                        java.lang.reflect.Proxy.newProxyInstance(
                                getClass().getClassLoader(),
                                new Class<?>[]{StorageEngine.class},
                                (obj, method, args) -> {
                                    if (method.getName().equals("ack")) {
                                        throw new IllegalStateException("injected");
                                    }
                                    return method.invoke(storage, args);
                                });
        RippleWorker worker =
                new RippleWorker(
                        proxy, "fault", "g", Duration.ofMillis(150), Duration.ZERO, d -> {
                });
        assertThrows(IllegalStateException.class, worker::poll);
        assertTrue(
                storage.admin().trace(id).stream().anyMatch(e -> e.action().equals("ACK_ERROR")));
        Thread.sleep(200);
        StorageEngine.Delivery delivery =
                storage.claim("fault", "g", Duration.ofSeconds(1)).orElseThrow();
        assertEquals(id, delivery.id());
        assertEquals(2, delivery.attempt());
        assertTrue(storage.ack(delivery));
    }

    @Test
    void drainBeforeShutdown(@TempDir Path dir) throws Exception {
        FileStorage storage = new FileStorage(dir.resolve("close.db"));
        CountDownLatch entered = new java.util.concurrent.CountDownLatch(1);
        CountDownLatch release = new java.util.concurrent.CountDownLatch(1);
        try (DefaultBroker broker = new DefaultBroker(storage)) {
            DefaultBroker.Subscription sub =
                    broker.subscribe(
                            "drain",
                            "g",
                            com.ripple.api.GroupType.CLUSTER,
                            1,
                            Duration.ofSeconds(1),
                            Duration.ZERO,
                            0,
                            d -> {
                                entered.countDown();
                                try {
                                    release.await(4, java.util.concurrent.TimeUnit.SECONDS);
                                } catch (InterruptedException e) {
                                    throw new IllegalStateException(e);
                                }
                            });
            broker.send(new Message("drain", "first"));
            assertTrue(entered.await(3, java.util.concurrent.TimeUnit.SECONDS));
            broker.send(new Message("drain", "second"));
            CompletableFuture<Void> stop =
                    java.util.concurrent.CompletableFuture.runAsync(broker::stop);
            org.awaitility.Awaitility.await().until(() -> !sub.isRunning());
            release.countDown();
            stop.get(5, java.util.concurrent.TimeUnit.SECONDS);
            assertEquals(1, storage.pending("drain", "g", false));
            assertEquals(0, storage.pending("drain", "g", true));
        }
    }
}
