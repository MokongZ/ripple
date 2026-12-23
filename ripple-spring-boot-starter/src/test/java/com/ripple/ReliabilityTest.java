package com.ripple;

import static org.junit.jupiter.api.Assertions.*;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import com.ripple.api.GroupType;

import org.awaitility.Awaitility;
import org.junit.jupiter.api.*;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Lazy;
import org.springframework.scheduling.annotation.Async;

import java.lang.reflect.Proxy;
import java.nio.file.Path;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.Semaphore;
import java.util.concurrent.atomic.AtomicInteger;

class ReliabilityTest {
    static class LazyConfig {
        @Bean
        @Lazy
        LazyConsumer lazyConsumer() {
            return new LazyConsumer();
        }
    }

    static class LazyConsumer {
        final CountDownLatch received = new CountDownLatch(1);

        @RippleListener(topic = "lazy", group = "g")
        public void receive(String value) {
            received.countDown();
        }
    }

    public static final class OrderItem {
        private int quantity;

        public OrderItem() {
        }

        public OrderItem(int quantity) {
            this.quantity = quantity;
        }

        public int quantity() {
            return quantity;
        }

        public int getQuantity() {
            return quantity;
        }

        public void setQuantity(int quantity) {
            this.quantity = quantity;
        }

        @Override
        public boolean equals(Object other) {
            if (this == other) {
                return true;
            }
            if (!(other instanceof OrderItem)) {
                return false;
            }
            OrderItem item = (OrderItem) other;
            return quantity == item.quantity;
        }

        @Override
        public int hashCode() {
            return Objects.hash(quantity);
        }
    }

    static class BatchConsumer {
        final CompletableFuture<List<OrderItem>> received = new CompletableFuture<>();

        @RippleListener(topic = "batch-json", group = "g", tag = "accepted")
        public void receive(List<OrderItem> items) {
            received.complete(items);
        }
    }

    @Test
    void listenerFiltersBeforeGenericConversion(@TempDir Path dir) {
        new ApplicationContextRunner()
                .withConfiguration(AutoConfigurations.of(RippleAutoConfiguration.class))
                .withPropertyValues("ripple.storage.type=file",
                        "ripple.storage.path=" + dir.resolve("generic.db"))
                .withBean(BatchConsumer.class)
                .run(ctx -> {
                    RippleTemplate template = ctx.getBean(RippleTemplate.class);
                    template.send(new Message("batch-json", "invalid").ordered("k"));
                    template.send(new Message("batch-json", "[{\"quantity\":3}]")
                            .ordered("k").header("tag", "accepted"));
                    assertEquals(Collections.singletonList(new OrderItem(3)),
                            ctx.getBean(BatchConsumer.class).received.get(5, TimeUnit.SECONDS));
                    StorageEngine store = ctx.getBean(StorageEngine.class);
                    Awaitility.await().until(() -> store.pending("batch-json", "g", false) == 0);
                    assertEquals(0, store.pending("batch-json", "g", true));
                });
    }

    static class AsyncConsumer {
        @Async
        @RippleListener(topic = "async", group = "g")
        public void receive(String value) {
            fail("Async listener must not start");
        }
    }

    @Test
    void listenerRegistration(@TempDir Path dir) {
        ApplicationContextRunner app = new ApplicationContextRunner()
                .withConfiguration(AutoConfigurations.of(RippleAutoConfiguration.class))
                .withPropertyValues("ripple.storage.type=file",
                        "ripple.storage.path=" + dir.resolve("listeners.db"));
        app.withBean(AsyncConsumer.class).run(ctx -> {
            Throwable failure = ctx.getStartupFailure();
            assertNotNull(failure);
            while (failure.getCause() != null) {
                failure = failure.getCause();
            }
            assertTrue(failure.getMessage().contains("cannot be @Async"));
        });
        app.withUserConfiguration(LazyConfig.class).run(ctx -> {
            ctx.getBean(RippleTemplate.class).send("lazy", "value");
            assertTrue(ctx.getBean(LazyConsumer.class).received.await(5, TimeUnit.SECONDS));
        });
    }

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
                            new CopyOnWriteArrayList<RippleObserver.Event>();
                    broker.observe(e -> {
                        throw new IllegalStateException();
                    });
                    broker.observe(received::add);
                    broker.subscribe(
                            "metrics",
                            "g",
                            GroupType.CLUSTER,
                            1,
                            Duration.ofSeconds(5),
                            Duration.ZERO,
                            0,
                            d -> {
                            });
                    broker.send(new Message("metrics", "test").header("traceId", "abc"));
                    Awaitility.await()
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
                        Proxy.newProxyInstance(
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
                storage.claim("fault", "g", Duration.ofSeconds(1)).orElseThrow(NoSuchElementException::new);
        assertEquals(id, delivery.id());
        assertEquals(2, delivery.attempt());
        assertTrue(storage.ack(delivery));
    }

    @Test
    void pollingRecoversAfterTransientStorageErrors(@TempDir Path dir) {
        FileStorage store = new FileStorage(dir.resolve("recovery.db"));
        store.subscribe("recover", "g");
        UUID id = store.append(new Message("recover", "data"));
        AtomicInteger claims = new AtomicInteger();
        StorageEngine intermittent = (StorageEngine) Proxy.newProxyInstance(
                getClass().getClassLoader(), new Class<?>[]{StorageEngine.class},
                (proxy, method, args) -> {
                    if (method.getName().equals("claim") && claims.incrementAndGet() <= 2) {
                        throw new IllegalStateException("Storage temporarily offline");
                    }
                    return method.invoke(store, args);
                });
        List<StorageEngine.Delivery> received = new ArrayList<>();
        RippleWorker worker = new RippleWorker(intermittent, "recover", "g",
                Duration.ofSeconds(5), Duration.ZERO, received::add);
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        worker.run(new Semaphore(0), () -> received.isEmpty() && System.nanoTime() < deadline,
                Duration.ofMillis(10));
        assertEquals(3, claims.get());
        assertEquals(1, received.size());
        assertEquals(id, received.get(0).id());
        assertEquals(1, received.get(0).attempt());
        assertEquals(0, store.pending("recover", "g", false));
    }

    @Test
    void restartIsolatesSubscriptionHandles(@TempDir Path dir) throws Exception {
        FileStorage store = new FileStorage(dir.resolve("restart.db"));
        DefaultBroker broker = new DefaultBroker(store);
        try (DefaultBroker resource = broker) {
            DefaultBroker.Subscription old = resource.subscribe("restart", "g", GroupType.CLUSTER,
                    1, Duration.ofSeconds(5), Duration.ZERO, 0, delivery -> fail("Old worker"));
            resource.stop();
            resource.stop();
            assertFalse(old.isRunning());
            assertTrue(resource.subscribedTopics().isEmpty());
            assertTrue(resource.getSubGroups().isEmpty());
            CountDownLatch received = new CountDownLatch(1);
            DefaultBroker.Subscription current = resource.subscribe("restart", "g", GroupType.CLUSTER,
                    1, Duration.ofSeconds(5), Duration.ZERO, 0, delivery -> received.countDown());
            old.close();
            assertTrue(current.isRunning());
            assertEquals(Collections.singleton("g"), resource.getSubGroups());
            resource.send(new Message("restart", "after restart"));
            assertTrue(received.await(5, TimeUnit.SECONDS));
            current.close();
            assertTrue(resource.subscribedTopics().isEmpty());
        }
        assertThrows(IllegalStateException.class, broker::start);
    }

    @Test
    void brokerCapacityAppliesBeforeClaimAcrossSubscriptions(@TempDir Path dir) throws Exception {
        FileStorage store = new FileStorage(dir.resolve("capacity.db"));
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        try (DefaultBroker broker = new DefaultBroker(store, "", 4096, false, 0,
                RippleAdmin.Rule.FULL, BrokerTiming.DEFAULT, 1)) {
            broker.subscribe("slow", "g", GroupType.CLUSTER, 2, Duration.ofSeconds(5),
                    Duration.ZERO, 0, delivery -> {
                        entered.countDown();
                        try {
                            assertTrue(release.await(5, TimeUnit.SECONDS));
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                            throw new IllegalStateException(e);
                        }
                    });
            broker.send(new Message("slow", "hold"));
            assertTrue(entered.await(3, TimeUnit.SECONDS));
            CountDownLatch resumed = new CountDownLatch(1);
            broker.subscribe("fast", "g", GroupType.CLUSTER, 2, Duration.ofSeconds(5),
                    Duration.ZERO, 0, delivery -> resumed.countDown());
            try {
                UUID queued = broker.send(new Message("fast", "waiting"));
                assertFalse(resumed.await(300, TimeUnit.MILLISECONDS));
                assertTrue(store.cancel(queued, "g"), "No lease while capacity is exhausted");
                broker.send(new Message("fast", "next"));
            } finally {
                release.countDown();
            }
            assertTrue(resumed.await(3, TimeUnit.SECONDS));
            Awaitility.await().until(() -> store.pending("fast", "g", false) == 0
                    && store.pending("slow", "g", false) == 0);
        }
    }

    @Test
    void drainBeforeShutdown(@TempDir Path dir) throws Exception {
        FileStorage storage = new FileStorage(dir.resolve("close.db"));
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        try (DefaultBroker broker = new DefaultBroker(storage)) {
            DefaultBroker.Subscription sub =
                    broker.subscribe(
                            "drain",
                            "g",
                            GroupType.CLUSTER,
                            1,
                            Duration.ofSeconds(1),
                            Duration.ZERO,
                            0,
                            d -> {
                                entered.countDown();
                                try {
                                    release.await(4, TimeUnit.SECONDS);
                                } catch (InterruptedException e) {
                                    throw new IllegalStateException(e);
                                }
                            });
            broker.send(new Message("drain", "first"));
            assertTrue(entered.await(3, TimeUnit.SECONDS));
            broker.send(new Message("drain", "second"));
            CompletableFuture<Void> stop =
                    CompletableFuture.runAsync(broker::stop);
            Awaitility.await().until(() -> !sub.isRunning());
            release.countDown();
            stop.get(5, TimeUnit.SECONDS);
            assertEquals(1, storage.pending("drain", "g", false));
            assertEquals(0, storage.pending("drain", "g", true));
        }
    }
}
