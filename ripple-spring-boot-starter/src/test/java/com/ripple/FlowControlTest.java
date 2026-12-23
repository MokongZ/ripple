package com.ripple;

import static org.junit.jupiter.api.Assertions.*;

import com.ripple.RippleFailure.Code;
import com.ripple.api.GroupType;

import org.awaitility.Awaitility;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;

import java.lang.reflect.Proxy;
import java.nio.file.Path;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;

class FlowControlTest {
    @TempDir Path dir;
    private final Duration lease = Duration.ofSeconds(10);

    private ApplicationContextRunner context(String... properties) {
        return new ApplicationContextRunner()
                .withConfiguration(AutoConfigurations.of(RippleAutoConfiguration.class))
                .withPropertyValues("ripple.storage.type=file", "ripple.storage.path=" + dir.resolve("flow.db"))
                .withPropertyValues(properties);
    }

    @Test
    void quotasAreAtomicAndEmptyPollsRefundCapacity() {
        context("ripple.flow.producer-qps=3", "ripple.flow.topic-producer-qps.orders=2",
                "ripple.flow.consumer-qps=3", "ripple.flow.group-consumer-qps.small=1",
                "ripple.flow.topic-consumer-qps.orders=2").run(ctx -> {
            RippleTemplate mq = ctx.getBean(RippleTemplate.class);
            RippleConsumer small = mq.consumer("orders", "small");
            RippleConsumer other = mq.consumer("orders", "other");
            RippleConsumer prices = mq.consumer("prices", "other");
            Message order = new Message("orders", "one");
            assertTrue(small.receive(10, lease).isEmpty());
            assertEquals(Code.RATE_LIMITED, assertThrows(RippleException.class,
                    () -> mq.sendBatch(Arrays.asList(order, order, order))).code());
            mq.sendBatch(Arrays.asList(order, order));
            mq.send("prices", "a");
            assertEquals(Code.RATE_LIMITED, assertThrows(RippleException.class,
                    () -> mq.send("prices", "b")).code());
            assertEquals(1, small.receive(10, lease).size());
            assertTrue(small.receive(1, lease).isEmpty());
            assertEquals(1, other.receive(10, lease).size());
            assertTrue(other.receive(1, lease).isEmpty());
            assertEquals(1, prices.receive(10, lease).size());
            Awaitility.await().until(() -> !other.receive(1, lease).isEmpty());
            mq.send("prices", "b");
        });
    }

    @Test
    void boundedCacheProtectsConcurrentReservations() {
        RippleAdmin admin = (RippleAdmin) Proxy.newProxyInstance(getClass().getClassLoader(),
                new Class<?>[]{RippleAdmin.class}, (proxy, method, args) -> Collections.emptyList());
        StorageEngine store = (StorageEngine) Proxy.newProxyInstance(getClass().getClassLoader(),
                new Class<?>[]{StorageEngine.class}, (proxy, method, args) -> admin);
        FlowPolicy limits = new FlowPolicy(0, 0, 0, 0, 1, 0, 0, null, null, null);
        FlowControl flow = new FlowControl(limits, store);
        flow.write(Collections.singletonMap("active", 1), () -> {
            for (int i = 0; i < 2048; i++) {
                flow.write(Collections.singletonMap("dynamic-" + i, 1), () -> 1);
            }
            assertEquals(1024, flow.cachedTopics());
            assertEquals(Code.BACKLOG_FULL, assertThrows(RippleException.class,
                    () -> flow.write(Collections.singletonMap("active", 1), () -> 1)).code());
            return 1;
        });
        assertEquals(1024, flow.cachedTopics());
    }

    @Test
    void slowestGroupControlsBacklog() {
        context("ripple.flow.max-backlog=1").run(ctx -> {
            RippleTemplate mq = ctx.getBean(RippleTemplate.class);
            RippleConsumer slow = mq.consumer("orders", "slow");
            RippleConsumer fast = mq.consumer("orders", "fast");
            mq.send("orders", "one");
            assertTrue(fast.ack(fast.receive(1, lease).get(0)));
            StorageEngine.Delivery pending = slow.receive(1, lease).get(0);
            assertEquals(Code.BACKLOG_FULL, assertThrows(RippleException.class,
                    () -> mq.send("orders", "two")).code());
            assertTrue(slow.renew(pending, lease));
            assertTrue(slow.ack(pending));
            mq.send("orders", "two");
        });
    }

    @Test
    void asyncSlotsSurviveCancellationUntilDequeued() {
        context("ripple.flow.max-async=2").run(ctx -> {
            RippleTemplate mq = ctx.getBean(RippleTemplate.class);
            mq.consumer("orders", "g");
            Queue<Runnable> queue = new ArrayDeque<>();
            Message msg = new Message("orders", "one");
            CompletableFuture<List<UUID>> queued = mq.sendBatchAsync(Arrays.asList(msg, msg), queue::add);
            assertTrue(queued.cancel(false));
            assertEquals(2, mq.broker().flow().asyncInFlight());
            CompletionException full = assertThrows(CompletionException.class,
                    () -> mq.sendAsync(msg, queue::add).join());
            assertEquals(Code.BACKPRESSURE, assertInstanceOf(RippleException.class, full.getCause()).code());
            queue.remove().run();
            assertThrows(RejectedExecutionException.class, () -> mq.sendAsync(msg, task -> {
                throw new RejectedExecutionException();
            }));
            assertEquals(0, mq.broker().flow().asyncInFlight());
            assertNotNull(mq.sendAsync(msg, Runnable::run).join());
        });
    }

    @Test
    void resizeDrainsHandlersAndResumes() {
        context("ripple.idle-poll-millis=10").run(ctx -> {
            DefaultBroker broker = ctx.getBean(DefaultBroker.class);
            CountDownLatch entered = new CountDownLatch(2);
            CompletableFuture<Void> resume = new CompletableFuture<>();
            AtomicInteger completed = new AtomicInteger();
            try (DefaultBroker.Subscription sub = broker.subscribe("orders", "g", GroupType.CLUSTER,
                    1, lease, Duration.ZERO, 1, delivery -> {
                        entered.countDown();
                        resume.join();
                        completed.incrementAndGet();
                    })) {
                try {
                    assertEquals(1, broker.resize("orders", "g", 2));
                    assertEquals(2, sub.concurrency());
                    for (int i = 0; i < 3; i++) {
                        broker.send(new Message("orders", "one"));
                    }
                    assertTrue(entered.await(4, TimeUnit.SECONDS));
                    sub.resize(0);
                    assertEquals(0, sub.concurrency());
                } finally {
                    resume.complete(null);
                }
                Awaitility.await().until(() -> broker.storage().pending("orders", "g", false) == 1);
                assertEquals(2, completed.get());
                sub.resize(1);
                Awaitility.await().until(() -> completed.get() == 3);
                assertThrows(RippleArgumentException.class, () -> sub.resize(-1));
            }
            assertEquals(0, broker.resize("orders", "g", 1));
        });
    }

    @Test
    void sharedStorageBudgetDefersClaimsAndRejectsWrites() throws Exception {
        FlowPolicy limits = new FlowPolicy(0, 0, 0, 1, 0, 0, 0, null, null, null);
        FlowControl flow = new FlowControl(limits, null);
        CountDownLatch entered = new CountDownLatch(1);
        CompletableFuture<Void> release = new CompletableFuture<>();
        CompletableFuture<Void> active = CompletableFuture.runAsync(() -> flow.write(Collections.emptyMap(), () -> {
            entered.countDown();
            return release.join();
        }));
        try {
            assertTrue(entered.await(3, TimeUnit.SECONDS));
            assertEquals(Code.BACKPRESSURE, assertThrows(RippleException.class,
                    () -> flow.write(Collections.emptyMap(), () -> 1)).code());
            assertFalse(flow.claim("orders", "g", lease).isPresent());
            assertEquals(1, flow.deferredClaims());
        } finally {
            release.complete(null);
        }
        active.join();
        assertEquals(0, flow.storageInFlight());
    }

    @Test
    void storageFailuresOpenIndependentCircuitsAndRecover() {
        AtomicInteger calls = new AtomicInteger();
        StorageEngine store = (StorageEngine) Proxy.newProxyInstance(getClass().getClassLoader(),
                new Class<?>[]{StorageEngine.class}, (proxy, method, args) -> {
                    if (calls.incrementAndGet() <= 2) {
                        throw new RippleException(Code.STORAGE, "offline");
                    }
                    return Optional.empty();
                });
        FlowPolicy limits = new FlowPolicy(0, 0, 0, 0, 0, 2, 100, null, null, null);
        FlowControl flow = new FlowControl(limits, store);
        for (int i = 0; i < 2; i++) {
            assertThrows(RippleException.class, () -> flow.claim("orders", "g", lease));
        }
        assertTrue(flow.readCircuitOpen());
        assertFalse(flow.claim("orders", "g", lease).isPresent());
        assertEquals(2, calls.get());
        assertEquals(42, flow.write(Collections.emptyMap(), () -> 42));
        Awaitility.await().until(() -> {
            flow.claim("orders", "g", lease);
            return !flow.readCircuitOpen();
        });
        assertEquals(3, calls.get());
    }

    @Test
    void onlyOneWriteProbesAfterCooldown() throws Exception {
        FlowPolicy limits = new FlowPolicy(0, 0, 0, 0, 0, 1, 50, null, null, null);
        FlowControl flow = new FlowControl(limits, null);
        assertThrows(RippleException.class, () -> flow.write(Collections.emptyMap(), () -> {
            throw new RippleException(Code.STORAGE, "offline");
        }));
        assertTrue(flow.writeCircuitOpen());
        TimeUnit.MILLISECONDS.sleep(60);
        CountDownLatch entered = new CountDownLatch(1);
        CompletableFuture<Void> release = new CompletableFuture<>();
        CompletableFuture<Void> probe = CompletableFuture.runAsync(() -> flow.write(Collections.emptyMap(), () -> {
            entered.countDown();
            return release.join();
        }));
        try {
            assertTrue(entered.await(3, TimeUnit.SECONDS));
            assertEquals(Code.CIRCUIT_OPEN, assertThrows(RippleException.class,
                    () -> flow.write(Collections.emptyMap(), () -> 1)).code());
        } finally {
            release.complete(null);
        }
        probe.join();
        assertFalse(flow.writeCircuitOpen());
        assertEquals(1, flow.rejectedWrites());
    }

    @Test
    void automaticWorkersShareConsumerQuota() {
        context("ripple.flow.consumer-qps=1", "ripple.idle-poll-millis=10").run(ctx -> {
            DefaultBroker broker = ctx.getBean(DefaultBroker.class);
            AtomicInteger count = new AtomicInteger();
            try (DefaultBroker.Subscription sub = broker.subscribe("orders", "g", GroupType.CLUSTER,
                    3, lease, Duration.ZERO, 1, delivery -> count.incrementAndGet())) {
                broker.sendBatch(Arrays.asList(new Message("orders", "one"), new Message("orders", "two")));
                Awaitility.await().until(() -> count.get() == 2);
                assertTrue(broker.flow().deferredClaims() > 0);
                assertTrue(sub.isRunning());
            }
        });
    }

    @Test
    void invalidLimitsFailStartup() {
        for (String key : Arrays.asList("max-async=-1", "topic-producer-qps.orders=0", "reserve-connections=1")) {
            context("ripple.flow." + key).run(ctx -> assertNotNull(ctx.getStartupFailure()));
        }
    }
}
