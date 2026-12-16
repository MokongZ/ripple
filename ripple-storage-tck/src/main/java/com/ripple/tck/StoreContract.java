package com.ripple.tck;

import static org.junit.jupiter.api.Assertions.*;

import com.ripple.*;

import java.time.*;
import java.util.*;
import java.util.concurrent.*;

public final class StoreContract {
    public static void verify(StorageEngine s) throws Exception {
        Duration lease = Duration.ofSeconds(10);
        RippleTemplate api = new RippleTemplate(s);
        String topic = "contract";
        s.subscribe(topic, "a");
        s.subscribe(topic, "b");
        UUID id = api.sendOrderly(topic, "x", "head");
        UUID tail = api.sendOrderly(topic, "x", "tail");
        RippleWorker worker =
                new RippleWorker(
                        s,
                        topic,
                        "a",
                        lease,
                        Duration.ZERO,
                        d -> {
                            throw new IllegalStateException("simulated poison");
                        },
                        0,
                        null);
        assertTrue(worker.poll());
        assertEquals(List.of(id), s.deadLetters(topic, "a", 10));
        assertTrue(s.claim(topic, "a", lease).isEmpty());
        assertEquals(1, s.pending(topic, "a", true));
        assertEquals(2, s.pending(topic, "b", false));
        assertTrue(s.redrive(id, "a"));
        assertFalse(s.redrive(id, "a"));
        for (String grp : List.of("a", "b")) {
            StorageEngine.Delivery d = s.claim(topic, grp, lease).orElseThrow();
            assertEquals(id, d.id());
            assertTrue(s.renew(d, lease));
            assertTrue(s.retry(d, Duration.ZERO));
            assertFalse(s.ack(d));
            StorageEngine.Delivery retry = s.claim(topic, grp, lease).orElseThrow();
            assertEquals(id, retry.id());
            assertTrue(s.ack(retry));
            StorageEngine.Delivery second = s.claim(topic, grp, lease).orElseThrow();
            assertEquals(tail, second.id());
            assertTrue(s.ack(second));
        }
        Instant due = Instant.now().plusMillis(400);
        api.send(new Message(topic, "later").at(due));
        assertTrue(s.claim(topic, "a", lease).isEmpty());
        Thread.sleep(450);
        assertTrue(s.claim(topic, "a", lease).isPresent());

        s.subscribe("skip", "g");
        UUID poison = api.sendOrderly("skip", "key", "a");
        UUID following = api.sendOrderly("skip", "key", "b");
        DeliveryHandler skip =
                new DeliveryHandler() {
                    public boolean skipOnFailure() {
                        return true;
                    }

                    public void accept(StorageEngine.Delivery d) {
                        throw new UnprocessableMessageException("invalid");
                    }
                };
        assertTrue(new RippleWorker(s, "skip", "g", lease, Duration.ZERO, skip).poll());
        assertEquals(
                UnprocessableMessageException.class.getName(),
                s.failure(poison, "g").orElseThrow());
        StorageEngine.Delivery allowed = s.claim("skip", "g", lease).orElseThrow();
        assertEquals(following, allowed.id());
        assertTrue(s.ack(allowed));
        assertTrue(s.redrive(poison, "g"));
        StorageEngine.Delivery recovered = s.claim("skip", "g", lease).orElseThrow();
        assertEquals(poison, recovered.id());
        assertTrue(s.ack(recovered));
        verifyBatch(s, api, lease);
        cancelRace(s, api, lease);
        String load = "load";
        s.subscribe(load, "g");
        int n = Integer.getInteger("ripple.load.messages", 240);
        if (n < 240) {
            throw new IllegalArgumentException("Minimum 240 messages");
        }
        long start = System.nanoTime();
        for (int i = 0; i < n; i++) {
            api.sendOrderly(load, "key" + (i % 12), "" + i);
        }
        long queued = System.nanoTime();
        ConcurrentHashMap<String, Integer> counts = new ConcurrentHashMap<String, Integer>();
        ExecutorService pool = Executors.newFixedThreadPool(6);
        try {
            List<Future<Void>> tasks =
                    pool.invokeAll(
                            Collections.nCopies(
                                    6,
                                    (Callable<Void>)
                                            () -> {
                                                while (true) {
                                                    Optional<StorageEngine.Delivery> claim =
                                                            s.claim(load, "g", lease);
                                                    if (claim.isEmpty()) {
                                                        return null;
                                                    }
                                                    StorageEngine.Delivery delivery = claim.get();
                                                    Message m = delivery.message();
                                                    assertEquals(
                                                            Integer.parseInt(m.payload()) / 12 + 1,
                                                            counts.merge(
                                                                    m.orderKey(), 1, Integer::sum));
                                                    assertTrue(s.ack(delivery));
                                                }
                                            }),
                            Math.max(30, n / 10),
                            TimeUnit.SECONDS);
            for (Future<Void> task : tasks) {
                task.get();
            }
            assertEquals(n, counts.values().stream().mapToInt(i -> i).sum());
            assertEquals(0, s.pending(load, "g", false));
            System.out.printf(
                    "LOAD %s count=%d append_ms=%d drain_ms=%d%n",
                    s.getClass().getSimpleName(),
                    n,
                    (queued - start) / 1_000_000,
                    (System.nanoTime() - queued) / 1_000_000);
        } finally {
            pool.shutdownNow();
        }
    }

    private static void verifyBatch(StorageEngine s, RippleTemplate api, Duration lease)
            throws Exception {
        String topic = "batch";
        s.subscribe(topic, "one");
        s.subscribe(topic, "two");
        Message head =
                new Message(topic, "head").ordered("key").at(Instant.now().plusSeconds(3600));
        Message tail = new Message(topic, "tail").ordered("key");
        assertThrows(
                IllegalStateException.class,
                () -> api.sendBatch(List.of(head, new Message("unregistered", "fail"))));
        assertEquals(0, s.pending(topic, "one", false));
        assertTrue(s.admin().messages(topic, 0, 10).isEmpty());
        List<UUID> ids =
                api.sendBatchAsync(List.of(head, tail), ForkJoinPool.commonPool())
                        .get(5, TimeUnit.SECONDS);
        assertTrue(s.claim(topic, "one", lease).isEmpty());
        assertTrue(api.cancel(ids.get(0), "one"));
        assertFalse(api.cancel(ids.get(0), "one"));
        StorageEngine.Delivery next = s.claim(topic, "one", lease).orElseThrow();
        assertEquals(ids.get(1), next.id());
        assertFalse(api.cancel(next.id(), "one"));
        assertFalse(api.reschedule(next.id(), "one", Instant.now()));
        assertTrue(s.ack(next));
        assertTrue(s.claim(topic, "two", lease).isEmpty());
        assertTrue(api.reschedule(ids.get(0), "two", Instant.now().minusSeconds(1)));
        StorageEngine.Delivery first = s.claim(topic, "two", lease).orElseThrow();
        assertEquals(ids.get(0), first.id());
        assertTrue(s.retry(first, Duration.ZERO));
        assertFalse(api.cancel(first.id(), "two"));
        for (UUID id : ids) {
            StorageEngine.Delivery d = s.claim(topic, "two", lease).orElseThrow();
            assertEquals(id, d.id());
            assertTrue(s.ack(d));
        }
    }

    private static void cancelRace(StorageEngine s, RippleTemplate api, Duration lease)
            throws Exception {
        String topic = "cancel-race";
        s.subscribe(topic, "g");
        ExecutorService pool = Executors.newFixedThreadPool(2);
        try {
            for (int i = 0; i < 12; i++) {
                UUID id = api.send(topic, "race");
                CyclicBarrier start = new CyclicBarrier(2);
                Future<Boolean> cancel =
                        pool.submit(() -> {
                            start.await(5, TimeUnit.SECONDS);
                            return api.cancel(id, "g");
                        });
                Future<Optional<StorageEngine.Delivery>> claim =
                        pool.submit(() -> {
                            start.await(5, TimeUnit.SECONDS);
                            return s.claim(topic, "g", lease);
                        });
                Optional<StorageEngine.Delivery> delivery = claim.get(10, TimeUnit.SECONDS);
                assertNotEquals(cancel.get(10, TimeUnit.SECONDS), delivery.isPresent());
                delivery.ifPresent(d -> {
                    assertEquals(id, d.id());
                    assertTrue(s.ack(d));
                });
                assertEquals(0, s.pending(topic, "g", false));
            }
        } finally {
            pool.shutdownNow();
        }
    }
}
