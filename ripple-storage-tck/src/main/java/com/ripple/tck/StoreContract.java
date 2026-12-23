package com.ripple.tck;

import static org.junit.jupiter.api.Assertions.*;

import com.ripple.*;

import java.time.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.stream.Collectors;

public final class StoreContract {
    private static void verifyFeatures(StorageEngine store) {
        String topic = "advanced";
        store.provision(topic, "a");
        store.subscribe(topic, "a", "filter");
        store.subscribe(topic, "a", "filter");
        assertEquals(RippleFailure.Code.SUBSCRIPTION_CONFLICT, assertThrows(RippleException.class,
                () -> store.subscribe(topic, "a", "different")).code());
        assertTrue(store.admin().deleteGroup(topic, "a"));
        RippleTemplate template = new RippleTemplate(store);
        RippleConsumer consumer = template.consumer(topic, "a");
        String key = "item&x=1+%";
        UUID id = template.send(new Message(topic, "v").businessKey(key).header("traceId", key));
        RippleAdmin admin = store.admin();
        assertEquals(id, admin.byBusinessKey(topic, key, 0, 1).get(0).id());
        assertEquals(id, admin.byTraceId(topic, key, 0, 1).get(0).id());
        assertTrue(admin.byTraceId(topic, "item", 0, 1).isEmpty());
        Duration lease = Duration.ofSeconds(10);
        StorageEngine.Delivery first = consumer.receive(1, lease).get(0);
        assertTrue(consumer.renew(first, lease));
        assertTrue(consumer.retry(first));
        StorageEngine.Delivery second = consumer.receive(1, lease).get(0);
        assertFalse(consumer.ack(first));
        assertTrue(consumer.ack(second));
        assertEquals(1, admin.resetAt(topic, "a", Instant.EPOCH));
        assertEquals(0, admin.resetAt(topic, "a", Instant.now().plusSeconds(60)));
        ReplyStore replies = admin.replies();
        replies.reserve(id, System.currentTimeMillis() + 10000);
        assertTrue(replies.respond(id, "ok"));
        assertFalse(replies.respond(id, "second"));
        assertEquals("ok", replies.read(id).orElseThrow(NoSuchElementException::new));
        replies.release(id);
        assertFalse(replies.read(id).isPresent());
    }

    private static void verifyConcurrentContracts(StorageEngine store) throws Exception {
        String topic = "registration-race";
        store.provision(topic, "g");
        CyclicBarrier barrier = new CyclicBarrier(2);
        ExecutorService pool = Executors.newFixedThreadPool(2);
        try {
            List<Future<Boolean>> results = new ArrayList<>();
            for (String filter : Arrays.asList("one", "two")) {
                results.add(pool.submit(() -> {
                    barrier.await(5, TimeUnit.SECONDS);
                    try {
                        store.subscribe(topic, "g", filter);
                        return true;
                    } catch (RippleException failure) {
                        assertEquals(RippleFailure.Code.SUBSCRIPTION_CONFLICT, failure.code());
                        return false;
                    }
                }));
            }
            assertNotEquals(results.get(0).get(10, TimeUnit.SECONDS),
                    results.get(1).get(10, TimeUnit.SECONDS));
        } finally {
            pool.shutdownNow();
        }
    }

    public static void verify(StorageEngine s) throws Exception {
        Duration lease = Duration.ofSeconds(10);
        RippleTemplate api = new RippleTemplate(s);
        verifyFeatures(s);
        verifyConcurrentContracts(s);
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
        assertEquals(Collections.singletonList(id), s.deadLetters(topic, "a", 10));
        assertTrue(s.deadLetters(topic, "b", 10).isEmpty());
        assertFalse(s.failure(id, "b").isPresent());
        assertThrows(IllegalArgumentException.class, () -> s.deadLetters(topic, "a", 0));
        assertFalse(s.claim(topic, "a", lease).isPresent());
        assertEquals(1, s.pending(topic, "a", true));
        assertEquals(2, s.pending(topic, "b", false));
        assertTrue(s.redrive(id, "a"));
        assertFalse(s.redrive(id, "a"));
        for (String grp : Arrays.asList("a", "b")) {
            StorageEngine.Delivery d = s.claim(topic, grp, lease).orElseThrow(NoSuchElementException::new);
            assertEquals(id, d.id());
            assertTrue(s.renew(d, lease));
            assertTrue(s.retry(d, Duration.ZERO));
            assertFalse(s.ack(d));
            StorageEngine.Delivery retry = s.claim(topic, grp, lease).orElseThrow(NoSuchElementException::new);
            assertEquals(id, retry.id());
            assertFalse(s.renew(d, lease));
            assertFalse(s.retry(d, Duration.ZERO));
            assertFalse(s.fail(d, true, "stale"));
            assertFalse(s.failure(id, grp).isPresent());
            assertEquals(0, s.pending(topic, grp, true));
            assertTrue(s.ack(retry));
            StorageEngine.Delivery second = s.claim(topic, grp, lease).orElseThrow(NoSuchElementException::new);
            assertEquals(tail, second.id());
            assertTrue(s.ack(second));
        }
        Instant due = Instant.now().plusMillis(400);
        api.send(new Message(topic, "later").at(due));
        assertFalse(s.claim(topic, "a", lease).isPresent());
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
                s.failure(poison, "g").orElseThrow(NoSuchElementException::new));
        StorageEngine.Delivery allowed = s.claim("skip", "g", lease).orElseThrow(NoSuchElementException::new);
        assertEquals(following, allowed.id());
        assertFalse(s.redrive(poison, "g"));
        assertTrue(s.ack(allowed));
        assertTrue(s.redrive(poison, "g"));
        StorageEngine.Delivery recovered = s.claim("skip", "g", lease).orElseThrow(NoSuchElementException::new);
        assertEquals(poison, recovered.id());
        assertTrue(s.ack(recovered));
        verifyBatch(s, api, lease);
        verifyDedup(s, lease);
        verifyLeaseTakeover(s, lease);
        cancelRace(s, api, lease);
        load(s, s, false);
    }

    public static void verifyBatchClaims(StorageEngine store, StorageEngine peer) throws Exception {
        String topic = "batch-claim";
        Duration lease = Duration.ofSeconds(10);
        store.subscribe(topic, "g");
        assertThrows(IllegalArgumentException.class, () -> store.claimBatch(topic, "g", lease, 0));
        assertThrows(IllegalArgumentException.class, () -> store.claimBatch(topic, "g", lease, 257));
        Message first = new Message(topic, "first").ordered("key");
        Message second = new Message(topic, "second").ordered("key").businessKey("only-once");
        Message normal = new Message(topic, "plain");
        List<UUID> ids = store.appendBatch(Arrays.asList(first, second, second, normal,
                normal.at(Instant.now().plusSeconds(3600))));
        assertEquals(ids.get(1), ids.get(2));
        List<StorageEngine.Delivery> claimed = peer.claimBatch(topic, "g", lease, 8);
        assertEquals(2, claimed.size());
        assertEquals(new HashSet<>(Arrays.asList(ids.get(0), ids.get(3))),
                new HashSet<>(Arrays.asList(claimed.get(0).id(), claimed.get(1).id())));
        assertNotEquals(claimed.get(0).lease(), claimed.get(1).lease());
        assertTrue(store.claimBatch(topic, "g", lease, 8).isEmpty());
        for (StorageEngine.Delivery delivery : claimed) {
            assertTrue(peer.ack(delivery));
        }
        StorageEngine.Delivery tail = store.claim(topic, "g", lease).orElseThrow(NoSuchElementException::new);
        assertEquals(ids.get(1), tail.id());
        assertTrue(store.ack(tail));
        assertTrue(store.cancel(ids.get(4), "g"));
        load(store, peer, true);
    }

    private static void load(StorageEngine s, StorageEngine peer, boolean batch) throws Exception {
        String load = batch ? "load-batch" : "load";
        RippleTemplate api = new RippleTemplate(s);
        Duration lease = Duration.ofSeconds(10);
        s.subscribe(load, "g");
        int n = Integer.getInteger("ripple.load.messages", 240);
        if (n < 240) {
            throw new IllegalArgumentException("Minimum 240 messages");
        }
        long start = System.nanoTime();
        List<Message> buffer = new ArrayList<>();
        for (int i = 0; i < n; i++) {
            if (!batch) {
                api.sendOrderly(load, "key" + (i % 12), "" + i);
            } else {
                buffer.add(new Message(load, "" + i).ordered("key" + (i % 12)));
                if (buffer.size() == 128 || i + 1 == n) {
                    assertEquals(buffer.size(), api.sendBatch(buffer).size());
                    buffer.clear();
                }
            }
        }
        long queued = System.nanoTime();
        ConcurrentHashMap<String, Integer> counts = new ConcurrentHashMap<String, Integer>();
        ExecutorService pool = Executors.newFixedThreadPool(6);
        try {
            List<Callable<Void>> readers = new ArrayList<>();
            CyclicBarrier startReaders = new CyclicBarrier(6);
            Set<UUID> seen = ConcurrentHashMap.newKeySet();
            for (int i = 0; i < 6; i++) {
                StorageEngine reader = i % 2 == 0 ? s : peer;
                readers.add(() -> {
                    startReaders.await(5, TimeUnit.SECONDS);
                    while (true) {
                        List<StorageEngine.Delivery> deliveries = batch
                                ? reader.claimBatch(load, "g", lease, 8)
                                : reader.claim(load, "g", lease)
                                        .map(Collections::singletonList)
                                        .orElseGet(Collections::emptyList);
                        if (deliveries.isEmpty()) {
                            return null;
                        }
                        assertTrue(deliveries.size() <= 8);
                        for (StorageEngine.Delivery delivery : deliveries) {
                            assertTrue(seen.add(delivery.id()));
                            Message m = delivery.message();
                            assertEquals(Integer.parseInt(m.payload()) / 12 + 1,
                                    counts.merge(m.orderKey(), 1, Integer::sum));
                            assertTrue(reader.ack(delivery));
                        }
                    }
                });
            }
            List<Future<Void>> tasks = pool.invokeAll(readers, Math.max(30, n / 10), TimeUnit.SECONDS);
            for (Future<Void> task : tasks) {
                task.get();
            }
            assertEquals(n, counts.values().stream().mapToInt(i -> i).sum());
            assertEquals(0, s.pending(load, "g", false));
            System.out.printf(
                    "LOAD %s batch=%b count=%d append_ms=%d drain_ms=%d%n",
                    s.getClass().getSimpleName(),
                    batch,
                    n,
                    (queued - start) / 1_000_000,
                    (System.nanoTime() - queued) / 1_000_000);
        } finally {
            pool.shutdownNow();
        }
    }

    private static void verifyLeaseTakeover(StorageEngine store, Duration lease)
            throws InterruptedException {
        String topic = "lease-takeover";
        store.subscribe(topic, "g");
        UUID head = store.append(new Message(topic, "head").ordered("key"));
        UUID tail = store.append(new Message(topic, "tail").ordered("key"));
        StorageEngine.Delivery stale =
                store.claim(topic, "g", Duration.ofMillis(100)).orElseThrow(NoSuchElementException::new);
        assertEquals(head, stale.id());
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        Optional<StorageEngine.Delivery> next;
        do {
            Thread.sleep(15);
            next = store.claim(topic, "g", lease);
        } while (!next.isPresent() && System.nanoTime() < deadline);
        StorageEngine.Delivery owner = next.orElseThrow(NoSuchElementException::new);
        assertEquals(head, owner.id());
        assertEquals(2, owner.attempt());
        assertNotEquals(stale.lease(), owner.lease());
        assertFalse(store.renew(stale, lease));
        assertFalse(store.retry(stale, Duration.ZERO));
        assertFalse(store.fail(stale, true, "stale"));
        assertFalse(store.deadLetter(stale));
        assertFalse(store.ack(stale));
        assertFalse(store.claim(topic, "g", lease).isPresent());
        assertTrue(store.ack(owner));
        StorageEngine.Delivery last = store.claim(topic, "g", lease).orElseThrow(NoSuchElementException::new);
        assertEquals(tail, last.id());
        assertTrue(store.ack(last));
    }

    private static void verifyDedup(StorageEngine store, Duration lease) throws Exception {
        store.subscribe("dedup", "g");
        Message message = new Message("dedup", "first").businessKey("order-1");
        assertThrows(RuntimeException.class, () -> store.appendBatch(
                Arrays.asList(message, new Message("no-dedup-sub", "fail"))));
        ExecutorService pool = Executors.newFixedThreadPool(4);
        try {
            CyclicBarrier barrier = new CyclicBarrier(4);
            Callable<UUID> send = () -> {
                barrier.await(5, TimeUnit.SECONDS);
                return store.append(message);
            };
            List<Future<UUID>> results = pool.invokeAll(Arrays.asList(send, send, send, send));
            UUID id = results.get(0).get();
            for (Future<UUID> result : results) {
                assertEquals(id, result.get());
            }
            assertEquals(Arrays.asList(id, id), store.appendBatch(Arrays.asList(message, message)));
            assertEquals(1, store.pending("dedup", "g", false));
            assertTrue(store.ack(store.claim("dedup", "g", lease).orElseThrow(NoSuchElementException::new)));
            assertEquals(id, store.append(message));
            assertEquals(0, store.pending("dedup", "g", false));
            assertEquals(1, store.admin().messages("dedup", 0, 10).size());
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
                () -> api.sendBatch(Arrays.asList(head, new Message("unregistered", "fail"))));
        assertEquals(0, s.pending(topic, "one", false));
        assertTrue(s.admin().messages(topic, 0, 10).isEmpty());
        List<UUID> ids =
                api.sendBatchAsync(Arrays.asList(head, tail), ForkJoinPool.commonPool())
                        .get(5, TimeUnit.SECONDS);
        assertFalse(s.claim(topic, "one", lease).isPresent());
        assertTrue(api.cancel(ids.get(0), "one"));
        assertFalse(api.cancel(ids.get(0), "one"));
        StorageEngine.Delivery next = s.claim(topic, "one", lease).orElseThrow(NoSuchElementException::new);
        assertEquals(ids.get(1), next.id());
        assertFalse(api.cancel(next.id(), "one"));
        assertFalse(api.reschedule(next.id(), "one", Instant.now()));
        assertTrue(s.ack(next));
        assertFalse(s.claim(topic, "two", lease).isPresent());
        assertTrue(api.reschedule(ids.get(0), "two", Instant.now().minusSeconds(1)));
        StorageEngine.Delivery first = s.claim(topic, "two", lease).orElseThrow(NoSuchElementException::new);
        assertEquals(ids.get(0), first.id());
        assertTrue(s.retry(first, Duration.ZERO));
        assertFalse(api.cancel(first.id(), "two"));
        for (UUID id : ids) {
            StorageEngine.Delivery d = s.claim(topic, "two", lease).orElseThrow(NoSuchElementException::new);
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
