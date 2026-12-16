package com.ripple;

import static org.junit.jupiter.api.Assertions.*;

import com.ripple.tck.*;

import org.junit.jupiter.api.*;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.autoconfigure.jdbc.*;
import org.springframework.boot.test.context.assertj.AssertableApplicationContext;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.*;
import java.util.*;
import java.util.concurrent.*;

@EnabledIfEnvironmentVariable(named = "RIPPLE_TEST_URL", matches = ".+")
class PostgresTest {
    final ApplicationContextRunner runner =
            new ApplicationContextRunner()
                    .withConfiguration(
                            AutoConfigurations.of(
                                    DataSourceAutoConfiguration.class,
                                    DataSourceTransactionManagerAutoConfiguration.class,
                                    RippleAutoConfiguration.class))
                    .withPropertyValues(
                            "ripple.storage.type=postgresql",
                            "spring.datasource.url=" + System.getenv("RIPPLE_TEST_URL"),
                            "spring.datasource.username=ripple",
                            "spring.datasource.password=" + System.getenv("RIPPLE_TEST_PASS"));
    final Duration lease = Duration.ofSeconds(10);

    @Test
    void fifo() {
        runner.run(c -> {
            StorageEngine s = c.getBean(StorageEngine.class);
            s.subscribe("a", "g");
            UUID first = s.append(new Message("a", "1").ordered("x"));
            s.append(new Message("a", "2").ordered("x"));
            UUID other = s.append(new Message("a", "3").ordered("y"));
            StorageEngine.Delivery d = s.claim("a", "g", lease).orElseThrow();
            assertEquals(first, d.id());
            assertEquals(other, s.claim("a", "g", lease).orElseThrow().id());
            assertTrue(s.claim("a", "g", lease).isEmpty());
            assertTrue(s.retry(d, Duration.ZERO));
            StorageEngine.Delivery again = s.claim("a", "g", lease).orElseThrow();
            assertEquals(2, again.attempt());
            assertFalse(s.ack(d));
            assertTrue(s.ack(again));
            assertEquals("2", s.claim("a", "g", lease).orElseThrow().message().payload());
        });
    }

    @Test
    void delayedAndExpired() {
        runner.run(c -> {
            StorageEngine s = c.getBean(StorageEngine.class);
            s.subscribe("b", "g");
            Instant due = Instant.now().plusMillis(500);
            s.append(new Message("b", "1").ordered("k").at(due));
            s.append(new Message("b", "2").ordered("k"));
            assertTrue(s.claim("b", "g", lease).isEmpty());
            Thread.sleep(550);
            StorageEngine.Delivery d = s.claim("b", "g", Duration.ofMillis(50)).orElseThrow();
            Thread.sleep(100);
            assertFalse(s.ack(d));
            assertEquals(d.id(), s.claim("b", "g", lease).orElseThrow().id());
        });
    }

    @Test
    void concurrentGroups() {
        runner.run(c -> {
            StorageEngine s = c.getBean(StorageEngine.class);
            s.subscribe("c", "one");
            s.subscribe("c", "two");
            ExecutorService pool = Executors.newFixedThreadPool(6);
            try {
                UUID id =
                        c.getBean(RippleTemplate.class)
                                .sendAsync(new Message("c", "hi"), pool)
                                .get();
                List<Future<Boolean>> results =
                        pool.invokeAll(
                                Collections.nCopies(
                                        6,
                                        (Callable<Boolean>)
                                                () -> s.claim("c", "one", lease).isPresent()));
                int count = 0;
                for (Future<Boolean> f : results) {
                    if (f.get()) {
                        count++;
                    }
                }
                assertEquals(1, count);
                assertEquals(id, s.claim("c", "two", lease).orElseThrow().id());
            } finally {
                pool.shutdownNow();
            }
        });
    }

    @Test
    void springOutbox() {
        runner.run(c -> {
            StorageEngine s = c.getBean(StorageEngine.class);
            s.subscribe("d", "g");
            TransactionTemplate tx =
                    new TransactionTemplate(c.getBean(PlatformTransactionManager.class));
            RippleEventBridge.Outbox event =
                    new RippleEventBridge.Outbox(new Message("d", "hello"));
            tx.executeWithoutResult(status -> {
                c.publishEvent(event);
                status.setRollbackOnly();
            });
            assertTrue(s.claim("d", "g", lease).isEmpty());
            tx.executeWithoutResult(status -> c.publishEvent(event));
            assertEquals("hello", s.claim("d", "g", lease).orElseThrow().message().payload());
        });
    }

    @Test
    void workerRetriesThenAcknowledges() {
        runner.run(c -> {
            StorageEngine s = c.getBean(StorageEngine.class);
            assertThrows(IllegalStateException.class, () -> s.append(new Message("missing", "x")));
            s.subscribe("worker", "g");
            s.append(new Message("worker", "x"));
            RippleWorker worker =
                    new RippleWorker(
                            s,
                            "worker",
                            "g",
                            lease,
                            Duration.ZERO,
                            d -> {
                                if (d.attempt() == 1) {
                                    throw new IllegalArgumentException("simulated failure");
                                }
                                assertEquals(2, d.attempt());
                            });
            assertTrue(worker.poll());
            assertTrue(worker.poll());
            assertFalse(worker.poll());
        });
    }

    @Test
    void contract() {
        runner.run(c -> {
            StorageEngine s = c.getBean(StorageEngine.class);
            StoreContract.verify(s);
            assertTrue(s.purge(Instant.now()) >= 240);
            assertEquals(1, s.pending("contract", "b", false));
        });
    }

    @Test
    void automaticListenerAndRenewal() {
        runner.withBean(Subscriber.class)
                .withPropertyValues("ripple.notifications=true")
                .run(c -> {
                    StorageEngine s = c.getBean(StorageEngine.class);
                    PostgresTest.Subscriber bean = c.getBean(Subscriber.class);
                    Message event = c.getBean(RippleJson.class).message("json", new Payload(42));
                    c.publishEvent(new RippleEventBridge.Outbox(event));
                    assertTrue(bean.entered.await(3, TimeUnit.SECONDS));
                    Thread.sleep(900);
                    assertTrue(s.claim("json", "json", lease).isEmpty());
                    assertEquals(42, bean.calls.poll(3, TimeUnit.SECONDS));
                    org.awaitility.Awaitility.await()
                            .atMost(3, TimeUnit.SECONDS)
                            .until(() -> s.pending("json", "json", false) == 0);
                    assertEquals(0, s.pending("json", "json", true));
                    UUID id = s.admin().messages("json", 0, 1).get(0).id();
                    assertTrue(
                            s.admin().trace(id).stream()
                                    .anyMatch(e -> e.action().equals("TIMEOUT")));
                });
    }

    @Test
    void wakeAfterCommit() {
        runner.run(c -> {
            StorageEngine s = c.getBean(StorageEngine.class);
            s.subscribe("wake", "g");
            CountDownLatch latch = new CountDownLatch(1);
            try (AutoCloseable listener = s.listen(latch::countDown)) {
                org.awaitility.Awaitility.await()
                        .atMost(4, TimeUnit.SECONDS)
                        .until(() -> {
                            s.append(new Message("wake", "ping"));
                            return latch.await(200, TimeUnit.MILLISECONDS);
                        });
            }
        });
    }

    @Test
    void crashedConsumerRedelivery() {
        runner.run(c -> {
            StorageEngine s = c.getBean(StorageEngine.class);
            s.subscribe("crash", "g");
            UUID id = s.append(new Message("crash", "recover"));
            Process process =
                    new ProcessBuilder(
                            System.getProperty("java.home") + "/bin/java",
                            "-cp",
                            System.getProperty("java.class.path"),
                            CrashConsumer.class.getName())
                            .inheritIO()
                            .start();
            assertTrue(process.waitFor(15, TimeUnit.SECONDS));
            assertEquals(47, process.exitValue());
            Thread.sleep(800);
            StorageEngine.Delivery d = s.claim("crash", "g", lease).orElseThrow();
            assertEquals(id, d.id());
            assertEquals(2, d.attempt());
            assertTrue(s.ack(d));
        });
    }

    @Test
    void atomicBusinessWrite() {
        runner.run(c -> {
            JdbcTemplate jdbc =
                    new org.springframework.jdbc.core.JdbcTemplate(
                            c.getBean(javax.sql.DataSource.class));
            jdbc.execute("CREATE TABLE business_test(id int primary key)");
            StorageEngine s = c.getBean(StorageEngine.class);
            s.subscribe("atomic", "g");
            TransactionTemplate tx =
                    new TransactionTemplate(c.getBean(PlatformTransactionManager.class));
            for (boolean rollback : List.of(true, false)) {
                tx.executeWithoutResult(status -> {
                    jdbc.update("INSERT INTO business_test VALUES(1)");
                    c.publishEvent(new RippleEventBridge.Outbox(new Message("atomic", "ok")));
                    if (rollback) {
                        status.setRollbackOnly();
                    }
                });
                assertEquals(
                        rollback ? 0 : 1,
                        jdbc.queryForObject("SELECT count(*) FROM business_test", Integer.class));
                assertEquals(rollback ? 0 : 1, s.pending("atomic", "g", false));
            }
        });
    }

    @Test
    void administration() {
        runner.run(c -> AdminContract.check(c.getBean(StorageEngine.class)));
    }

    @Test
    void twoApplications() {
        ApplicationContextRunner app = runner.withBean(Broadcast.class);
        app.withPropertyValues("ripple.instance-id=first")
                .run(a ->
                        app.withPropertyValues("ripple.instance-id=second")
                                .run(b -> {
                                    StorageEngine store = a.getBean(StorageEngine.class);
                                    store.append(new Message("broadcast", "ignore"));
                                    store.append(
                                            new Message("broadcast", "ok").header("tag", "good"));
                                    for (AssertableApplicationContext ctx : List.of(a, b)) {
                                        assertEquals(
                                                "ok",
                                                ctx.getBean(Broadcast.class)
                                                        .received
                                                        .poll(4, TimeUnit.SECONDS));
                                    }
                                    org.awaitility.Awaitility.await()
                                            .until(() ->
                                                    store.admin().clients(Instant.EPOCH).stream()
                                                            .filter(client ->
                                                                    client.topic()
                                                                            .equals(
                                                                                    "broadcast"))
                                                            .count()
                                                    == 2);
                                }));
    }

    @Test
    void scheduledRetention() {
        runner.run(c -> {
            StorageEngine s = c.getBean(StorageEngine.class);
            s.subscribe("retained", "a");
            UUID done = s.append(new Message("retained", "done"));
            UUID waiting =
                    s.append(new Message("retained", "waiting").at(Instant.now().plusSeconds(60)));
            assertTrue(new RippleWorker(s, "retained", "a", lease, Duration.ZERO, d -> {
            }).poll());
            assertTrue(s.admin().find(done).isPresent());
            Thread.sleep(1100);
            runner.withPropertyValues("ripple.retention-seconds=1")
                    .run(cleaner -> {
                        org.awaitility.Awaitility.await()
                                .atMost(5, TimeUnit.SECONDS)
                                .until(() -> s.admin().find(done).isEmpty());
                        assertTrue(s.admin().trace(done).isEmpty());
                        assertTrue(s.admin().find(waiting).isPresent());
                    });
        });
    }

    @Test
    void migratedClient() {
        runner.withPropertyValues("ripple.max-message-bytes=8")
                .run(ctx -> {
                    assertSame(
                            ctx.getBean(com.ripple.api.SimpleProducerFactory.class),
                            ctx.getBean(com.ripple.api.SimpleConsumerFactory.class));
                    EmsClientTest.check(ctx.getBean(DefaultBroker.class));
                });
    }

    @Test
    void rocketMqDispatch() {
        runner.withBean(RetrySubscriber.class)
                .run(ctx -> {
                    RippleTemplate template = ctx.getBean(RippleTemplate.class);
                    JdbcTemplate jdbc =
                            new org.springframework.jdbc.core.JdbcTemplate(
                                    ctx.getBean(javax.sql.DataSource.class));
                    List<UUID> ids =
                            template.sendBatch(
                                    List.of(
                                            new Message("retry-level", "normal"),
                                            new Message("retry-level", "ordered").ordered("x")));
                    for (int i = 0; i < ids.size(); i++) {
                        UUID id = ids.get(i);
                        int expected = i == 0 ? 10 : 2;
                        org.awaitility.Awaitility.await()
                                .atMost(5, TimeUnit.SECONDS)
                                .ignoreException(
                                        org.springframework.dao.EmptyResultDataAccessException
                                                .class)
                                .untilAsserted(() -> {
                                    Double seconds =
                                            jdbc.queryForObject(
                                                    "SELECT extract(epoch FROM available-clock_timestamp()) FROM ripple.delivery WHERE id=? AND lease IS NULL AND attempts=1",
                                                    Double.class,
                                                    id);
                                    assertTrue(seconds > expected - 1.8 && seconds <= expected);
                                });
                    }
                });
    }

    record Payload(int value) {
    }

    static class Subscriber {
        final CountDownLatch entered = new CountDownLatch(1);
        final BlockingQueue<Integer> calls = new LinkedBlockingQueue<>();

        @RippleListener(topic = "json", group = "json", leaseMillis = 600, concurrency = 2)
        public void handle(Payload payload) throws InterruptedException {
            entered.countDown();
            Thread.sleep(1400);
            calls.add(payload.value());
        }
    }

    static class Broadcast {
        final BlockingQueue<String> received = new LinkedBlockingQueue<>();

        @RippleListener(topic = "broadcast", group = "all", broadcast = true, tag = "good")
        public void consume(String payload) {
            received.add(payload);
        }
    }

    static class RetrySubscriber {
        @RippleListener(
                topic = "retry-level",
                group = "g",
                retryMode = RetryPolicy.Mode.ROCKETMQ,
                retryMillis = 2000,
                maxRetries = 16)
        public void fail(String body) {
            throw new IllegalArgumentException("expected failure");
        }
    }

    @Test
    void batchParticipatesInBusinessTransaction() {
        runner.run(c -> {
            RippleTemplate template = c.getBean(RippleTemplate.class);
            StorageEngine store = template.storage();
            store.subscribe("tx-batch", "g");
            TransactionTemplate tx =
                    new TransactionTemplate(c.getBean(PlatformTransactionManager.class));
            List<Message> batch =
                    List.of(new Message("tx-batch", "a"), new Message("tx-batch", "b"));
            tx.executeWithoutResult(status -> {
                template.sendBatch(batch);
                assertEquals(2, store.pending("tx-batch", "g", false));
                status.setRollbackOnly();
            });
            assertEquals(0, store.pending("tx-batch", "g", false));
            tx.executeWithoutResult(status -> template.sendBatch(batch));
            assertEquals(2, store.pending("tx-batch", "g", false));
        });
    }

    static class TxConsumer {
        final org.springframework.jdbc.core.JdbcTemplate db;

        TxConsumer(javax.sql.DataSource source) {
            db = new org.springframework.jdbc.core.JdbcTemplate(source);
            db.execute("CREATE TABLE consumed_test (id text primary key)");
        }

        @RippleListener(topic = "tx-consume", group = "tx", transactional = true, maxRetries = 0)
        public void consume(StorageEngine.Delivery d) {
            db.update("INSERT INTO consumed_test VALUES (?)", d.message().payload());
            if (d.message().payload().equals("stale")) {
                db.update("UPDATE ripple.delivery SET lease=NULL WHERE id=?", d.id());
            }
        }
    }

    @Test
    void rollbackWhenAckRejected() {
        runner.withBean(TxConsumer.class)
                .run(c -> {
                    StorageEngine store = c.getBean(StorageEngine.class);
                    UUID stale = store.append(new Message("tx-consume", "stale"));
                    store.append(new Message("tx-consume", "success"));
                    org.awaitility.Awaitility.await()
                            .until(() -> store.pending("tx-consume", "tx", false) == 0);
                    assertEquals(List.of(stale), store.deadLetters("tx-consume", "tx", 10));
                    assertEquals(
                            List.of("success"),
                            c.getBean(TxConsumer.class)
                                    .db
                                    .queryForList("SELECT id FROM consumed_test", String.class));
                });
    }

    static class SequencedConsumer {
        final List<String> applied = new CopyOnWriteArrayList<>();

        @RippleListener(
                topic = "seq",
                group = "seq",
                transactional = true,
                strictSequence = true,
                retryIntervalsMillis = {300, 500, 1000, 2000})
        public void apply(String body) {
            applied.add(body);
        }
    }

    @Test
    void gapThenDuplicate() {
        runner.withBean(SequencedConsumer.class)
                .run(c -> {
                    StorageEngine store = c.getBean(StorageEngine.class);
                    List<String> received = c.getBean(SequencedConsumer.class).applied;
                    UUID second = store.append(new Message("seq", "two").sequenced("a", 2));
                    org.awaitility.Awaitility.await()
                            .until(() ->
                                    store.admin().trace(second).stream()
                                            .anyMatch(e -> e.action().equals("RETRY")));
                    assertTrue(received.isEmpty());
                    store.append(new Message("seq", "one").sequenced("a", 1));
                    store.append(new Message("seq", "duplicate").sequenced("a", 1));
                    org.awaitility.Awaitility.await()
                            .until(() -> store.pending("seq", "seq", false) == 0);
                    assertEquals(List.of("one", "two"), received);
                    assertEquals(0, store.pending("seq", "seq", true));
                });
    }
}
