package com.ripple;

import static org.junit.jupiter.api.Assertions.*;

import com.ripple.api.SimpleConsumerFactory;
import com.ripple.api.SimpleProducerFactory;
import com.ripple.tck.*;

import org.awaitility.Awaitility;
import org.junit.jupiter.api.*;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.autoconfigure.jdbc.*;
import org.springframework.boot.test.context.assertj.AssertableApplicationContext;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.event.SimpleApplicationEventMulticaster;
import org.springframework.dao.EmptyResultDataAccessException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import java.sql.Connection;
import java.time.*;
import java.util.*;
import java.util.concurrent.*;

import javax.sql.DataSource;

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
    void poolReserveProtectsSettlement() {
        runner.withPropertyValues("spring.datasource.hikari.maximum-pool-size=2",
                "ripple.flow.reserve-connections=1").run(ctx -> {
            RippleTemplate template = ctx.getBean(RippleTemplate.class);
            RippleConsumer consumer = template.consumer("pool-guard", "g");
            template.send("pool-guard", "first");
            StorageEngine.Delivery delivery = consumer.receive(1, lease).get(0);
            try (Connection held = ctx.getBean(DataSource.class).getConnection()) {
                assertFalse(held.isClosed());
                assertEquals(RippleFailure.Code.BACKPRESSURE,
                        assertThrows(RippleException.class, () -> template.send("pool-guard", "second")).code());
                assertTrue(consumer.receive(1, lease).isEmpty());
                assertEquals(1, template.broker().flow().deferredClaims());
                assertTrue(consumer.ack(delivery));
            }
            TransactionTemplate tx = new TransactionTemplate(ctx.getBean(PlatformTransactionManager.class));
            tx.executeWithoutResult(status -> {
                template.send("pool-guard", "rolled back");
                status.setRollbackOnly();
            });
            assertTrue(consumer.receive(1, lease).isEmpty());
            template.send("pool-guard", "third");
            assertTrue(consumer.ack(consumer.receive(1, lease).get(0)));
        });
    }

    @Test
    void producerPolicyKeepsExternalTransaction() {
        runner.withPropertyValues("ripple.producer.send-timeout-millis=1000",
                "ripple.producer.max-retries=2", "ripple.storage.compression-threshold-bytes=128")
                .run(ctx -> {
                    RippleTemplate template = ctx.getBean(RippleTemplate.class);
                    StorageEngine store = template.storage();
                    store.subscribe("producer-tx", "g");
                    TransactionTemplate tx = new TransactionTemplate(ctx.getBean(PlatformTransactionManager.class));
                    Message message = new Message("producer-tx", "payload".repeat(500)).businessKey("order");
                    tx.executeWithoutResult(status -> {
                        template.send(message);
                        status.setRollbackOnly();
                    });
                    assertEquals(0, store.pending("producer-tx", "g", false));
                    UUID id = template.send(message);
                    assertEquals(message, store.admin().find(id).orElseThrow().message());
                });
    }

    @Test
    void redriveDoesNotBlockOtherSubscriptions() {
        runner.run(ctx -> {
            StorageEngine store = ctx.getBean(StorageEngine.class);
            TransactionTemplate tx = new TransactionTemplate(ctx.getBean(PlatformTransactionManager.class));
            store.subscribe("locked", "a");
            store.subscribe("locked", "b");
            UUID id = store.append(new Message("locked", "payload"));
            assertTrue(store.deadLetter(store.claim("locked", "a", lease).orElseThrow()));
            tx.executeWithoutResult(status -> {
                assertTrue(store.redrive(id, "a"));
                CompletableFuture<Boolean> other = CompletableFuture.supplyAsync(() ->
                        store.claim("locked", "b", lease).isPresent());
                assertTrue(other.orTimeout(3, TimeUnit.SECONDS).join());
            });
        });
    }

    @Test
    void preparingLocksTopicUntilDecisionIsVisible() {
        runner.run(ctx -> {
            StorageEngine store = ctx.getBean(StorageEngine.class);
            TransactionTemplate tx = new TransactionTemplate(ctx.getBean(PlatformTransactionManager.class));
            String topic = "delete-race";
            store.admin().createTopic(topic);
            CompletableFuture<Boolean> deleted = new CompletableFuture<>();
            UUID id = tx.execute(status -> {
                UUID pending = store.transactions().prepare(new Message(topic, "held"), lease);
                deleted.completeAsync(() -> store.admin().deleteTopic(topic));
                assertThrows(TimeoutException.class, () -> deleted.get(200, TimeUnit.MILLISECONDS));
                return pending;
            });
            assertFalse(deleted.get(5, TimeUnit.SECONDS));
            store.transactions().resolve(id, MessageTransactions.State.ROLLED_BACK, null);
            assertTrue(store.admin().deleteTopic(topic));
        });
    }

    @Test
    void poolWithoutAutoCommit() {
        runner.withPropertyValues("spring.datasource.hikari.auto-commit=false").run(ctx -> {
            StorageEngine store = ctx.getBean(StorageEngine.class);
            String topic = "pool-manual";
            Duration timeout = Duration.ofSeconds(30);
            store.subscribe(topic, "g");
            UUID id = store.append(new Message(topic, "payload"));
            StorageEngine.Delivery first = store.claim(topic, "g", timeout).orElseThrow();
            assertEquals(id, first.id());
            assertTrue(store.claim(topic, "g", timeout).isEmpty());
            Thread.sleep(20);
            Instant cutoff = Instant.now();
            TransactionTemplate tx = new TransactionTemplate(
                    new DataSourceTransactionManager(ctx.getBean(DataSource.class)));
            tx.executeWithoutResult(status -> {
                assertTrue(store.beginConsumption(first, "retained"));
                assertTrue(store.ack(first));
            });
            assertEquals(0, store.pending(topic, "g", false));
            store.purge(cutoff);
            assertTrue(store.admin().messages(topic, 0, 10).isEmpty());
            store.append(new Message(topic, "duplicate"));
            StorageEngine.Delivery duplicate = store.claim(topic, "g", timeout).orElseThrow();
            tx.executeWithoutResult(status -> {
                assertFalse(store.beginConsumption(duplicate, "retained"));
                status.setRollbackOnly();
            });
            Thread.sleep(20);
            store.purge(Instant.now());
            tx.executeWithoutResult(status -> {
                assertTrue(store.beginConsumption(duplicate, "retained"));
                assertTrue(store.ack(duplicate));
            });
        });
    }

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
        runner.withBean("applicationEventMulticaster", SimpleApplicationEventMulticaster.class, () -> {
            SimpleApplicationEventMulticaster events = new SimpleApplicationEventMulticaster();
            events.setTaskExecutor(new ConcurrentLinkedQueue<Runnable>()::add);
            return events;
        }).run(c -> {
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
            StoreContract.verifyBatchClaims(s, new PostgresStorage(c.getBean(DataSource.class)));
            TransactionContract.verify(s, new PostgresStorage(c.getBean(DataSource.class)));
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
                    Awaitility.await()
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
                Awaitility.await()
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
            JdbcTemplate db = new JdbcTemplate(c.getBean(DataSource.class));
            db.execute("CREATE TABLE crash_effect (id uuid primary key)");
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
            try {
                assertTrue(process.waitFor(15, TimeUnit.SECONDS));
                assertEquals(47, process.exitValue());
            } finally {
                process.destroyForcibly();
            }
            assertEquals(0, db.queryForObject("SELECT count(*) FROM crash_effect", Integer.class));
            Optional<StorageEngine.Delivery> claim = Awaitility.await().until(
                    () -> s.claim("crash", "g", lease), Optional::isPresent);
            StorageEngine.Delivery d = claim.orElseThrow();
            assertEquals(id, d.id());
            assertEquals(2, d.attempt());
            TransactionTemplate tx = new TransactionTemplate(c.getBean(PlatformTransactionManager.class));
            tx.executeWithoutResult(status -> {
                assertTrue(s.beginConsumption(d, "crash-key"));
                db.update("INSERT INTO crash_effect VALUES (?)", d.id());
                assertTrue(s.ack(d));
            });
            assertEquals(List.of(id), db.queryForList("SELECT id FROM crash_effect", UUID.class));
            assertEquals(0, s.pending("crash", "g", false));
        });
    }

    @Test
    void atomicBusinessWrite() {
        runner.run(c -> {
            JdbcTemplate jdbc =
                    new JdbcTemplate(
                            c.getBean(DataSource.class));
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
                                    Awaitility.await()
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
                        Awaitility.await()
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
                            ctx.getBean(SimpleProducerFactory.class),
                            ctx.getBean(SimpleConsumerFactory.class));
                    SimpleClientTest.check(ctx.getBean(DefaultBroker.class));
                });
    }

    @Test
    void rocketMqDispatch() {
        runner.withBean(RetrySubscriber.class)
                .run(ctx -> {
                    RippleTemplate template = ctx.getBean(RippleTemplate.class);
                    JdbcTemplate jdbc =
                            new JdbcTemplate(
                                    ctx.getBean(DataSource.class));
                    List<UUID> ids =
                            template.sendBatch(
                                    List.of(
                                            new Message("retry-level", "normal"),
                                            new Message("retry-level", "ordered").ordered("x")));
                    for (int i = 0; i < ids.size(); i++) {
                        UUID id = ids.get(i);
                        int expected = i == 0 ? 10 : 2;
                        Awaitility.await()
                                .atMost(5, TimeUnit.SECONDS)
                                .ignoreException(
                                        EmptyResultDataAccessException.class)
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

    static class DedupConsumer {
        final List<String> received = new CopyOnWriteArrayList<>();

        @RippleListener(topic = "dedup-listener", group = "orders", concurrency = 2,
                idempotent = true, idempotentKey = "#order.orderId", maxRetries = 0)
        public void consume(String body) {
            if (body.contains("fail")) {
                throw new IllegalStateException("rollback");
            }
            received.add(body);
        }
    }

    @Test
    void dedupAfterRollback() {
        runner.withBean(DedupConsumer.class).run(ctx -> {
            StorageEngine store = ctx.getBean(StorageEngine.class);
            String topic = "dedup-listener";
            store.append(new Message(topic, "{\"orderId\":1,\"fail\":true}"));
            Awaitility.await().until(() -> store.pending(topic, "orders", true) == 1);
            Message success = new Message(topic, "{\"orderId\":1}");
            store.appendBatch(List.of(success, success, success));
            Awaitility.await().until(() -> store.pending(topic, "orders", false) == 0);
            assertEquals(List.of(success.payload()), ctx.getBean(DedupConsumer.class).received);
            assertEquals(1, store.pending(topic, "orders", true));
        });
    }

    static class AckRetryConsumer {
        final JdbcTemplate db;

        AckRetryConsumer(DataSource source) {
            db = new JdbcTemplate(source);
            db.execute("CREATE TABLE ack_retry_effect (id uuid PRIMARY KEY, attempt int)");
        }

        @RippleListener(topic = "ack-retry", group = "tx", idempotent = true,
                maxRetries = 1, retryMillis = 10)
        public void consume(StorageEngine.Delivery delivery) {
            db.update("INSERT INTO ack_retry_effect VALUES (?, ?)", delivery.id(), delivery.attempt());
            if (delivery.attempt() == 1) {
                db.update("UPDATE ripple.delivery SET lease=NULL WHERE id=?", delivery.id());
            }
        }
    }

    @Test
    void rejectedAckRollsBackDedupAndBusinessWriteBeforeRetry() {
        runner.withBean(AckRetryConsumer.class).run(ctx -> {
            StorageEngine store = ctx.getBean(StorageEngine.class);
            UUID id = store.append(new Message("ack-retry", "retry"));
            Awaitility.await().until(() -> store.pending("ack-retry", "tx", false) == 0);
            assertEquals(0, store.pending("ack-retry", "tx", true));
            JdbcTemplate db = ctx.getBean(AckRetryConsumer.class).db;
            assertEquals(List.of(2), db.queryForList(
                    "SELECT attempt FROM ack_retry_effect WHERE id=?", Integer.class, id));
        });
    }

    @Test
    void commitJoinsBusinessTransaction() {
        runner.run(ctx -> {
            RippleTemplate template = ctx.getBean(RippleTemplate.class);
            template.storage().subscribe("half-tx", "g");
            UUID tx = template.prepare(new Message("half-tx", "ok"), Duration.ofMinutes(1));
            TransactionTemplate business = new TransactionTemplate(ctx.getBean(PlatformTransactionManager.class));
            business.executeWithoutResult(status -> {
                template.commit(tx);
                assertEquals(1, template.storage().pending("half-tx", "g", false));
                status.setRollbackOnly();
            });
            assertEquals(0, template.storage().pending("half-tx", "g", false));
            assertEquals(MessageTransactions.State.PREPARED, template.transactionStatus(tx).state());
            business.executeWithoutResult(status -> template.commit(tx));
            assertEquals(1, template.storage().pending("half-tx", "g", false));
        });
    }

    @Test
    void recoverPreparedAfterRestart() {
        UUID[] prepared = new UUID[1];
        runner.run(ctx -> {
            RippleTemplate template = ctx.getBean(RippleTemplate.class);
            template.storage().subscribe("half-recover", "g");
            prepared[0] = template.prepare(new Message("half-recover", "recover"), Duration.ofMillis(5));
        });
        runner.withPropertyValues("ripple.transaction.poll-millis=20", "ripple.transaction.retry-millis=50")
                .withBean(TransactionChecker.class, () -> new TransactionChecker() {
                    @Override
                    public String topic() {
                        return "half-recover";
                    }

                    @Override
                    public Decision check(MessageTransactions.Check check) {
                        return switch (check.attempt()) {
                            case 1 -> throw new IllegalStateException("Temporary outage");
                            case 2 -> Decision.UNKNOWN;
                            default -> Decision.COMMIT;
                        };
                    }
                }).run(ctx -> {
                    RippleTemplate template = ctx.getBean(RippleTemplate.class);
                    Awaitility.await().until(() -> template.storage().pending("half-recover", "g", false) == 1);
                    MessageTransactions.Status status = template.transactionStatus(prepared[0]);
                    assertEquals(MessageTransactions.State.COMMITTED, status.state());
                    assertEquals(3, status.checks());
                    assertEquals(status.messageId(), template.commit(prepared[0]));
                });
    }

    static class TxConsumer {
        final JdbcTemplate db;

        TxConsumer(DataSource source) {
            db = new JdbcTemplate(source);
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
                    Awaitility.await()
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
                    Awaitility.await()
                            .until(() ->
                                    store.admin().trace(second).stream()
                                            .anyMatch(e -> e.action().equals("RETRY")));
                    assertTrue(received.isEmpty());
                    store.append(new Message("seq", "one").sequenced("a", 1));
                    store.append(new Message("seq", "duplicate").sequenced("a", 1));
                    Awaitility.await()
                            .until(() -> store.pending("seq", "seq", false) == 0);
                    assertEquals(List.of("one", "two"), received);
                    assertEquals(0, store.pending("seq", "seq", true));
                });
    }

    @Test
    void verifySchemaFailsFastOnMissingObjects() {
        runner.run(c -> {
            StorageEngine store = c.getBean(StorageEngine.class);
            assertDoesNotThrow(store::verifySchema);
            JdbcTemplate db = new JdbcTemplate(c.getBean(DataSource.class));
            db.execute("DROP INDEX ripple.ripple_events_stamp");
            try {
                RippleException error = assertThrows(RippleException.class, store::verifySchema);
                assertEquals(RippleFailure.Code.STORAGE, error.code());
                assertTrue(error.getMessage().contains("ripple_events_stamp"), error.getMessage());
                assertTrue(error.getMessage().contains("ripple.sql"), error.getMessage());
                runner.run(failed -> {
                    Throwable cause = failed.getStartupFailure();
                    while (cause != null && !(cause instanceof RippleException)) {
                        cause = cause.getCause();
                    }
                    RippleException startup = assertInstanceOf(RippleException.class, cause);
                    assertEquals(RippleFailure.Code.STORAGE, startup.code());
                    assertTrue(startup.getMessage().contains("ripple_events_stamp"));
                });
                runner.withPropertyValues("ripple.storage.verify-schema=false")
                        .run(skipped -> assertNull(skipped.getStartupFailure()));
            } finally {
                db.execute("CREATE INDEX IF NOT EXISTS ripple_events_stamp ON ripple.events(stamp)");
            }
        });
    }
}
