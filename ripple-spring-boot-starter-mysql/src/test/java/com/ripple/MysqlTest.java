package com.ripple;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

import com.ripple.redis.*;
import com.ripple.tck.*;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.autoconfigure.jdbc.DataSourceAutoConfiguration;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.Duration;
import java.time.Instant;
import java.util.UUID;
import java.util.concurrent.*;

import javax.sql.DataSource;

@EnabledIfEnvironmentVariable(named = "RIPPLE_MYSQL_TEST_URL", matches = ".+")
class MysqlTest {
    private ApplicationContextRunner context() {
        return new ApplicationContextRunner()
                .withConfiguration(
                        AutoConfigurations.of(
                                DataSourceAutoConfiguration.class,
                                RippleAutoConfiguration.class,
                                MysqlRedisConfiguration.class))
                .withPropertyValues(
                        "spring.datasource.url=" + System.getenv("RIPPLE_MYSQL_TEST_URL"),
                        "spring.datasource.username=ripple",
                        "spring.datasource.password=" + System.getenv("RIPPLE_MYSQL_TEST_PASS"));
    }

    @Test
    void poolWithoutAutoCommit() {
        context().withPropertyValues("spring.datasource.hikari.auto-commit=false").run(ctx -> {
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
    void lostNotificationsDoNotFailCommittedSends() {
        context().run(ctx -> {
            MysqlCoordination unavailable = mock(MysqlCoordination.class);
            when(unavailable.listen(any())).thenThrow(new IllegalStateException("offline"));
            doThrow(new IllegalStateException("offline")).when(unavailable).signal();
            MysqlStorage store = new MysqlStorage(ctx.getBean(DataSource.class), unavailable);
            store.subscribe("lost-wake", "g");
            try (AutoCloseable ignored = store.listen(() -> fail("Unexpected wake"))) {
                Message message = new Message("lost-wake", "payload");
                UUID id = store.append(message);
                StorageEngine.Delivery delivery =
                        store.claim("lost-wake", "g", Duration.ofSeconds(5)).orElseThrow();
                assertEquals(id, delivery.id());
                assertTrue(store.ack(delivery));
                assertEquals(0, store.pending("lost-wake", "g", false));
                verify(unavailable).signal();
            }
        });
    }

    @Test
    void notifyOnlyOnFirstTransactionCommit() {
        context().run(ctx -> {
            MysqlCoordination coordination = mock(MysqlCoordination.class);
            MysqlStorage store = new MysqlStorage(ctx.getBean(DataSource.class), coordination);
            store.subscribe("half-wake", "g");
            RippleTemplate template = new RippleTemplate(store);
            Message message = new Message("half-wake", "payload");
            UUID tx = template.prepare(message, Duration.ofMinutes(1));
            template.rollback(template.prepare(message, Duration.ofMinutes(1)));
            verifyNoInteractions(coordination);
            UUID id = template.commit(tx);
            assertEquals(id, template.commit(tx));
            verify(coordination, times(1)).signal();
        });
    }

    @Test
    void mysql() {
        context()
                .run(ctx -> {
                    MysqlStorage store = ctx.getBean(MysqlStorage.class);
                    StoreContract.verify(store);
                    StoreContract.verifyBatchClaims(store, new MysqlStorage(ctx.getBean(DataSource.class)));
                    TransactionContract.verify(store, new MysqlStorage(ctx.getBean(DataSource.class)));
                    AdminContract.check(store);
                    TransactionTemplate tx =
                            new TransactionTemplate(
                                    new DataSourceTransactionManager(
                                            ctx.getBean(DataSource.class)));
                    store.subscribe("tx", "g");
                    tx.executeWithoutResult(status -> {
                        store.append(new Message("tx", "rollback"));
                        status.setRollbackOnly();
                    });
                    assertEquals(0, store.pending("tx", "g", false));
                    store.append(new Message("tx", "commit"));
                    StorageEngine.Delivery delivery =
                            store.claim("tx", "g", Duration.ofSeconds(10)).orElseThrow();
                    tx.executeWithoutResult(status -> {
                        assertTrue(store.beginConsumption(delivery, "order"));
                        assertTrue(store.advanceSequence(delivery, "k", 1));
                        assertTrue(store.ack(delivery));
                        status.setRollbackOnly();
                    });
                    tx.executeWithoutResult(status -> {
                        assertTrue(store.advanceSequence(delivery, "k", 1));
                        assertTrue(store.beginConsumption(delivery, "order"));
                        assertFalse(store.beginConsumption(delivery, "order"));
                        assertFalse(store.advanceSequence(delivery, "k", 1));
                        assertThrows(
                                IllegalStateException.class,
                                () -> store.advanceSequence(delivery, "k", 3));
                        assertTrue(store.ack(delivery));
                    });
                });
    }

    @Test
    @EnabledIfEnvironmentVariable(named = "RIPPLE_REDIS_TEST_URL", matches = ".+")
    void redis() {
        ApplicationContextRunner runner =
                context()
                        .withPropertyValues(
                                "ripple.storage.mysql.redis-url="
                                + System.getenv("RIPPLE_REDIS_TEST_URL"),
                                "ripple.storage.mysql.redis-password="
                                + System.getenv("RIPPLE_REDIS_TEST_PASS"),
                                "ripple.notifications=true");
        runner.run(ctx -> {
            RedisSupport redis = ctx.getBean(RedisSupport.class);
            redis.set("test", "ok");
            assertEquals("ok", redis.get("test"));
            redis.delete("test");
            assertNull(redis.get("test"));
            RedisClient.AtomicLong counter = redis.getAtomicLong("test");
            long start = counter.get();
            assertEquals(start + 2, counter.incrementAndGet(2));
            assertEquals(start + 3, counter.incrementAndGet());
            assertTrue(
                    redis.lockAndExecute(
                            () ->
                                    CompletableFuture.supplyAsync(
                                                    () -> {
                                                        assertThrows(
                                                                LockFailException.class,
                                                                () ->
                                                                        redis.lockAndExecute(
                                                                                () -> true, "test",
                                                                                0));
                                                        return true;
                                                    })
                                            .join(),
                            "test",
                            1));
            StorageEngine store = ctx.getBean(StorageEngine.class);
            store.subscribe("notify", "g");
            CountDownLatch wake = new CountDownLatch(1);
            try (AutoCloseable listener = store.listen(wake::countDown)) {
                runner.run(other -> {
                    StorageEngine sender = other.getBean(StorageEngine.class);
                    TransactionTemplate tx =
                            new TransactionTemplate(
                                    new DataSourceTransactionManager(
                                            other.getBean(DataSource.class)));
                    tx.executeWithoutResult(status -> {
                        sender.append(new Message("notify", "rollback"));
                        status.setRollbackOnly();
                    });
                    assertFalse(wake.await(200, TimeUnit.MILLISECONDS));
                    tx.executeWithoutResult(status -> sender.append(new Message("notify", "ok")));
                    assertTrue(wake.await(5, TimeUnit.SECONDS));
                });
            }
        });
    }

    @Test
    void verifySchemaFailsFastOnMissingObjects() {
        context().run(ctx -> {
            StorageEngine store = ctx.getBean(StorageEngine.class);
            assertDoesNotThrow(store::verifySchema);
            JdbcTemplate db = new JdbcTemplate(ctx.getBean(DataSource.class));
            db.execute("DROP INDEX events_stamp ON ripple_events");
            try {
                RippleException error = assertThrows(RippleException.class, store::verifySchema);
                assertEquals(RippleFailure.Code.STORAGE, error.code());
                assertTrue(error.getMessage().contains("events_stamp"), error.getMessage());
                assertTrue(error.getMessage().contains("ripple-mysql.sql"), error.getMessage());
                context().run(failed -> {
                    Throwable cause = failed.getStartupFailure();
                    while (cause != null && !(cause instanceof RippleException)) {
                        cause = cause.getCause();
                    }
                    RippleException startup = assertInstanceOf(RippleException.class, cause);
                    assertEquals(RippleFailure.Code.STORAGE, startup.code());
                    assertTrue(startup.getMessage().contains("events_stamp"));
                });
                context().withPropertyValues("ripple.storage.verify-schema=false")
                        .run(skipped -> assertNull(skipped.getStartupFailure()));
            } finally {
                db.execute("CREATE INDEX events_stamp ON ripple_events(stamp)");
            }
        });
    }
}
