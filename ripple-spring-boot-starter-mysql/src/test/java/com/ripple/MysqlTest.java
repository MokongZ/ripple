package com.ripple;

import static org.junit.jupiter.api.Assertions.*;

import com.ripple.redis.*;
import com.ripple.tck.*;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.autoconfigure.jdbc.DataSourceAutoConfiguration;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.Duration;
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
    void mysql() {
        context()
                .run(ctx -> {
                    MysqlStorage store = ctx.getBean(MysqlStorage.class);
                    StoreContract.verify(store);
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
                        assertTrue(store.advanceSequence(delivery, "k", 1));
                        assertTrue(store.ack(delivery));
                        status.setRollbackOnly();
                    });
                    tx.executeWithoutResult(status -> {
                        assertTrue(store.advanceSequence(delivery, "k", 1));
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
}
