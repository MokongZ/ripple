package com.ripple;

import org.postgresql.ds.PGSimpleDataSource;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.TransactionAwareDataSourceProxy;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.Duration;
import java.util.NoSuchElementException;

/** Run only in a forked JVM against the test cluster. */
public final class CrashConsumer {
    public static void main(String[] args) {
        PGSimpleDataSource db = new PGSimpleDataSource();
        db.setURL(System.getenv("RIPPLE_TEST_URL"));
        db.setUser("ripple");
        db.setPassword(System.getenv("RIPPLE_TEST_PASS"));
        StorageEngine.Delivery delivery =
                new PostgresStorage(db).claim("crash", "g", Duration.ofSeconds(3))
                        .orElseThrow(NoSuchElementException::new);
        if (delivery.attempt() != 1) {
            throw new AssertionError();
        }
        PostgresStorage store = new PostgresStorage(new TransactionAwareDataSourceProxy(db));
        TransactionTemplate tx = new TransactionTemplate(new DataSourceTransactionManager(db));
        tx.executeWithoutResult(status -> {
            if (!store.beginConsumption(delivery, "crash-key")) {
                throw new AssertionError("Unexpected duplicate");
            }
            new JdbcTemplate(db).update("INSERT INTO crash_effect VALUES (?)", delivery.id());
            if (!store.ack(delivery)) {
                throw new AssertionError("Lease expired before crash");
            }
            // Kill the process after all writes, before the transaction manager can commit.
            Runtime.getRuntime().halt(47);
        });
    }
}
