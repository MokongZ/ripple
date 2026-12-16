package com.ripple;

import org.postgresql.ds.PGSimpleDataSource;

import java.time.Duration;

/** Run only in a forked JVM against the test cluster. */
public final class CrashConsumer {
    public static void main(String[] args) {
        PGSimpleDataSource db = new PGSimpleDataSource();
        db.setURL(System.getenv("RIPPLE_TEST_URL"));
        db.setUser("ripple");
        db.setPassword(System.getenv("RIPPLE_TEST_PASS"));
        StorageEngine.Delivery delivery =
                new PostgresStorage(db).claim("crash", "g", Duration.ofMillis(700)).orElseThrow();
        if (delivery.attempt() != 1) {
            throw new AssertionError();
        }
        Runtime.getRuntime().halt(47);
    }
}
