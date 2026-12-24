package com.ripple;

import org.postgresql.PGConnection;
import org.postgresql.PGNotification;

import java.sql.*;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import javax.sql.DataSource;

public final class PostgresStorage implements StorageEngine {
    private final int compressionThreshold;
    private static final String PUBLISH =
            """
                    WITH config AS MATERIALIZED (
                        SELECT set_config('ripple.sender', ?, true),
                               set_config('ripple.headers', ?, true)
                    )
                    SELECT ripple.publish(?, ?, ?, ?, ?::timestamptz)
                    FROM config
                    """;
    // An outstanding earlier delivery blocks its key even when leased or delayed.
    private static final String CLAIM =
            """
                    WITH head AS (
                        SELECT d.id, m.body, m.ordering, m.deliver_at, m.headers, m.seq
                        FROM ripple.delivery d
                        JOIN ripple.message m USING (id)
                        WHERE EXISTS (
                            SELECT FROM ripple.catalog
                            WHERE topic = m.topic AND policy IN ('FULL', 'READ')
                        )
                          AND m.topic = ?
                          AND d.grp = ?
                          AND NOT d.dead
                          AND d.available <= statement_timestamp()
                          AND NOT EXISTS (
                              SELECT 1
                              FROM ripple.message p
                              JOIN ripple.delivery x USING (id)
                              WHERE p.topic = m.topic
                                AND p.ordering = m.ordering
                                AND p.seq < m.seq
                                AND x.grp = d.grp
                                AND NOT x.skipped
                          )
                        ORDER BY d.available, m.seq
                        LIMIT ?
                        FOR UPDATE OF d SKIP LOCKED
                    )
                    UPDATE ripple.delivery d
                    SET lease = gen_random_uuid(),
                        attempts = attempts + 1,
                        available = clock_timestamp() + ? * interval '1 millisecond'
                    FROM head h
                    WHERE d.id = h.id AND d.grp = ?
                    RETURNING d.id, h.body, h.ordering, h.deliver_at, d.attempts, h.headers, h.seq, d.lease
                    """;
    private static final String ACTIVE =
            " WHERE id=? AND grp=? AND lease=? AND available>clock_timestamp()";
    private static final String CANCEL =
            "DELETE FROM ripple.delivery WHERE id=? AND grp=? AND attempts=0 AND NOT dead AND lease IS NULL";
    private static final String RESCHEDULE =
            "UPDATE ripple.delivery SET available=? WHERE id=? AND grp=? AND attempts=0 AND NOT dead AND lease IS NULL";
    private static final String LOCK_SUBSCRIPTION =
            "SELECT 1 FROM ripple.subscription WHERE topic=? AND grp=? FOR SHARE";
    private static final String PURGE_MESSAGES =
            """
                    WITH candidate AS (
                        SELECT m.id
                        FROM ripple.message m
                        WHERE m.created_at < ?
                          AND NOT EXISTS (SELECT 1 FROM ripple.delivery d WHERE d.id = m.id)
                        LIMIT ?
                        FOR UPDATE OF m SKIP LOCKED
                    ), removed AS (
                        DELETE FROM ripple.message m
                        USING candidate c
                        WHERE m.id = c.id
                        RETURNING m.id
                    ), expired AS (
                        DELETE FROM ripple.consumer_dedup k
                        WHERE k.recorded_at < ?
                          AND k.id IN (SELECT id FROM removed)
                    ), traces AS (
                        DELETE FROM ripple.events
                        WHERE id IN (SELECT id::text FROM removed)
                    )
                    SELECT count(*) FROM removed
                    """;
    private static final String PURGE_ORPHAN_DEDUP =
            """
                    WITH orphan AS (
                        SELECT topic, scope_key, dedup_key
                        FROM ripple.consumer_dedup k
                        WHERE k.recorded_at < ?
                          AND NOT EXISTS (SELECT 1 FROM ripple.message m WHERE m.id = k.id)
                        LIMIT ?
                        FOR UPDATE OF k SKIP LOCKED
                    )
                    DELETE FROM ripple.consumer_dedup k
                    USING orphan o
                    WHERE k.topic = o.topic
                      AND k.scope_key = o.scope_key
                      AND k.dedup_key = o.dedup_key
                    """;
    private final DataSource source;
    private final JdbcScope scope = new JdbcScope();
    private final RippleAdmin admin = new PostgresAdmin() {
        @Override
        protected <T> T transaction(Work<T> work) {
            return PostgresStorage.this.transaction(work::run);
        }
    };

    public PostgresStorage(DataSource source) {
        this(source, 0);
    }

    PostgresStorage(DataSource source, int compressionThreshold) {
        this.compressionThreshold = compressionThreshold;
        this.source = source;
    }

    @Override
    public boolean advanceSequence(Delivery d, String stream, long sequence) {
        return JdbcSequence.POSTGRES.advance(scope, source, d, stream, sequence);
    }

    @Override
    public boolean inTransaction() {
        return scope.active(source);
    }

    @Override
    public boolean usesResource(Object resource) {
        return source == resource;
    }

    @Override
    public void verifySchema() {
        PostgresSchemaCheck.verify(source);
    }

    private <T> T execute(String sql, Action<T> action, Object... args) {
        return transaction(c -> execute(c, sql, action, args));
    }

    private <T> T execute(Connection c, String sql, Action<T> action, Object... args)
            throws SQLException {
        try (PreparedStatement s = c.prepareStatement(sql)) {
            for (int i = 0; i < args.length; i++) {
                s.setObject(i + 1, args[i]);
            }
            return action.run(s);
        }
    }

    @Override
    public void subscribe(String topic, String group) {
        subscribe(topic, group, "");
    }

    @Override
    public void provision(String topic, String group) {
        register(topic, group, null);
    }

    @Override
    public void subscribe(String topic, String group, String contract) {
        if (contract == null) {
            throw new RippleArgumentException(RippleFailure.Code.INVALID_ARGUMENT, "Missing contract");
        }
        register(topic, group, contract);
    }

    private void register(String topic, String group, String contract) {
        if (topic.isBlank() || group.isBlank()) {
            throw new RippleArgumentException(RippleFailure.Code.INVALID_ARGUMENT, "Empty subscription");
        }
        admin().createTopic(topic);
        transaction(c -> {
            JdbcSubscription.POSTGRES.register(c, topic, group, contract);
            return null;
        });
    }

    @Override
    public boolean beginConsumption(Delivery delivery, String key) {
        return JdbcDedup.POSTGRES.consume(scope, source, delivery, key);
    }

    @Override
    public MessageTransactions transactions() {
        return new JdbcTransactions("ripple.message_tx", false, compressionThreshold) {
            @Override
            <T> T transaction(Work<T> work) {
                return PostgresStorage.this.transaction(work::run);
            }

            @Override
            UUID publish(Connection c, Message message) throws SQLException {
                return appendBatch(c, List.of(message)).get(0);
            }
        };
    }

    @Override
    public UUID append(Message m) {
        if (m.businessKey() != null) {
            return appendBatch(List.of(m)).get(0);
        }
        UUID id = UUID.randomUUID();
        execute(PUBLISH, PreparedStatement::execute, values(id, m));
        return id;
    }

    private Object[] values(UUID id, Message m) {
        JdbcPayload payload = JdbcPayload.encode(m, compressionThreshold);
        return new Object[]{
                Thread.currentThread().getName(),
                payload.headers(),
                id,
                m.topic(),
                payload.body(),
                m.orderKey(),
                m.deliverAt() == null ? null : Timestamp.from(m.deliverAt())
        };
    }

    @Override
    public List<UUID> appendBatch(List<Message> messages) {
        List<Message> batch = List.copyOf(messages);
        return transaction(c -> appendBatch(c, batch));
    }

    private List<UUID> appendBatch(Connection c, List<Message> batch) throws SQLException {
        ArrayList<UUID> ids = new ArrayList<UUID>();
        try (PreparedStatement s = c.prepareStatement(PUBLISH)) {
            int pending = 0;
            for (Message m : batch) {
                // Flush before resolving a business key to preserve publication order.
                if (m.businessKey() != null && pending > 0) {
                    s.executeBatch();
                    pending = 0;
                }
                UUID existing = JdbcDedup.POSTGRES.existing(c, m);
                if (existing != null) {
                    ids.add(existing);
                    continue;
                }
                UUID id = UUID.randomUUID();
                Object[] args = values(id, m);
                for (int i = 0; i < args.length; i++) {
                    s.setObject(i + 1, args[i]);
                }
                if (m.businessKey() != null) {
                    s.execute();
                    JdbcDedup.POSTGRES.remember(c, m, id);
                } else {
                    s.addBatch();
                    if (++pending == 128) {
                        s.executeBatch();
                        pending = 0;
                    }
                }
                ids.add(id);
            }
            if (pending > 0) {
                s.executeBatch();
            }
        }
        return List.copyOf(ids);
    }

    @Override
    public boolean cancel(UUID id, String group) {
        return execute(CANCEL, PreparedStatement::executeUpdate, id, group) == 1;
    }

    @Override
    public boolean reschedule(UUID id, String group, Instant due) {
        return execute(RESCHEDULE, PreparedStatement::executeUpdate, Timestamp.from(due), id, group) == 1;
    }

    @Override
    public Optional<Delivery> claim(String topic, String group, Duration lease) {
        return claimBatch(topic, group, lease, 1).stream().findFirst();
    }

    @Override
    public List<Delivery> claimBatch(String topic, String group, Duration lease, int limit) {
        StorageEngine.validateClaim(lease, limit);
        return transaction(c -> {
            // Acquire the shared subscription lock before taking the claim statement snapshot.
            if (!execute(c, LOCK_SUBSCRIPTION,
                    s -> {
                        try (ResultSet rows = s.executeQuery()) {
                            return rows.next();
                        }
                    }, topic, group)) {
                return List.of();
            }
            return execute(c, CLAIM,
                    s -> {
                        List<Delivery> result = new ArrayList<>();
                        try (ResultSet rows = s.executeQuery()) {
                            while (rows.next()) {
                                Timestamp due = rows.getTimestamp(4);
                                Message message = JdbcPayload.decode(topic, rows.getString(2), rows.getString(3),
                                        due == null ? null : due.toInstant(), rows.getString(6));
                                result.add(new Delivery(rows.getObject(1, UUID.class), group,
                                        rows.getObject(8, UUID.class), message, rows.getInt(5), rows.getLong(7)));
                            }
                        }
                        return List.copyOf(result);
                    },
                    topic, group, limit, lease.toMillis(), group);
        });
    }

    @Override
    public boolean ack(Delivery d) {
        return execute(
                "DELETE FROM ripple.delivery" + ACTIVE,
                PreparedStatement::executeUpdate,
                d.id(),
                d.group(),
                d.lease())
               == 1;
    }

    @Override
    public boolean retry(Delivery d, Duration delay) {
        if (delay.isNegative()) {
            throw new RippleArgumentException(RippleFailure.Code.INVALID_ARGUMENT, "Negative delay");
        }
        return execute(
                """
                        UPDATE ripple.delivery SET lease=NULL,
                            available=clock_timestamp()+? * interval '1 millisecond'
                        """
                + ACTIVE,
                PreparedStatement::executeUpdate,
                delay.toMillis(),
                d.id(),
                d.group(),
                d.lease())
               == 1;
    }

    @Override
    public boolean renew(Delivery d, Duration lease) {
        if (lease.toMillis() < 1) {
            throw new RippleArgumentException(RippleFailure.Code.INVALID_ARGUMENT, "Invalid lease");
        }
        return execute(
                "UPDATE ripple.delivery SET available=clock_timestamp()+? * interval '1 millisecond'"
                + ACTIVE,
                PreparedStatement::executeUpdate,
                lease.toMillis(),
                d.id(),
                d.group(),
                d.lease())
               == 1;
    }

    @Override
    public boolean deadLetter(Delivery d) {
        return execute(
                "UPDATE ripple.delivery SET dead=true,lease=NULL" + ACTIVE,
                PreparedStatement::executeUpdate,
                d.id(),
                d.group(),
                d.lease())
               == 1;
    }

    @Override
    public boolean fail(Delivery d, boolean skip, String reason) {
        return execute(
                "UPDATE ripple.delivery SET dead=true,skipped=?,failure_type=?,lease=NULL"
                + ACTIVE,
                PreparedStatement::executeUpdate,
                skip,
                reason,
                d.id(),
                d.group(),
                d.lease())
               == 1;
    }

    @Override
    public Optional<String> failure(UUID id, String group) {
        return transaction(c -> JdbcDeliveryQueries.POSTGRES.failure(c, id, group));
    }

    @Override
    public boolean redrive(UUID id, String group) {
        return transaction(c -> PostgresRedrive.run(c, id, group));
    }

    @Override
    public long pending(String topic, String group, boolean dead) {
        return transaction(c -> JdbcDeliveryQueries.POSTGRES.pending(c, topic, group, dead));
    }

    private static final int PURGE_BATCH = 5000;

    @Override
    public int purge(Instant before) {
        Timestamp cutoff = Timestamp.from(before);
        long cutoffMillis = before.toEpochMilli();
        int total = 0;
        while (true) {
            int removed = execute(
                    PURGE_MESSAGES,
                    s -> {
                        try (ResultSet r = s.executeQuery()) {
                            r.next();
                            return r.getInt(1);
                        }
                    },
                    cutoff, PURGE_BATCH, cutoffMillis);
            total += removed;
            if (removed < PURGE_BATCH) {
                break;
            }
        }
        while (true) {
            int expiredDedup = execute(PURGE_ORPHAN_DEDUP, PreparedStatement::executeUpdate, cutoffMillis, PURGE_BATCH);
            if (expiredDedup < PURGE_BATCH) {
                break;
            }
        }
        return total;
    }

    // Dedicated connection, optional. Polling continues if notifications are unavailable.
    @Override
    public AutoCloseable listen(Runnable wake) {
        Thread thread =
                new Thread(
                        () -> {
                            while (!Thread.currentThread().isInterrupted()) {
                                try (Connection c = source.getConnection();
                                     Statement s = c.createStatement()) {
                                    PGConnection pg = c.unwrap(PGConnection.class);
                                    if (!c.getAutoCommit()) {
                                        c.setAutoCommit(true);
                                    }
                                    s.execute("LISTEN ripple_ready");
                                    try {
                                        while (!Thread.currentThread().isInterrupted()) {
                                            PGNotification[] notifications =
                                                    pg.getNotifications(500);
                                            if (notifications != null && notifications.length > 0) {
                                                wake.run();
                                            }
                                        }
                                    } finally {
                                        s.execute("UNLISTEN ripple_ready");
                                    }
                                } catch (SQLException e) {
                                    System.getLogger("RippleMQ")
                                            .log(
                                                    System.Logger.Level.WARNING,
                                                    "Notification connection lost",
                                                    e);
                                    try {
                                        Thread.sleep(5000);
                                    } catch (InterruptedException stop) {
                                        return;
                                    }
                                }
                            }
                        },
                        "ripple-notifications");
        thread.setDaemon(true);
        thread.start();
        return () -> {
            thread.interrupt();
            thread.join(1500);
        };
    }

    @Override
    public List<UUID> deadLetters(String topic, String group, int limit) {
        if (limit < 1) {
            throw new RippleArgumentException(RippleFailure.Code.INVALID_ARGUMENT, "Invalid argument");
        }
        return transaction(c -> JdbcDeliveryQueries.POSTGRES.deadLetters(c, topic, group, limit));
    }

    @Override
    public RippleAdmin admin() {
        return admin;
    }

    private <T> T transaction(JdbcScope.Work<T> work) {
        try {
            return scope.run(source, false, work);
        } catch (RippleException failure) {
            if (failure.getCause() instanceof SQLException sql) {
                if ("RP001".equals(sql.getSQLState())) {
                    throw new RippleException(RippleFailure.Code.ACCESS_DENIED, "Topic not writable", sql);
                }
                if ("RP002".equals(sql.getSQLState())) {
                    throw new RippleException(RippleFailure.Code.DELIVERY, "No subscription", sql);
                }
            }
            throw failure;
        }
    }

    private interface Action<T> {
        T run(PreparedStatement statement) throws SQLException;
    }
}
