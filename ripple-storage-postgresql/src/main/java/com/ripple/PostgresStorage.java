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
    private static final String PUBLISH =
            "WITH config AS MATERIALIZED (SELECT set_config('ripple.sender',?,true),set_config('ripple.headers',?,true)) SELECT ripple.publish(?,?,?,?,?::timestamptz) FROM config";
    // An outstanding earlier delivery blocks its key even when leased or delayed.
    private static final String CLAIM =
            """
                    WITH head AS (
                        SELECT d.id, m.body, m.ordering, m.deliver_at,m.headers,m.seq
                        FROM ripple.delivery d JOIN ripple.message m USING(id)
                        WHERE EXISTS(SELECT FROM ripple.catalog WHERE topic=m.topic AND policy IN ('FULL','READ')) AND m.topic=? AND d.grp=? AND NOT d.dead AND d.available <= statement_timestamp()
                          AND NOT EXISTS (
                              SELECT 1 FROM ripple.message p JOIN ripple.delivery x USING(id)
                              WHERE p.topic=m.topic AND p.ordering=m.ordering AND p.seq<m.seq AND x.grp=d.grp AND NOT x.skipped
                          )
                        ORDER BY d.available,m.seq LIMIT ? FOR UPDATE OF d SKIP LOCKED
                    )
                    UPDATE ripple.delivery d SET lease=gen_random_uuid(), attempts=attempts+1,
                        available=clock_timestamp()+? * interval '1 millisecond'
                    FROM head h WHERE d.id=h.id AND d.grp=?
                    RETURNING d.id,h.body,h.ordering,h.deliver_at,d.attempts,h.headers,h.seq,d.lease
                    """;
    private static final String ACTIVE =
            " WHERE id=? AND grp=? AND lease=? AND available>clock_timestamp()";
    private final DataSource source;

    public PostgresStorage(DataSource source) {
        this.source = source;
    }

    public boolean advanceSequence(Delivery d, String stream, long sequence) {
        try (Connection c = source.getConnection()) {
            if (!JdbcScope.managed(source, c)) {
                throw new IllegalStateException("Sequence requires a transaction");
            }
            String topic = d.message().topic();
            try (PreparedStatement s =
                         c.prepareStatement(
                                 "INSERT INTO ripple.sequence_cursor(topic,grp,stream_key) VALUES(?,?,?) ON CONFLICT DO NOTHING")) {
                s.setString(1, topic);
                s.setString(2, d.group());
                s.setString(3, stream);
                s.executeUpdate();
            }
            long current;
            try (PreparedStatement s =
                         c.prepareStatement(
                                 "SELECT applied FROM ripple.sequence_cursor WHERE topic=? AND grp=? AND stream_key=? FOR UPDATE")) {
                s.setString(1, topic);
                s.setString(2, d.group());
                s.setString(3, stream);
                try (ResultSet r = s.executeQuery()) {
                    if (!r.next()) {
                        throw new IllegalStateException("Missing cursor");
                    }
                    current = r.getLong(1);
                }
            }
            if (sequence <= current) {
                return false;
            }
            if (sequence != current + 1) {
                throw new IllegalStateException("Sequence gap, expected " + (current + 1));
            }
            try (PreparedStatement s =
                         c.prepareStatement(
                                 "UPDATE ripple.sequence_cursor SET applied=? WHERE topic=? AND grp=? AND stream_key=?")) {
                s.setLong(1, sequence);
                s.setString(2, topic);
                s.setString(3, d.group());
                s.setString(4, stream);
                if (s.executeUpdate() != 1) {
                    throw new IllegalStateException("Sequence update failed");
                }
            }
            return true;
        } catch (SQLException e) {
            throw new IllegalStateException("Sequence advancement failed", e);
        }
    }

    public boolean usesResource(Object resource) {
        return source == resource;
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

    public void subscribe(String topic, String group) {
        if (topic.isBlank() || group.isBlank()) {
            throw new IllegalArgumentException("Empty subscription");
        }
        execute(
                "WITH topic AS (INSERT INTO ripple.catalog VALUES (?) ON CONFLICT DO NOTHING) INSERT INTO ripple.subscription VALUES (?,?) ON CONFLICT DO NOTHING",
                PreparedStatement::executeUpdate,
                topic,
                topic,
                group);
    }

    @Override
    public boolean beginConsumption(Delivery delivery, String key) {
        return JdbcDedup.POSTGRES.consume(source, delivery, key);
    }

    public MessageTransactions transactions() {
        return new JdbcTransactions("ripple.message_tx", false) {
            <T> T transaction(Work<T> work) {
                return PostgresStorage.this.transaction(work::run);
            }

            UUID publish(Connection c, Message message) throws SQLException {
                return appendBatch(c, List.of(message)).get(0);
            }
        };
    }

    public UUID append(Message m) {
        if (m.businessKey() != null) {
            return appendBatch(List.of(m)).get(0);
        }
        UUID id = UUID.randomUUID();
        execute(PUBLISH, PreparedStatement::execute, values(id, m));
        return id;
    }

    private Object[] values(UUID id, Message m) {
        return new Object[]{
                Thread.currentThread().getName(),
                m.encodedHeaders(),
                id,
                m.topic(),
                m.payload(),
                m.orderKey(),
                m.deliverAt() == null ? null : Timestamp.from(m.deliverAt())
        };
    }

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

    public boolean cancel(UUID id, String group) {
        return execute(
                "DELETE FROM ripple.delivery WHERE id=? AND grp=? AND attempts=0 AND NOT dead AND lease IS NULL",
                PreparedStatement::executeUpdate,
                id,
                group)
               == 1;
    }

    public boolean reschedule(UUID id, String group, Instant due) {
        return execute(
                "UPDATE ripple.delivery SET available=? WHERE id=? AND grp=? AND attempts=0 AND NOT dead AND lease IS NULL",
                PreparedStatement::executeUpdate,
                Timestamp.from(due),
                id,
                group)
               == 1;
    }

    public Optional<Delivery> claim(String topic, String group, Duration lease) {
        return claimBatch(topic, group, lease, 1).stream().findFirst();
    }

    @Override
    public List<Delivery> claimBatch(String topic, String group, Duration lease, int limit) {
        StorageEngine.validateClaim(lease, limit);
        return transaction(c -> {
            // Acquire the shared subscription lock before taking the claim statement snapshot.
            if (!execute(c, "SELECT 1 FROM ripple.subscription WHERE topic=? AND grp=? FOR SHARE",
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
                                Message message = new Message(topic, rows.getString(2), rows.getString(3),
                                        due == null ? null : due.toInstant(), Message.decode(rows.getString(6)));
                                result.add(new Delivery(rows.getObject(1, UUID.class), group,
                                        rows.getObject(8, UUID.class), message, rows.getInt(5), rows.getLong(7)));
                            }
                        }
                        return List.copyOf(result);
                    },
                    topic, group, limit, lease.toMillis(), group);
        });
    }

    public boolean ack(Delivery d) {
        return execute(
                "DELETE FROM ripple.delivery" + ACTIVE,
                PreparedStatement::executeUpdate,
                d.id(),
                d.group(),
                d.lease())
               == 1;
    }

    public boolean retry(Delivery d, Duration delay) {
        if (delay.isNegative()) {
            throw new IllegalArgumentException("Negative delay");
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

    public boolean renew(Delivery d, Duration lease) {
        if (lease.toMillis() < 1) {
            throw new IllegalArgumentException("Invalid lease");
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

    public boolean deadLetter(Delivery d) {
        return execute(
                "UPDATE ripple.delivery SET dead=true,lease=NULL" + ACTIVE,
                PreparedStatement::executeUpdate,
                d.id(),
                d.group(),
                d.lease())
               == 1;
    }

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

    public Optional<String> failure(UUID id, String group) {
        return execute(
                "SELECT failure_type FROM ripple.delivery WHERE id=? AND grp=? AND dead",
                s -> {
                    try (ResultSet r = s.executeQuery()) {
                        return r.next() ? Optional.ofNullable(r.getString(1)) : Optional.empty();
                    }
                },
                id,
                group);
    }

    public boolean redrive(UUID id, String group) {
        return transaction(c -> PostgresRedrive.run(c, id, group));
    }

    public long pending(String topic, String group, boolean dead) {
        return execute(
                "SELECT count(*) FROM ripple.delivery JOIN ripple.message USING(id) WHERE topic=? AND grp=? AND dead=?",
                s -> {
                    try (ResultSet r = s.executeQuery()) {
                        r.next();
                        return r.getLong(1);
                    }
                },
                topic,
                group,
                dead);
    }

    public int purge(Instant before) {
        return execute(
                """
                WITH removed AS (
                    DELETE FROM ripple.message m WHERE created_at<?
                    AND NOT EXISTS (SELECT FROM ripple.delivery d WHERE d.id=m.id) RETURNING id
                ), expired AS (
                    DELETE FROM ripple.consumer_dedup k WHERE recorded_at<?
                    AND (k.id IN (SELECT id FROM removed)
                        OR NOT EXISTS (SELECT FROM ripple.message m WHERE m.id=k.id))
                ), traces AS (
                    DELETE FROM ripple.events WHERE id IN (SELECT id::text FROM removed)
                ) SELECT count(*) FROM removed
                        """,
                s -> {
                    try (ResultSet r = s.executeQuery()) {
                        r.next();
                        return r.getInt(1);
                    }
                },
                Timestamp.from(before), before.toEpochMilli());
    }

    // Dedicated connection, optional. Polling continues if notifications are unavailable.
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

    public List<UUID> deadLetters(String topic, String group, int limit) {
        if (limit < 1) {
            throw new IllegalArgumentException();
        }
        return execute(
                """
                SELECT id FROM ripple.delivery JOIN ripple.message USING(id)
                WHERE topic=? AND grp=? AND dead ORDER BY seq LIMIT ?
                        """,
                s -> {
                    ArrayList<UUID> ids = new ArrayList<UUID>();
                    try (ResultSet r = s.executeQuery()) {
                        while (r.next()) {
                            ids.add(r.getObject(1, UUID.class));
                        }
                    }
                    return ids;
                },
                topic,
                group,
                limit);
    }

    public RippleAdmin admin() {
        return new PostgresAdmin() {
            protected <T> T transaction(Work<T> work) {
                return PostgresStorage.this.transaction(work::run);
            }
        };
    }

    private <T> T transaction(JdbcScope.Work<T> work) {
        return JdbcScope.run(source, false, work);
    }

    private interface Action<T> {
        T run(PreparedStatement statement) throws SQLException;
    }
}
