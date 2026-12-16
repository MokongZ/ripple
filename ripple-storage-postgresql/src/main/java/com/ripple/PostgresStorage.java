package com.ripple;

import org.postgresql.PGConnection;
import org.postgresql.PGNotification;

import java.sql.*;
import java.time.Duration;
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
                        ORDER BY d.available,m.seq LIMIT 1 FOR UPDATE OF d SKIP LOCKED
                    )
                    UPDATE ripple.delivery d SET lease=?, attempts=attempts+1,
                        available=clock_timestamp()+? * interval '1 millisecond'
                    FROM head h WHERE d.id=h.id AND d.grp=?
                    RETURNING d.id,h.body,h.ordering,h.deliver_at,d.attempts,h.headers,h.seq
                    """;
    private static final String ACTIVE =
            " WHERE id=? AND grp=? AND lease=? AND available>clock_timestamp()";
    private final DataSource source;

    public PostgresStorage(DataSource source) {
        this.source = source;
    }

    public boolean advanceSequence(Delivery d, String stream, long sequence) {
        try (Connection c = source.getConnection()) {
            if (c.getAutoCommit()) {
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
        try (Connection c = source.getConnection();
             PreparedStatement s = c.prepareStatement(sql)) {
            for (int i = 0; i < args.length; i++) {
                s.setObject(i + 1, args[i]);
            }
            return action.run(s);
        } catch (SQLException e) {
            throw new IllegalStateException("RippleMQ storage operation failed", e);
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

    public UUID append(Message m) {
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

    public java.util.List<UUID> appendBatch(java.util.List<Message> messages) {
        List<Message> batch = java.util.List.copyOf(messages);
        return transaction(c -> {
            ArrayList<UUID> ids = new java.util.ArrayList<UUID>();
            try (PreparedStatement s = c.prepareStatement(PUBLISH)) {
                for (Message m : batch) {
                    UUID id = UUID.randomUUID();
                    Object[] args = values(id, m);
                    for (int i = 0; i < args.length; i++) {
                        s.setObject(i + 1, args[i]);
                    }
                    s.execute();
                    ids.add(id);
                }
            }
            return java.util.List.copyOf(ids);
        });
    }

    public boolean cancel(UUID id, String group) {
        return execute(
                "DELETE FROM ripple.delivery WHERE id=? AND grp=? AND attempts=0 AND NOT dead AND lease IS NULL",
                PreparedStatement::executeUpdate,
                id,
                group)
               == 1;
    }

    public boolean reschedule(UUID id, String group, java.time.Instant due) {
        return execute(
                "UPDATE ripple.delivery SET available=? WHERE id=? AND grp=? AND attempts=0 AND NOT dead AND lease IS NULL",
                PreparedStatement::executeUpdate,
                Timestamp.from(due),
                id,
                group)
               == 1;
    }

    public Optional<Delivery> claim(String topic, String group, Duration lease) {
        if (lease.toMillis() < 1) {
            throw new IllegalArgumentException("Lease below 1 ms");
        }
        UUID token = UUID.randomUUID();
        return execute(
                CLAIM,
                s -> {
                    try (ResultSet r = s.executeQuery()) {
                        if (!r.next()) {
                            return Optional.empty();
                        }
                        Timestamp due = r.getTimestamp(4);
                        Message message =
                                new Message(
                                        topic,
                                        r.getString(2),
                                        r.getString(3),
                                        due == null ? null : due.toInstant(),
                                        Message.decode(r.getString(6)));
                        return Optional.of(
                                new Delivery(
                                        r.getObject(1, UUID.class),
                                        group,
                                        token,
                                        message,
                                        r.getInt(5),
                                        r.getLong(7)));
                    }
                },
                topic,
                group,
                token,
                lease.toMillis(),
                group);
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
        return execute(
                "UPDATE ripple.delivery SET dead=false,skipped=false,failure_type=NULL,attempts=0,available=now() WHERE dead AND id=? AND grp=?",
                PreparedStatement::executeUpdate,
                id,
                group)
               == 1;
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

    public int purge(java.time.Instant before) {
        return execute(
                """
                WITH removed AS (
                    DELETE FROM ripple.message m WHERE created_at<?
                    AND NOT EXISTS (SELECT FROM ripple.delivery d WHERE d.id=m.id) RETURNING id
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
                Timestamp.from(before));
    }

    // Dedicated connection, optional. Polling continues if notifications are unavailable.
    public AutoCloseable listen(Runnable wake) {
        Thread thread =
                new Thread(
                        () -> {
                            while (!Thread.currentThread().isInterrupted()) {
                                try (Connection c = source.getConnection();
                                     Statement s = c.createStatement()) {
                                    PGConnection pg = c.unwrap(org.postgresql.PGConnection.class);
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

    public java.util.List<UUID> deadLetters(String topic, String group, int limit) {
        if (limit < 1) {
            throw new IllegalArgumentException();
        }
        return execute(
                """
                SELECT id FROM ripple.delivery JOIN ripple.message USING(id)
                WHERE topic=? AND grp=? AND dead ORDER BY seq LIMIT ?
                        """,
                s -> {
                    ArrayList<UUID> ids = new java.util.ArrayList<UUID>();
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

    private <T> T transaction(Transaction<T> work) {
        try (Connection c = source.getConnection()) {
            boolean own = c.getAutoCommit();
            if (own) {
                c.setAutoCommit(false);
            }
            try {
                T result = work.run(c);
                if (own) {
                    c.commit();
                }
                return result;
            } catch (SQLException | RuntimeException | Error e) {
                if (own) {
                    c.rollback();
                }
                throw e;
            } finally {
                if (own) {
                    c.setAutoCommit(true);
                }
            }
        } catch (SQLException e) {
            throw new IllegalStateException(e);
        }
    }

    private interface Action<T> {
        T run(PreparedStatement statement) throws SQLException;
    }

    private interface Transaction<T> {
        T run(Connection c) throws SQLException;
    }
}
