package com.ripple;

import java.sql.*;
import java.time.*;
import java.util.*;
import javax.sql.DataSource;

public final class MysqlStorage implements StorageEngine {
    private static final String ACTIVE = " WHERE id=? AND grp=? AND lease=? AND available>?";
    private final DataSource source;
    private final MysqlCoordination coordination;

    public MysqlStorage(DataSource source) {
        this(source, null);
    }

    public MysqlStorage(DataSource source, MysqlCoordination coordination) {
        this.source = Objects.requireNonNull(source);
        this.coordination = coordination;
    }

    private static int update(Connection c, String sql, Object... args) throws SQLException {
        try (PreparedStatement s = c.prepareStatement(sql)) {
            for (int i = 0; i < args.length; i++) {
                s.setObject(i + 1, args[i]);
            }
            return s.executeUpdate();
        }
    }

    public AutoCloseable listen(Runnable wake) {
        return coordination == null ? StorageEngine.super.listen(wake) : coordination.listen(wake);
    }

    public boolean usesResource(Object resource) {
        return source == resource;
    }

    private <T> T write(Operation<T> operation) {
        try (Connection c = source.getConnection()) {
            boolean local = c.getAutoCommit();
            if (local) {
                c.setTransactionIsolation(Connection.TRANSACTION_READ_COMMITTED);
                c.setAutoCommit(false);
            }
            Savepoint point = local ? null : c.setSavepoint();
            try {
                T result = operation.run(c);
                if (local) {
                    c.commit();
                } else {
                    c.releaseSavepoint(point);
                }
                return result;
            } catch (SQLException | RuntimeException | Error failure) {
                try {
                    if (local) {
                        c.rollback();
                    } else {
                        c.rollback(point);
                    }
                } catch (SQLException rollback) {
                    failure.addSuppressed(rollback);
                }
                throw failure;
            }
        } catch (SQLException e) {
            throw new IllegalStateException("MySQL operation failed", e);
        }
    }

    public boolean advanceSequence(Delivery d, String stream, long sequence) {
        try (Connection c = source.getConnection()) {
            if (c.getAutoCommit()) {
                throw new IllegalStateException("Sequence requires a transaction");
            }
            String topic = d.message().topic();
            try (PreparedStatement s =
                         c.prepareStatement(
                                 "INSERT INTO ripple_sequence_cursor(topic,grp,stream_key) VALUES(?,?,?) ON DUPLICATE KEY UPDATE applied=applied")) {
                s.setString(1, topic);
                s.setString(2, d.group());
                s.setString(3, stream);
                s.executeUpdate();
            }
            long current;
            try (PreparedStatement s =
                         c.prepareStatement(
                                 "SELECT applied FROM ripple_sequence_cursor WHERE topic=? AND grp=? AND stream_key=? FOR UPDATE")) {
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
                                 "UPDATE ripple_sequence_cursor SET applied=? WHERE topic=? AND grp=? AND stream_key=?")) {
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

    public void subscribe(String topic, String group) {
        if (topic.isBlank() || group.isBlank()) {
            throw new IllegalArgumentException("Empty subscription");
        }
        admin().createTopic(topic);
        write(c ->
                update(
                        c,
                        "INSERT INTO ripple_sub VALUES (?,?) ON DUPLICATE KEY UPDATE grp=grp",
                        topic,
                        group));
    }

    public UUID append(Message m) {
        return appendBatch(List.of(m)).get(0);
    }

    public List<UUID> appendBatch(List<Message> messages) {
        List<UUID> result =
                write(c -> {
                    for (String topic :
                            messages.stream().map(Message::topic).distinct().sorted().toList()) {
                        try (PreparedStatement s =
                                     c.prepareStatement(
                                             "SELECT topic FROM ripple_catalog WHERE topic=? FOR UPDATE")) {
                            s.setString(1, topic);
                            try (ResultSet rows = s.executeQuery()) {
                                if (!rows.next()) {
                                    throw new IllegalStateException("Unknown topic");
                                }
                            }
                        }
                    }
                    List<UUID> ids = new ArrayList<>();
                    for (Message m : messages) {
                        ids.add(append(c, m));
                    }
                    return List.copyOf(ids);
                });
        if (coordination != null && !result.isEmpty()) {
            coordination.signal();
        }
        return result;
    }

    public boolean cancel(UUID id, String group) {
        return write(c ->
                update(
                        c,
                        "DELETE FROM ripple_queue WHERE id=? AND grp=? AND attempts=0 AND dead=0 AND lease IS NULL",
                        id.toString(),
                        group)
                == 1);
    }

    public boolean reschedule(UUID id, String group, Instant due) {
        return write(c ->
                update(
                        c,
                        "UPDATE ripple_queue SET available=? WHERE id=? AND grp=? AND attempts=0 AND dead=0 AND lease IS NULL",
                        due.toEpochMilli(),
                        id.toString(),
                        group)
                == 1);
    }

    private UUID append(Connection c, Message m) throws SQLException {
        UUID id = UUID.randomUUID();
        Long due = m.deliverAt() == null ? null : m.deliverAt().toEpochMilli();
        if (update(
                c,
                "INSERT INTO ripple_history(id,topic,body,ordering,due,sender,created,headers) SELECT ?,topic,?,?,?,?,?,? FROM ripple_catalog WHERE topic=? AND policy IN ('FULL','WRITE')",
                id.toString(),
                m.payload(),
                m.orderKey(),
                due,
                Thread.currentThread().getName(),
                System.currentTimeMillis(),
                m.encodedHeaders(),
                m.topic())
            == 0) {
            throw new IllegalStateException("Topic not writable");
        }
        int n =
                update(
                        c,
                        """
                                INSERT INTO ripple_queue(id,topic,grp,body,ordering,due,available)
                                SELECT ?,topic,grp,?,?,?,? FROM ripple_sub WHERE topic=?
                                """,
                        id.toString(),
                        m.payload(),
                        m.orderKey(),
                        due,
                        due == null ? System.currentTimeMillis() : due,
                        m.topic());
        if (n == 0) {
            throw new IllegalStateException("No subscription for " + m.topic());
        }
        return id;
    }

    public Optional<Delivery> claim(String topic, String group, Duration lease) {
        if (lease.toMillis() < 1) {
            throw new IllegalArgumentException("Invalid lease");
        }
        return write(c -> {
            // Shared with other consumers, exclusive against an administrative reset.
            try (PreparedStatement rule =
                         c.prepareStatement(
                                 "SELECT topic FROM ripple_catalog WHERE topic=? AND policy IN ('FULL','READ') FOR SHARE")) {
                rule.setString(1, topic);
                try (ResultSet rows = rule.executeQuery()) {
                    if (!rows.next()) {
                        return Optional.empty();
                    }
                }
            }
            try (PreparedStatement s =
                         c.prepareStatement(
                                 """
                                         SELECT q.*,h.headers,h.seq AS original_seq
                                         FROM ripple_queue q JOIN ripple_history h USING(id)
                                         WHERE q.topic=? AND grp=? AND available<=? AND dead=0
                                           AND NOT EXISTS (SELECT 1 FROM ripple_queue p WHERE p.topic=q.topic AND p.grp=q.grp
                                               AND p.ordering=q.ordering AND p.seq<q.seq AND p.skipped=0)
                                         ORDER BY available,q.seq LIMIT 1 FOR UPDATE OF q SKIP LOCKED
                                         """)) {
                s.setString(1, topic);
                s.setString(2, group);
                s.setLong(3, System.currentTimeMillis());
                try (ResultSet r = s.executeQuery()) {
                    if (!r.next()) {
                        return Optional.empty();
                    }
                    UUID token = UUID.randomUUID();
                    Message m =
                            new Message(
                                    topic,
                                    r.getString("body"),
                                    r.getString("ordering"),
                                    r.getObject("due") == null
                                            ? null
                                            : Instant.ofEpochMilli(r.getLong("due")),
                                    Message.decode(r.getString("headers")));
                    StorageEngine.Delivery delivery =
                            new Delivery(
                                    UUID.fromString(r.getString("id")),
                                    group,
                                    token,
                                    m,
                                    r.getInt("attempts") + 1,
                                    r.getLong("original_seq"));
                    update(
                            c,
                            "UPDATE ripple_queue SET available=?,lease=?,attempts=attempts+1 WHERE seq=?",
                            System.currentTimeMillis() + lease.toMillis(),
                            token.toString(),
                            r.getLong("seq"));
                    return Optional.of(delivery);
                }
            }
        });
    }

    public boolean ack(Delivery d) {
        return write(c ->
                update(
                        c,
                        "DELETE FROM ripple_queue" + ACTIVE,
                        d.id().toString(),
                        d.group(),
                        d.lease().toString(),
                        System.currentTimeMillis())
                == 1);
    }

    private boolean change(Delivery d, Duration delay, boolean renew, boolean dead) {
        if (delay.isNegative() || (renew && delay.toMillis() < 1)) {
            throw new IllegalArgumentException();
        }
        return write(c -> {
            long now = System.currentTimeMillis();
            return update(
                    c,
                    "UPDATE ripple_queue SET available=?,lease=?,dead=?" + ACTIVE,
                    now + delay.toMillis(),
                    renew ? d.lease().toString() : null,
                    dead ? 1 : 0,
                    d.id().toString(),
                    d.group(),
                    d.lease().toString(),
                    now)
                   == 1;
        });
    }

    public boolean retry(Delivery d, Duration delay) {
        return change(d, delay, false, false);
    }

    public boolean renew(Delivery d, Duration lease) {
        return change(d, lease, true, false);
    }

    private interface Operation<T> {
        T run(Connection c) throws SQLException;
    }

    public boolean deadLetter(Delivery d) {
        return change(d, Duration.ZERO, false, true);
    }

    public boolean fail(Delivery d, boolean skip, String reason) {
        return write(c ->
                update(
                        c,
                        "UPDATE ripple_queue SET dead=1,skipped=?,failure_type=?,lease=NULL"
                        + ACTIVE,
                        skip ? 1 : 0,
                        reason,
                        d.id().toString(),
                        d.group(),
                        d.lease().toString(),
                        System.currentTimeMillis())
                == 1);
    }

    public Optional<String> failure(UUID id, String group) {
        return write(c -> {
            try (PreparedStatement s =
                         c.prepareStatement(
                                 "SELECT failure_type FROM ripple_queue WHERE id=? AND grp=? AND dead=1")) {
                s.setString(1, id.toString());
                s.setString(2, group);
                try (ResultSet r = s.executeQuery()) {
                    return r.next() ? Optional.ofNullable(r.getString(1)) : Optional.empty();
                }
            }
        });
    }

    public boolean redrive(UUID id, String group) {
        return write(c ->
                update(
                        c,
                        "UPDATE ripple_queue SET dead=0,skipped=0,failure_type=NULL,attempts=0,available=0 WHERE id=? AND grp=? AND dead=1",
                        id.toString(),
                        group)
                == 1);
    }

    public long pending(String topic, String group, boolean dead) {
        return write(c -> {
            try (PreparedStatement s =
                         c.prepareStatement(
                                 "SELECT COUNT(*) FROM ripple_queue WHERE topic=? AND grp=? AND dead=?")) {
                s.setString(1, topic);
                s.setString(2, group);
                s.setInt(3, dead ? 1 : 0);
                try (ResultSet r = s.executeQuery()) {
                    r.next();
                    return r.getLong(1);
                }
            }
        });
    }

    public RippleAdmin admin() {
        return new MysqlAdmin() {
            protected <T> T transaction(Work<T> work) {
                return write(work::run);
            }
        };
    }

    public int purge(Instant before) {
        return coordination == null ? cleanup(before) : coordination.purge(() -> cleanup(before));
    }

    private int cleanup(Instant before) {
        return write(c -> {
            int n =
                    update(
                            c,
                            "DELETE FROM ripple_history WHERE created<? AND NOT EXISTS(SELECT 1 FROM ripple_queue WHERE id=ripple_history.id)",
                            before.toEpochMilli());
            update(
                    c,
                    "DELETE FROM ripple_events WHERE stamp<? AND NOT EXISTS(SELECT 1 FROM ripple_history WHERE id=ripple_events.id)",
                    before.toEpochMilli());
            return n;
        });
    }

    public java.util.List<UUID> deadLetters(String topic, String group, int limit) {
        if (limit < 1) {
            throw new IllegalArgumentException();
        }
        return write(c -> {
            try (PreparedStatement s =
                         c.prepareStatement(
                                 "SELECT id FROM ripple_queue WHERE topic=? AND grp=? AND dead=1 ORDER BY seq LIMIT ?")) {
                s.setString(1, topic);
                s.setString(2, group);
                s.setInt(3, limit);
                ArrayList<UUID> ids = new ArrayList<UUID>();
                try (ResultSet r = s.executeQuery()) {
                    while (r.next()) {
                        ids.add(UUID.fromString(r.getString(1)));
                    }
                }
                return ids;
            }
        });
    }
}
