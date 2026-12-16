package com.ripple;

import java.nio.file.Path;
import java.sql.*;
import java.time.*;
import java.util.*;

/** SQLite file. Each operation opens a short-lived connection. */
public final class FileStorage implements StorageEngine {
    private static final String ACTIVE = " WHERE id=? AND grp=? AND lease=? AND available>?";
    private final String url;

    public FileStorage(Path file) {
        url = "jdbc:sqlite:" + file.toAbsolutePath();
        write(c -> {
            update(c, "CREATE TABLE IF NOT EXISTS sub(topic TEXT,grp TEXT,PRIMARY KEY(topic,grp))");
            update(
                    c,
                    """
                            CREATE TABLE IF NOT EXISTS queue(seq INTEGER PRIMARY KEY AUTOINCREMENT,
                              id TEXT,topic TEXT,grp TEXT,body TEXT,ordering TEXT,due INTEGER,
                              available INTEGER,lease TEXT,attempts INTEGER DEFAULT 0,dead INTEGER DEFAULT 0,
                              UNIQUE(id,grp))
                            """);
            for (String field : List.of("skipped", "failure_type")) {
                try (Statement stmt = c.createStatement();
                     ResultSet r =
                             stmt.executeQuery(
                                     "SELECT count(*) FROM pragma_table_info('queue') WHERE name='"
                                     + field
                                     + "'")) {
                    if (r.next() && r.getInt(1) == 0) {
                        update(
                                c,
                                "ALTER TABLE queue ADD COLUMN "
                                + field
                                + (field.equals("skipped")
                                        ? " INTEGER NOT NULL DEFAULT 0"
                                        : " TEXT"));
                    }
                }
            }
            update(c, "CREATE INDEX IF NOT EXISTS q_ready ON queue(topic,grp,ordering,seq)");
            update(
                    c,
                    "CREATE TABLE IF NOT EXISTS catalog(topic TEXT PRIMARY KEY,policy TEXT NOT NULL DEFAULT 'FULL')");
            update(
                    c,
                    "CREATE TABLE IF NOT EXISTS clients(topic TEXT,grp TEXT,instance TEXT,stamp BIGINT,PRIMARY KEY(topic,grp,instance))");
            update(
                    c,
                    "CREATE TABLE IF NOT EXISTS events(seq INTEGER PRIMARY KEY AUTOINCREMENT,id TEXT,grp TEXT,action TEXT,worker TEXT,stamp BIGINT)");
            update(c, "CREATE INDEX IF NOT EXISTS events_id ON events(id)");
            update(
                    c,
                    "CREATE TABLE IF NOT EXISTS history(seq INTEGER PRIMARY KEY AUTOINCREMENT,id TEXT UNIQUE,topic TEXT,body TEXT,ordering TEXT,due INTEGER,sender TEXT,created BIGINT)");
            try (Statement stmt = c.createStatement();
                 ResultSet fields =
                         stmt.executeQuery(
                                 "SELECT count(*) FROM pragma_table_info('history') WHERE name='headers'")) {
                if (fields.next() && fields.getInt(1) == 0) {
                    update(c, "ALTER TABLE history ADD COLUMN headers TEXT");
                }
            }
            update(
                    c,
                    "CREATE VIEW IF NOT EXISTS outstanding AS SELECT q.id,q.topic,h.seq,q.grp,q.dead FROM queue q JOIN history h ON q.id=h.id");
            update(c, "INSERT OR IGNORE INTO catalog(topic) SELECT DISTINCT topic FROM sub");
            update(
                    c,
                    "INSERT OR IGNORE INTO history(id,topic,body,ordering,due,created) SELECT id,topic,body,ordering,due,0 FROM queue ORDER BY seq");
            return null;
        });
    }

    private static int update(Connection c, String sql, Object... args) throws SQLException {
        try (PreparedStatement s = c.prepareStatement(sql)) {
            for (int i = 0; i < args.length; i++) {
                s.setObject(i + 1, args[i]);
            }
            return s.executeUpdate();
        }
    }

    private <T> T write(Operation<T> fn) {
        try (Connection c = DriverManager.getConnection(url);
             Statement s = c.createStatement()) {
            s.execute("PRAGMA busy_timeout=5000");
            s.execute("BEGIN IMMEDIATE");
            try {
                T result = fn.run(c);
                s.execute("COMMIT");
                return result;
            } catch (SQLException | RuntimeException e) {
                s.execute("ROLLBACK");
                throw e;
            }
        } catch (SQLException e) {
            throw new IllegalStateException("SQLite operation failed", e);
        }
    }

    public void subscribe(String topic, String group) {
        if (topic.isBlank() || group.isBlank()) {
            throw new IllegalArgumentException("Empty subscription");
        }
        admin().createTopic(topic);
        write(c -> update(c, "INSERT OR IGNORE INTO sub VALUES (?,?)", topic, group));
    }

    public UUID append(Message m) {
        return write(c -> append(c, m));
    }

    public List<UUID> appendBatch(List<Message> messages) {
        return write(c -> {
            List<UUID> ids = new ArrayList<>();
            for (Message m : messages) {
                ids.add(append(c, m));
            }
            return List.copyOf(ids);
        });
    }

    public boolean cancel(UUID id, String group) {
        return write(c ->
                update(
                        c,
                        "DELETE FROM queue WHERE id=? AND grp=? AND attempts=0 AND dead=0 AND lease IS NULL",
                        id.toString(),
                        group)
                == 1);
    }

    public boolean reschedule(UUID id, String group, Instant due) {
        return write(c ->
                update(
                        c,
                        "UPDATE queue SET available=? WHERE id=? AND grp=? AND attempts=0 AND dead=0 AND lease IS NULL",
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
                "INSERT INTO history(id,topic,body,ordering,due,sender,created,headers) SELECT ?,topic,?,?,?,?,?,? FROM catalog WHERE topic=? AND policy IN ('FULL','WRITE')",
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
                                INSERT INTO queue(id,topic,grp,body,ordering,due,available)
                                SELECT ?,topic,grp,?,?,?,? FROM sub WHERE topic=?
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
            try (PreparedStatement s =
                         c.prepareStatement(
                                 """
                                         SELECT q.*,h.headers,h.seq AS original_seq FROM queue q JOIN history h USING(id) WHERE q.topic IN (SELECT topic FROM catalog WHERE policy IN ('FULL','READ')) AND q.topic=? AND grp=? AND available<=? AND dead=0
                                           AND NOT EXISTS (SELECT 1 FROM queue p WHERE p.topic=q.topic AND p.grp=q.grp
                                               AND p.ordering=q.ordering AND p.seq<q.seq AND p.skipped=0)
                                         ORDER BY available,q.seq LIMIT 1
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
                            "UPDATE queue SET available=?,lease=?,attempts=attempts+1 WHERE seq=?",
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
                        "DELETE FROM queue" + ACTIVE,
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
                    "UPDATE queue SET available=?,lease=?,dead=?" + ACTIVE,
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

    private interface Operation<T> {
        T run(Connection c) throws SQLException;
    }

    public boolean renew(Delivery d, Duration lease) {
        return change(d, lease, true, false);
    }

    public boolean deadLetter(Delivery d) {
        return change(d, Duration.ZERO, false, true);
    }

    public boolean fail(Delivery d, boolean skip, String reason) {
        return write(c ->
                update(
                        c,
                        "UPDATE queue SET dead=1,skipped=?,failure_type=?,lease=NULL"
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
                                 "SELECT failure_type FROM queue WHERE id=? AND grp=? AND dead=1")) {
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
                        "UPDATE queue SET dead=0,skipped=0,failure_type=NULL,attempts=0,available=0 WHERE id=? AND grp=? AND dead=1",
                        id.toString(),
                        group)
                == 1);
    }

    public long pending(String topic, String group, boolean dead) {
        return write(c -> {
            try (PreparedStatement s =
                         c.prepareStatement(
                                 "SELECT COUNT(*) FROM queue WHERE topic=? AND grp=? AND dead=?")) {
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
        return new FileAdmin() {
            protected <T> T transaction(Work<T> work) {
                return write(work::run);
            }
        };
    }

    public int purge(Instant before) {
        return write(c -> {
            int n =
                    update(
                            c,
                            "DELETE FROM history WHERE created<? AND NOT EXISTS(SELECT 1 FROM queue WHERE id=history.id)",
                            before.toEpochMilli());
            update(
                    c,
                    "DELETE FROM events WHERE stamp<? AND NOT EXISTS(SELECT 1 FROM history WHERE id=events.id)",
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
                                 "SELECT id FROM queue WHERE topic=? AND grp=? AND dead=1 ORDER BY seq LIMIT ?")) {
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
