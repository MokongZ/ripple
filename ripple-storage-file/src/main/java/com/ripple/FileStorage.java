package com.ripple;

import static com.ripple.JdbcQueueUpdates.update;

import java.nio.file.Path;
import java.sql.*;
import java.time.*;
import java.util.*;

/** SQLite file. Each operation opens a short-lived connection. */
public final class FileStorage implements StorageEngine {
    private final int compressionThreshold;
    private final String url;
    private final RippleAdmin admin = new FileAdmin() {
        @Override
        protected <T> T transaction(Work<T> work) {
            return write(work::run);
        }
    };

    private static final int SCHEMA_VERSION = 9;
    private static final List<Migration> MIGRATIONS =
            List.of(
                    FileStorage::initialSchema,
                    FileStorage::addDeliveryFlags,
                    FileStorage::addHistoryHeaders,
                    FileStorage::addDedup,
                    c -> update(c, "CREATE INDEX IF NOT EXISTS q_available "
                            + "ON queue(topic,grp,dead,available,seq)"),
                    FileStorage::addTransactions,
                    c -> {
                        update(c, "ALTER TABLE message_tx ADD COLUMN prepared_at INTEGER");
                        update(c, "ALTER TABLE message_tx ADD COLUMN check_base INTEGER NOT NULL DEFAULT 0");
                        update(c, "UPDATE message_tx SET prepared_at=? WHERE tx_state='PREPARED'",
                                System.currentTimeMillis());
                    },
                    c -> {
                        update(c, "ALTER TABLE sub ADD COLUMN contract TEXT");
                        update(c, "CREATE TABLE replies(id TEXT PRIMARY KEY,expires BIGINT NOT NULL,body TEXT)");
                        update(c, "CREATE INDEX reply_expiry ON replies(expires)");
                    },
                    c -> {
                        update(c, "CREATE INDEX IF NOT EXISTS history_topic_seq ON history(topic,seq)");
                        update(c, "CREATE INDEX IF NOT EXISTS history_created ON history(created)");
                        update(c, "CREATE INDEX IF NOT EXISTS events_stamp ON events(stamp)");
                    });

    private static void addTransactions(Connection c) throws SQLException {
        update(c, "CREATE TABLE message_tx(tx_id TEXT PRIMARY KEY, topic TEXT NOT NULL,"
                + "body TEXT, order_key TEXT, due TEXT, headers TEXT, next_check INTEGER,"
                + "tx_state TEXT NOT NULL, checks INTEGER NOT NULL, published_id TEXT)");
        update(c, "CREATE INDEX tx_due ON message_tx(topic,tx_state,next_check,tx_id)");
    }

    private static void addDedup(Connection c) throws SQLException {
        update(c, "CREATE TABLE dedup(topic TEXT,scope_key TEXT,dedup_key TEXT,id TEXT NOT NULL,"
                + "PRIMARY KEY(topic,scope_key,dedup_key))");
        update(c, "CREATE INDEX dedup_id ON dedup(id)");
        update(c, "CREATE TRIGGER forget_key AFTER DELETE ON history "
                + "BEGIN DELETE FROM dedup WHERE id=OLD.id; END");
    }

    public FileStorage(Path file) {
        this(file, true, 0);
    }

    /** Open an existing database without creating or migrating its schema. */
    public static FileStorage openExisting(Path file) {
        return new FileStorage(file, false, 0);
    }

    FileStorage(Path file, boolean migrateSchema, int compressionThreshold) {
        this.compressionThreshold = compressionThreshold;
        url = migrateSchema ? "jdbc:sqlite:" + file.toAbsolutePath()
                : "jdbc:sqlite:" + file.toAbsolutePath().toUri() + "?mode=rw";
        write(c -> {
            if (migrateSchema) {
                migrate(c);
            } else if (userVersion(c) != SCHEMA_VERSION) {
                throw new RippleException(RippleFailure.Code.CONFIGURATION, "Upgrade the RippleMQ file before opening the console");
            }
            return null;
        });
    }

    private interface Migration {
        void apply(Connection c) throws SQLException;
    }

    private static void migrate(Connection c) throws SQLException {
        int version = userVersion(c);
        if (version > SCHEMA_VERSION) {
            throw new RippleException(RippleFailure.Code.CONFIGURATION, "Unsupported SQLite schema version " + version);
        }
        for (int next = version; next < SCHEMA_VERSION; next++) {
            MIGRATIONS.get(next).apply(c);
            update(c, "PRAGMA user_version = " + (next + 1));
        }
    }

    private static int userVersion(Connection c) throws SQLException {
        try (Statement s = c.createStatement();
             ResultSet r = s.executeQuery("PRAGMA user_version")) {
            return r.next() ? r.getInt(1) : 0;
        }
    }

    /** 新库直接建最终表结构；旧库会由后续迁移补齐缺失列。 */
    private static void initialSchema(Connection c) throws SQLException {
        update(c, "CREATE TABLE IF NOT EXISTS sub(topic TEXT, grp TEXT, PRIMARY KEY(topic, grp))");
        update(c, """
                CREATE TABLE IF NOT EXISTS queue (
                    seq          INTEGER PRIMARY KEY AUTOINCREMENT,
                    id           TEXT,
                    topic        TEXT,
                    grp          TEXT,
                    body         TEXT,
                    ordering     TEXT,
                    due          INTEGER,
                    available    INTEGER,
                    lease        TEXT,
                    attempts     INTEGER DEFAULT 0,
                    dead         INTEGER DEFAULT 0,
                    skipped      INTEGER NOT NULL DEFAULT 0,
                    failure_type TEXT,
                    UNIQUE (id, grp)
                )
                """);
        update(c, "CREATE INDEX IF NOT EXISTS q_ready ON queue(topic, grp, ordering, seq)");
        update(c, "CREATE TABLE IF NOT EXISTS catalog(topic TEXT PRIMARY KEY, policy TEXT NOT NULL DEFAULT 'FULL')");
        update(c, """
                CREATE TABLE IF NOT EXISTS clients (
                    topic    TEXT,
                    grp      TEXT,
                    instance TEXT,
                    stamp    BIGINT,
                    PRIMARY KEY (topic, grp, instance)
                )
                """);
        update(c, """
                CREATE TABLE IF NOT EXISTS events (
                    seq    INTEGER PRIMARY KEY AUTOINCREMENT,
                    id     TEXT,
                    grp    TEXT,
                    action TEXT,
                    worker TEXT,
                    stamp  BIGINT
                )
                """);
        update(c, "CREATE INDEX IF NOT EXISTS events_id ON events(id)");
        update(c, """
                CREATE TABLE IF NOT EXISTS history (
                    seq      INTEGER PRIMARY KEY AUTOINCREMENT,
                    id       TEXT UNIQUE,
                    topic    TEXT,
                    body     TEXT,
                    ordering TEXT,
                    due      INTEGER,
                    sender   TEXT,
                    created  BIGINT,
                    headers  TEXT
                )
                """);
        update(c, """
                CREATE VIEW IF NOT EXISTS outstanding AS
                SELECT q.id, q.topic, h.seq, q.grp, q.dead
                FROM queue q
                JOIN history h ON q.id = h.id
                """);
        update(c, "INSERT OR IGNORE INTO catalog(topic) SELECT DISTINCT topic FROM sub");
        update(c, """
                INSERT OR IGNORE INTO history (id, topic, body, ordering, due, created)
                SELECT id, topic, body, ordering, due, 0
                FROM queue
                ORDER BY seq
                """);
    }

    /** 0.1 及更早版本创建的 queue 表没有这两个列。 */
    private static void addDeliveryFlags(Connection c) throws SQLException {
        if (!hasColumn(c, "queue", "skipped")) {
            update(c, "ALTER TABLE queue ADD COLUMN skipped INTEGER NOT NULL DEFAULT 0");
        }
        if (!hasColumn(c, "queue", "failure_type")) {
            update(c, "ALTER TABLE queue ADD COLUMN failure_type TEXT");
        }
    }

    /** 0.1 及更早版本创建的 history 表没有 headers 列。 */
    private static void addHistoryHeaders(Connection c) throws SQLException {
        if (!hasColumn(c, "history", "headers")) {
            update(c, "ALTER TABLE history ADD COLUMN headers TEXT");
        }
    }

    private static boolean hasColumn(Connection c, String table, String column)
            throws SQLException {
        try (Statement s = c.createStatement();
             ResultSet r =
                     s.executeQuery(
                             "SELECT count(*) FROM pragma_table_info('"
                                     + table
                                     + "') WHERE name='"
                                     + column
                                     + "'")) {
            return r.next() && r.getInt(1) > 0;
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
            throw new RippleException(RippleFailure.Code.STORAGE, "SQLite operation failed", e);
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
        write(c -> {
            JdbcSubscription.FILE.register(c, topic, group, contract);
            return null;
        });
    }

    @Override
    public MessageTransactions transactions() {
        return new JdbcTransactions("message_tx", true, compressionThreshold) {
            @Override
            <T> T transaction(Work<T> work) {
                return write(work::run);
            }

            @Override
            UUID publish(Connection c, Message message) throws SQLException {
                return append(c, message);
            }
        };
    }

    @Override
    public UUID append(Message m) {
        return write(c -> append(c, m));
    }

    @Override
    public List<UUID> appendBatch(List<Message> messages) {
        return write(c -> {
            List<UUID> ids = new ArrayList<>();
            for (Message m : messages) {
                ids.add(append(c, m));
            }
            return List.copyOf(ids);
        });
    }

    @Override
    public boolean cancel(UUID id, String group) {
        return write(c ->
                update(
                        c,
                        "DELETE FROM queue WHERE id=? AND grp=? AND attempts=0 AND dead=0 AND lease IS NULL",
                        id.toString(),
                        group)
                == 1);
    }

    @Override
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
        UUID existing = JdbcDedup.FILE.existing(c, m);
        if (existing != null) {
            return existing;
        }
        UUID id = UUID.randomUUID();
        JdbcPayload payload = JdbcPayload.encode(m, compressionThreshold);
        Long due = m.deliverAt() == null ? null : m.deliverAt().toEpochMilli();
        if (update(
                c,
                "INSERT INTO history(id,topic,body,ordering,due,sender,created,headers) SELECT ?,topic,?,?,?,?,?,? FROM catalog WHERE topic=? AND policy IN ('FULL','WRITE')",
                id.toString(),
                payload.body(),
                m.orderKey(),
                due,
                Thread.currentThread().getName(),
                System.currentTimeMillis(),
                payload.headers(),
                m.topic())
            == 0) {
            throw new RippleException(RippleFailure.Code.ACCESS_DENIED, "Topic not writable");
        }
        int n =
                update(
                        c,
                        """
                                INSERT INTO queue(id,topic,grp,body,ordering,due,available)
                                SELECT ?,topic,grp,?,?,?,? FROM sub WHERE topic=?
                                """,
                        id.toString(),
                        payload.body(),
                        m.orderKey(),
                        due,
                        due == null ? System.currentTimeMillis() : due,
                        m.topic());
        if (n == 0) {
            throw new RippleException(RippleFailure.Code.DELIVERY, "No subscription for " + m.topic());
        }
        JdbcDedup.FILE.remember(c, m, id);
        return id;
    }

    @Override
    public Optional<Delivery> claim(String topic, String group, Duration lease) {
        return claimBatch(topic, group, lease, 1).stream().findFirst();
    }

    @Override
    public List<Delivery> claimBatch(String topic, String group, Duration lease, int limit) {
        StorageEngine.validateClaim(lease, limit);
        return write(c -> {
            try (PreparedStatement s =
                         c.prepareStatement(
                                 """
                                         SELECT q.*,h.headers,h.seq AS original_seq FROM queue q JOIN history h USING(id) WHERE q.topic IN (SELECT topic FROM catalog WHERE policy IN ('FULL','READ')) AND q.topic=? AND grp=? AND available<=? AND dead=0
                                           AND NOT EXISTS (SELECT 1 FROM queue p WHERE p.topic=q.topic AND p.grp=q.grp
                                               AND p.ordering=q.ordering AND p.seq<q.seq AND p.skipped=0)
                                         ORDER BY available,q.seq LIMIT ?
                                         """)) {
                s.setString(1, topic);
                s.setString(2, group);
                s.setLong(3, System.currentTimeMillis());
                s.setInt(4, limit);
                try (ResultSet rows = s.executeQuery()) {
                    return JdbcClaims.FILE.lease(c, rows, topic, group, lease);
                }
            }
        });
    }

    @Override
    public boolean ack(Delivery d) {
        return write(c -> JdbcQueueUpdates.FILE.ack(c, d));
    }

    private boolean change(Delivery d, Duration delay, boolean renew, boolean dead) {
        if (delay.isNegative() || (renew && delay.toMillis() < 1)) {
            throw new RippleArgumentException(RippleFailure.Code.INVALID_ARGUMENT, "Invalid argument");
        }
        return write(c -> JdbcQueueUpdates.FILE.change(c, d, delay, renew, dead));
    }

    @Override
    public boolean retry(Delivery d, Duration delay) {
        return change(d, delay, false, false);
    }

    private interface Operation<T> {
        T run(Connection c) throws SQLException;
    }

    @Override
    public boolean renew(Delivery d, Duration lease) {
        return change(d, lease, true, false);
    }

    @Override
    public boolean deadLetter(Delivery d) {
        return change(d, Duration.ZERO, false, true);
    }

    @Override
    public boolean fail(Delivery d, boolean skip, String reason) {
        return write(c -> JdbcQueueUpdates.FILE.fail(c, d, skip, reason));
    }

    @Override
    public Optional<String> failure(UUID id, String group) {
        return write(c -> JdbcDeliveryQueries.FILE.failure(c, id, group));
    }

    @Override
    public boolean redrive(UUID id, String group) {
        return write(c -> update(c, """
                UPDATE queue SET dead=0,skipped=0,failure_type=NULL,attempts=0,available=0
                WHERE id=? AND grp=? AND dead=1 AND NOT EXISTS (
                    SELECT 1 FROM queue busy WHERE busy.topic=queue.topic AND busy.grp=queue.grp
                        AND busy.ordering=queue.ordering AND busy.lease IS NOT NULL AND busy.available>?)
                """, id.toString(), group, System.currentTimeMillis()) == 1);
    }

    @Override
    public long pending(String topic, String group, boolean dead) {
        return write(c -> JdbcDeliveryQueries.FILE.pending(c, topic, group, dead));
    }

    @Override
    public RippleAdmin admin() {
        return admin;
    }

    @Override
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

    @Override
    public List<UUID> deadLetters(String topic, String group, int limit) {
        if (limit < 1) {
            throw new RippleArgumentException(RippleFailure.Code.INVALID_ARGUMENT, "Invalid argument");
        }
        return write(c -> JdbcDeliveryQueries.FILE.deadLetters(c, topic, group, limit));
    }
}
