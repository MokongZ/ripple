package com.ripple;

import com.ripple.api.util.StringPool;

import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.sql.*;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.atomic.AtomicLong;

/** Common administration over normalized SQL views. */
public abstract class JdbcAdmin implements RippleAdmin {
    private final String prefix, subs;
    private final AtomicLong lastReplySweep = new AtomicLong(Long.MIN_VALUE);

    protected JdbcAdmin(String prefix, String subs) {
        this.prefix = prefix;
        this.subs = subs;
    }

    private static void bind(PreparedStatement s, Object... args) throws SQLException {
        for (int i = 0; i < args.length; i++) {
            s.setObject(i + 1, args[i]);
        }
    }

    protected abstract <T> T transaction(Work<T> work);

    protected abstract Object idParameter(UUID id);

    protected abstract void lock(Connection c) throws SQLException;

    protected abstract int resetLocked(Connection c, String topic, String group, long from)
            throws SQLException;

    private String sql(String query) {
        return query.replace("#sub", subs).replace("#", prefix);
    }

    protected final int update(Connection c, String query, Object... args) throws SQLException {
        try (PreparedStatement s = c.prepareStatement(sql(query))) {
            bind(s, args);
            return s.executeUpdate();
        }
    }

    private <T> List<T> list(String query, Row<T> mapper, Object... args) {
        return transaction(c -> {
            try (PreparedStatement s = c.prepareStatement(sql(query))) {
                bind(s, args);
                ArrayList<T> result = new ArrayList<T>();
                try (ResultSet r = s.executeQuery()) {
                    while (r.next()) {
                        result.add(mapper.read(r));
                    }
                }
                return result;
            }
        });
    }

    protected String createTopicSql() {
        return "INSERT INTO #catalog(topic) VALUES (?) ON CONFLICT DO NOTHING";
    }

    protected String heartbeatSql() {
        return "INSERT INTO #clients VALUES(?,?,?,?) ON CONFLICT(topic,grp,instance) DO UPDATE SET stamp=excluded.stamp";
    }

    @Override
    public void createTopic(String topic) {
        if (topic.isBlank()) {
            throw new RippleArgumentException(RippleFailure.Code.INVALID_ARGUMENT, "Invalid argument");
        }
        transaction(c -> update(c, createTopicSql(), topic));
    }

    @Override
    public void rule(String topic, Rule rule) {
        if (transaction(
                c ->
                        update(
                                c,
                                "UPDATE #catalog SET policy=? WHERE topic=?",
                                rule.name(),
                                topic))
            == 0) {
            throw new RippleArgumentException(RippleFailure.Code.INVALID_ARGUMENT, "Unknown topic");
        }
    }

    @Override
    public List<Topic> topics() {
        return list(
                """
                        SELECT c.topic,count(h.id),min(h.seq),max(h.seq),c.policy FROM #catalog c
                        LEFT JOIN #history h ON h.topic=c.topic GROUP BY c.topic,c.policy ORDER BY 2 DESC,1
                        """,
                r ->
                        new Topic(
                                r.getString(1),
                                r.getLong(2),
                                r.getLong(3),
                                r.getLong(4),
                                Rule.valueOf(r.getString(5))));
    }

    @Override
    public List<Group> groups(String topic) {
        return list(
                """
                        SELECT s.grp,count(p.id),min(p.seq),sum(CASE WHEN p.dead THEN 1 ELSE 0 END)
                        FROM #sub s LEFT JOIN #outstanding p ON s.topic=p.topic AND s.grp=p.grp
                        WHERE s.topic=? GROUP BY s.grp ORDER BY s.grp
                        """,
                r -> new Group(r.getString(1), r.getLong(2), r.getLong(3), r.getLong(4)),
                topic);
    }

    @Override
    public boolean deleteGroup(String topic, String group) {
        return transaction(c -> {
            lock(c);
            int n =
                    update(
                            c,
                            "DELETE FROM #sub WHERE topic=? AND grp=? AND NOT EXISTS (SELECT 1 FROM #outstanding WHERE topic=? AND grp=?)",
                            topic,
                            group,
                            topic,
                            group);
            if (n > 0) {
                update(c, "DELETE FROM #clients WHERE topic=? AND grp=?", topic, group);
            }
            return n > 0;
        });
    }

    @Override
    public boolean deleteTopic(String topic) {
        return transaction(c -> {
            lock(c);
            // Wait for concurrent prepare before evaluating PREPARED in a fresh statement.
            if (!prefix.isEmpty()) {
                try (PreparedStatement guard = c.prepareStatement(
                        sql("SELECT topic FROM #catalog WHERE topic=? FOR UPDATE"))) {
                    guard.setString(1, topic);
                    try (ResultSet rows = guard.executeQuery()) {
                        if (!rows.next()) {
                            return false;
                        }
                    }
                }
            }
            boolean deleted = update(c, """
                    DELETE FROM #catalog WHERE topic=?
                    AND NOT EXISTS (SELECT 1 FROM #sub WHERE topic=?)
                    AND NOT EXISTS (SELECT 1 FROM #history WHERE topic=?)
                    AND NOT EXISTS (SELECT 1 FROM #message_tx WHERE topic=? AND tx_state='PREPARED')
                    """, topic, topic, topic, topic) > 0;
            if (deleted && !prefix.isEmpty()) {
                update(c, "DELETE FROM #consumer_dedup WHERE topic=?", topic);
                update(c, "DELETE FROM #sequence_cursor WHERE topic=?", topic);
            }
            return deleted;
        });
    }

    private Entry entry(ResultSet r) throws SQLException {
        Message m =
                JdbcPayload.decode(
                        r.getString("topic"),
                        r.getString("body"),
                        r.getString("ordering"),
                        r.getObject("due") == null ? null : Instant.ofEpochMilli(r.getLong("due")),
                        r.getString("headers"));
        return new Entry(
                r.getLong("seq"),
                UUID.fromString(r.getString("id")),
                m,
                r.getString("sender"),
                Instant.ofEpochMilli(r.getLong("created")));
    }

    private String metadataQuery() {
        return "SELECT seq,id,topic,created," + HistoryProjection.trace(prefix)
                + " AS trace_header FROM #history";
    }

    private Metadata metadata(ResultSet row) throws SQLException {
        UUID id = UUID.fromString(row.getString("id"));
        return new Metadata(row.getLong("seq"), id, row.getString("topic"),
                Instant.ofEpochMilli(row.getLong("created")),
                Message.decode(row.getString("trace_header"))
                        .getOrDefault(StringPool.HEADER_TRACE_ID, id.toString()));
    }

    @Override
    public Optional<Metadata> metadata(UUID id) {
        return list(metadataQuery() + " WHERE id=?", this::metadata, idParameter(id)).stream().findFirst();
    }

    @Override
    public List<Metadata> metadata(String topic, long from, int limit) {
        validateLimit(limit);
        return list(metadataQuery() + " WHERE topic=? AND seq>=? ORDER BY seq LIMIT ?",
                this::metadata, topic, from, limit);
    }

    private static void validateLimit(int limit) {
        if (limit < 1 || limit > 1000) {
            throw new RippleArgumentException(RippleFailure.Code.INVALID_ARGUMENT, "Limit 1..1000");
        }
    }

    @Override
    public List<Entry> messages(String topic, long from, int limit) {
        validateLimit(limit);
        return list(
                "SELECT * FROM #history WHERE topic=? AND seq>=? ORDER BY seq LIMIT ?",
                this::entry,
                topic,
                from,
                limit);
    }

    @Override
    public Optional<Entry> find(UUID id) {
        return list("SELECT * FROM #history WHERE id=?", this::entry, idParameter(id)).stream()
                .findFirst();
    }

    @Override
    public ReplyStore replies() {
        return new JdbcReplies(this, prefix + "replies", lastReplySweep);
    }

    @Override
    public List<Metadata> byBusinessKey(String topic, String key, long from, int limit) {
        return search(topic, StringPool.HEADER_BUSINESS_KEY, key, from, limit);
    }

    @Override
    public List<Metadata> byTraceId(String topic, String traceId, long from, int limit) {
        return search(topic, StringPool.HEADER_TRACE_ID, traceId, from, limit);
    }

    private List<Metadata> search(String topic, String name, String value, long from, int limit) {
        validateLimit(limit);
        String needle = StringPool.AMPERSAND + name + StringPool.EQUALS
                + URLEncoder.encode(value, StandardCharsets.UTF_8) + StringPool.AMPERSAND;
        String match = switch (prefix) {
            case "ripple." -> "strpos('&'||headers||'&',?)>0";
            case "ripple_" -> "LOCATE(BINARY ?,CONCAT('&',headers,'&'))>0";
            default -> "instr('&'||headers||'&',?)>0";
        };
        String base = metadataQuery() + " WHERE topic=? AND seq>=? AND ";
        String order = " ORDER BY seq LIMIT ?";
        if (name.equals(StringPool.HEADER_TRACE_ID) && value.length() == 36) {
            UUID fallback = null;
            try {
                fallback = UUID.fromString(value);
            } catch (IllegalArgumentException ignored) {
                // Explicit traces are arbitrary strings.
            }
            if (fallback != null && fallback.toString().equals(value)) {
                String predicate = "(" + match + " OR (id=? AND " + HistoryProjection.trace(prefix)
                        + " IS NULL))";
                return list(base + predicate + order, this::metadata,
                        topic, from, needle, idParameter(fallback), limit);
            }
        }
        return list(base + match + order, this::metadata, topic, from, needle, limit);
    }

    @Override
    public int resetAt(String topic, String group, Instant time) {
        return resetFrom(topic, group, 0, Objects.requireNonNull(time));
    }

    @Override
    public int resetTopic(String topic, long from) {
        if (from < 0) {
            throw new RippleArgumentException(RippleFailure.Code.INVALID_ARGUMENT, "Negative offset");
        }
        return transaction(c -> {
            lock(c);
            ArrayList<String> groups = new ArrayList<String>();
            try (PreparedStatement s =
                         c.prepareStatement(sql("SELECT grp FROM #sub WHERE topic=?"))) {
                bind(s, topic);
                try (ResultSet r = s.executeQuery()) {
                    while (r.next()) {
                        groups.add(r.getString(1));
                    }
                }
            }
            int n = 0;
            for (String group : groups) {
                n += resetLocked(c, topic, group, from);
            }
            return n;
        });
    }

    @Override
    public int reset(String topic, String group, long from) {
        return resetFrom(topic, group, from, null);
    }

    private int resetFrom(String topic, String group, long from, Instant time) {
        if (from < 0) {
            throw new RippleArgumentException(RippleFailure.Code.INVALID_ARGUMENT, "Negative offset");
        }
        return transaction(c -> {
            lock(c);
            try (PreparedStatement s =
                         c.prepareStatement(sql("SELECT 1 FROM #sub WHERE topic=? AND grp=?"))) {
                bind(s, topic, group);
                try (ResultSet r = s.executeQuery()) {
                    if (!r.next()) {
                        throw new RippleArgumentException(RippleFailure.Code.INVALID_ARGUMENT, "Unknown group");
                    }
                }
            }
            if (time == null) {
                return resetLocked(c, topic, group, from);
            }
            long offset;
            try (PreparedStatement query = c.prepareStatement(
                    sql("SELECT min(seq) FROM #history WHERE topic=? AND created>=?"))) {
                bind(query, topic, time.toEpochMilli());
                try (ResultSet row = query.executeQuery()) {
                    row.next();
                    offset = row.getLong(1);
                    if (row.wasNull()) {
                        offset = Long.MAX_VALUE;
                    }
                }
            }
            return resetLocked(c, topic, group, offset);
        });
    }

    @Override
    public List<Trace> trace(UUID id) {
        return list(
                "SELECT grp,action,worker,stamp FROM #events WHERE id=? ORDER BY seq",
                r ->
                        new Trace(
                                r.getString(1),
                                r.getString(2),
                                r.getString(3),
                                Instant.ofEpochMilli(r.getLong(4))),
                id.toString());
    }

    @Override
    public void record(StorageEngine.Delivery d, String action) {
        transaction(c ->
                update(
                        c,
                        "INSERT INTO #events(id,grp,action,worker,stamp) VALUES(?,?,?,?,?)",
                        d.id().toString(),
                        d.group(),
                        action,
                        Thread.currentThread().getName(),
                        System.currentTimeMillis()));
    }

    @Override
    public void heartbeat(String topic, String group, String instance) {
        transaction(
                c -> update(c, heartbeatSql(), topic, group, instance, System.currentTimeMillis()));
    }

    @Override
    public List<Client> clients(Instant since) {
        return list(
                "SELECT * FROM #clients WHERE stamp>=?",
                r ->
                        new Client(
                                r.getString(1),
                                r.getString(2),
                                r.getString(3),
                                Instant.ofEpochMilli(r.getLong(4))),
                since.toEpochMilli());
    }

    protected interface Work<T> {
        T run(Connection c) throws SQLException;
    }

    private interface Row<T> {
        T read(ResultSet r) throws SQLException;
    }
}
