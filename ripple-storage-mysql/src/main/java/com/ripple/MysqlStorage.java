package com.ripple;

import static com.ripple.JdbcQueueUpdates.update;

import java.sql.*;
import java.time.*;
import java.util.*;
import javax.sql.DataSource;

public final class MysqlStorage implements StorageEngine {
    private final int compressionThreshold;
    private static final System.Logger LOG = System.getLogger(MysqlStorage.class.getName());
    private static final String INSERT_HISTORY =
            """
                    INSERT INTO ripple_history (id, topic, body, ordering, due, sender, created, headers)
                    SELECT ?, topic, ?, ?, ?, ?, ?, ?
                    FROM ripple_catalog
                    WHERE topic = ? AND policy IN ('FULL', 'WRITE')
                    """;
    private static final String INSERT_QUEUE =
            """
                    INSERT INTO ripple_queue (id, topic, grp, body, ordering, due, available)
                    SELECT ?, topic, grp, ?, ?, ?, ?
                    FROM ripple_sub
                    WHERE topic = ?
                    """;
    private static final String CHECK_READABLE =
            "SELECT topic FROM ripple_catalog WHERE topic=? AND policy IN ('FULL','READ') FOR SHARE";
    private static final String CLAIM =
            """
                    SELECT q.*, h.headers, h.seq AS original_seq
                    FROM ripple_queue q
                    JOIN ripple_history h USING (id)
                    WHERE q.topic = ?
                      AND grp = ?
                      AND available <= ?
                      AND dead = 0
                      AND NOT EXISTS (
                          SELECT 1
                          FROM ripple_queue p
                          WHERE p.topic = q.topic
                            AND p.grp = q.grp
                            AND p.ordering = q.ordering
                            AND p.seq < q.seq
                            AND p.skipped = 0
                      )
                    ORDER BY available, q.seq
                    LIMIT ?
                    FOR UPDATE OF q SKIP LOCKED
                    """;
    private static final String PURGE_HISTORY =
            """
                    DELETE FROM ripple_history
                    WHERE created < ?
                      AND NOT EXISTS (SELECT 1 FROM ripple_queue WHERE id = ripple_history.id)
                    LIMIT ?
                    """;
    private static final String PURGE_DEDUP =
            """
                    DELETE FROM ripple_consumer_dedup
                    WHERE recorded_at < ?
                      AND NOT EXISTS (SELECT 1 FROM ripple_history WHERE id = ripple_consumer_dedup.id)
                    LIMIT ?
                    """;
    private static final String PURGE_EVENTS =
            """
                    DELETE FROM ripple_events
                    WHERE stamp < ?
                      AND NOT EXISTS (SELECT 1 FROM ripple_history WHERE id = ripple_events.id)
                    LIMIT ?
                    """;
    private final DataSource source;
    private final JdbcScope scope = new JdbcScope();
    private final MysqlCoordination coordination;
    private final RippleAdmin admin = new MysqlAdmin() {
        @Override
        protected <T> T transaction(Work<T> work) {
            return write(work::run);
        }
    };

    public MysqlStorage(DataSource source) {
        this(source, null);
    }

    public MysqlStorage(DataSource source, MysqlCoordination coordination) {
        this(source, coordination, 0);
    }

    MysqlStorage(DataSource source, MysqlCoordination coordination, int compressionThreshold) {
        this.compressionThreshold = compressionThreshold;
        this.source = Objects.requireNonNull(source);
        this.coordination = coordination;
    }

    @Override
    public AutoCloseable listen(Runnable wake) {
        if (coordination != null) {
            try {
                return coordination.listen(wake);
            } catch (RuntimeException failure) {
                LOG.log(System.Logger.Level.WARNING, "Notification listener unavailable, polling", failure);
            }
        }
        return StorageEngine.super.listen(wake);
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
        MysqlSchemaCheck.verify(source);
    }

    private <T> T write(JdbcScope.Work<T> operation) {
        return scope.run(source, true, operation);
    }

    @Override
    public boolean advanceSequence(Delivery d, String stream, long sequence) {
        return JdbcSequence.MYSQL.advance(scope, source, d, stream, sequence);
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
            JdbcSubscription.MYSQL.register(c, topic, group, contract);
            return null;
        });
    }

    @Override
    public boolean beginConsumption(Delivery delivery, String key) {
        return JdbcDedup.MYSQL.consume(scope, source, delivery, key);
    }

    @Override
    public MessageTransactions transactions() {
        return new JdbcTransactions("ripple_message_tx", false, compressionThreshold) {
            @Override
            <T> T transaction(Work<T> work) {
                return write(work::run);
            }

            @Override
            void signalPublication() {
                signal();
            }

            @Override
            UUID publish(Connection c, Message message) throws SQLException {
                lockTopic(c, message.topic(), message.orderKey() != null);
                return append(c, message);
            }
        };
    }

    @Override
    public UUID append(Message m) {
        return appendBatch(List.of(m)).get(0);
    }

    @Override
    public List<UUID> appendBatch(List<Message> messages) {
        Map<String, Boolean> topicLocks = new TreeMap<>();
        for (Message m : messages) {
            topicLocks.merge(m.topic(), m.orderKey() != null, Boolean::logicalOr);
        }
        List<UUID> result =
                write(c -> {
                    for (Map.Entry<String, Boolean> entry : topicLocks.entrySet()) {
                        lockTopic(c, entry.getKey(), entry.getValue());
                    }
                    List<UUID> ids = new ArrayList<>();
                    for (Message m : messages) {
                        ids.add(append(c, m));
                    }
                    return List.copyOf(ids);
                });
        if (!result.isEmpty()) {
            signal();
        }
        return result;
    }

    private void signal() {
        if (coordination != null) {
            try {
                coordination.signal();
            } catch (RuntimeException failure) {
                // A lost hint must not turn a successful database write into a send failure.
                LOG.log(System.Logger.Level.WARNING, "Notification failed, polling", failure);
            }
        }
    }

    @Override
    public boolean cancel(UUID id, String group) {
        return write(c ->
                update(
                        c,
                        "DELETE FROM ripple_queue WHERE id=? AND grp=? AND attempts=0 AND dead=0 AND lease IS NULL",
                        id.toString(),
                        group)
                == 1);
    }

    @Override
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

    static void lockTopic(Connection c, String topic) throws SQLException {
        lockTopic(c, topic, true);
    }

    static void lockTopic(Connection c, String topic, boolean exclusive) throws SQLException {
        String sql = exclusive
                ? "SELECT topic FROM ripple_catalog WHERE topic=? FOR UPDATE"
                : "SELECT topic FROM ripple_catalog WHERE topic=? FOR SHARE";
        try (PreparedStatement s = c.prepareStatement(sql)) {
            s.setString(1, topic);
            try (ResultSet rows = s.executeQuery()) {
                if (!rows.next()) {
                    throw new RippleException(RippleFailure.Code.ACCESS_DENIED, "Unknown topic");
                }
            }
        }
    }

    private UUID append(Connection c, Message m) throws SQLException {
        UUID existing = JdbcDedup.MYSQL.existing(c, m);
        if (existing != null) {
            return existing;
        }
        UUID id = UUID.randomUUID();
        JdbcPayload payload = JdbcPayload.encode(m, compressionThreshold);
        Long due = m.deliverAt() == null ? null : m.deliverAt().toEpochMilli();
        if (update(
                c,
                INSERT_HISTORY,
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
                        INSERT_QUEUE,
                        id.toString(),
                        payload.body(),
                        m.orderKey(),
                        due,
                        due == null ? System.currentTimeMillis() : due,
                        m.topic());
        if (n == 0) {
            throw new RippleException(RippleFailure.Code.DELIVERY, "No subscription for " + m.topic());
        }
        JdbcDedup.MYSQL.remember(c, m, id);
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
            // Shared with other consumers, exclusive against an administrative reset.
            try (PreparedStatement rule = c.prepareStatement(CHECK_READABLE)) {
                rule.setString(1, topic);
                try (ResultSet rows = rule.executeQuery()) {
                    if (!rows.next()) {
                        return List.of();
                    }
                }
            }
            try (PreparedStatement s = c.prepareStatement(CLAIM)) {
                s.setString(1, topic);
                s.setString(2, group);
                s.setLong(3, System.currentTimeMillis());
                s.setInt(4, limit);
                try (ResultSet rows = s.executeQuery()) {
                    return JdbcClaims.MYSQL.lease(c, rows, topic, group, lease);
                }
            }
        });
    }

    @Override
    public boolean ack(Delivery d) {
        return write(c -> JdbcQueueUpdates.MYSQL.ack(c, d));
    }

    private boolean change(Delivery d, Duration delay, boolean renew, boolean dead) {
        if (delay.isNegative() || (renew && delay.toMillis() < 1)) {
            throw new RippleArgumentException(RippleFailure.Code.INVALID_ARGUMENT, "Invalid argument");
        }
        return write(c -> JdbcQueueUpdates.MYSQL.change(c, d, delay, renew, dead));
    }

    @Override
    public boolean retry(Delivery d, Duration delay) {
        return change(d, delay, false, false);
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
        return write(c -> JdbcQueueUpdates.MYSQL.fail(c, d, skip, reason));
    }

    @Override
    public Optional<String> failure(UUID id, String group) {
        return write(c -> JdbcDeliveryQueries.MYSQL.failure(c, id, group));
    }

    @Override
    public boolean redrive(UUID id, String group) {
        return write(c -> MysqlRedrive.run(c, id, group));
    }

    @Override
    public long pending(String topic, String group, boolean dead) {
        return write(c -> JdbcDeliveryQueries.MYSQL.pending(c, topic, group, dead));
    }

    @Override
    public RippleAdmin admin() {
        return admin;
    }

    @Override
    public int purge(Instant before) {
        return coordination == null ? cleanup(before) : coordination.purge(() -> cleanup(before));
    }

    private static final int PURGE_BATCH = 5000;

    private int cleanup(Instant before) {
        long cutoff = before.toEpochMilli();
        int total = 0;
        while (true) {
            int removed = write(c -> update(c, PURGE_HISTORY, cutoff, PURGE_BATCH));
            total += removed;
            if (removed < PURGE_BATCH) {
                break;
            }
        }
        while (true) {
            int removedDedup = write(c -> update(c, PURGE_DEDUP, cutoff, PURGE_BATCH));
            if (removedDedup < PURGE_BATCH) {
                break;
            }
        }
        while (true) {
            int removedEvents = write(c -> update(c, PURGE_EVENTS, cutoff, PURGE_BATCH));
            if (removedEvents < PURGE_BATCH) {
                break;
            }
        }
        return total;
    }

    @Override
    public List<UUID> deadLetters(String topic, String group, int limit) {
        if (limit < 1) {
            throw new RippleArgumentException(RippleFailure.Code.INVALID_ARGUMENT, "Invalid argument");
        }
        return write(c -> JdbcDeliveryQueries.MYSQL.deadLetters(c, topic, group, limit));
    }
}
