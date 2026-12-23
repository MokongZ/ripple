package com.ripple;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

/** The decision row and the actual publication always use the same connection. */
abstract class JdbcTransactions implements MessageTransactions {
    private final String table;
    private final String lock;

    private final int compressionThreshold;

    JdbcTransactions(String table, boolean sqlite, int compressionThreshold) {
        this.compressionThreshold = compressionThreshold;
        this.table = table;
        this.lock = sqlite ? "" : " FOR UPDATE";
    }

    interface Work<T> {
        T run(Connection connection) throws SQLException;
    }

    abstract <T> T transaction(Work<T> work);
    abstract UUID publish(Connection connection, Message message) throws SQLException;

    private long deadline(Duration delay) {
        if (delay.toMillis() < 1) {
            throw new RippleArgumentException(RippleFailure.Code.INVALID_ARGUMENT, "Check interval must be at least one millisecond");
        }
        return Math.addExact(System.currentTimeMillis(), delay.toMillis());
    }

    public UUID prepare(Message message, Duration checkAfter) {
        UUID id = UUID.randomUUID();
        return transaction(c -> {
            if (!lock.isEmpty()) {
                String catalog = table.replace("message_tx", "catalog");
                try (PreparedStatement guard = c.prepareStatement(
                        "SELECT topic FROM " + catalog + " WHERE topic=? FOR SHARE")) {
                    guard.setString(1, message.topic());
                    try (ResultSet rows = guard.executeQuery()) {
                        rows.next(); // Preparing before a topic is created is supported.
                    }
                }
            }
            String sql = "INSERT INTO " + table
                    + "(tx_id,topic,body,order_key,due,headers,next_check,tx_state,checks,prepared_at)"
                    + " VALUES(?,?,?,?,?,?,?,'PREPARED',0,?)";
            try (PreparedStatement s = c.prepareStatement(sql)) {
                s.setString(1, id.toString());
                s.setString(2, message.topic());
                JdbcPayload payload = JdbcPayload.encode(message, compressionThreshold);
                s.setString(3, payload.body());
                s.setString(4, message.orderKey());
                s.setString(5, message.deliverAt() == null ? null : message.deliverAt().toString());
                s.setString(6, payload.headers());
                s.setLong(7, deadline(checkAfter));
                s.setLong(8, System.currentTimeMillis());
                s.executeUpdate();
                return id;
            }
        });
    }

    @Override
    public List<Pending> pending(int limit) {
        if (limit < 1 || limit > 1000) {
            throw new RippleArgumentException(RippleFailure.Code.INVALID_ARGUMENT, "Limit 1..1000");
        }
        return transaction(c -> {
            String sql = "SELECT tx_id,topic,prepared_at,next_check,checks,check_base FROM " + table
                    + " WHERE tx_state='PREPARED' ORDER BY next_check,tx_id LIMIT ?";
            try (PreparedStatement query = c.prepareStatement(sql)) {
                query.setInt(1, limit);
                List<Pending> result = new ArrayList<>();
                try (ResultSet rows = query.executeQuery()) {
                    while (rows.next()) {
                        result.add(new Pending(UUID.fromString(rows.getString(1)), rows.getString(2),
                                rows.getLong(3), rows.getLong(4), rows.getInt(5) - rows.getInt(6),
                                rows.getInt(5)));
                    }
                }
                return Collections.unmodifiableList(result);
            }
        });
    }

    @Override
    public Summary summary(int maxChecks) {
        if (maxChecks < 0) {
            throw new RippleArgumentException(RippleFailure.Code.INVALID_ARGUMENT, "Negative maxChecks");
        }
        return transaction(c -> {
            String sql = "SELECT count(*),sum(CASE WHEN checks-check_base>=? AND next_check<=?"
                    + " THEN 1 ELSE 0 END),min(prepared_at) FROM " + table + " WHERE tx_state='PREPARED'";
            try (PreparedStatement query = c.prepareStatement(sql)) {
                long now = System.currentTimeMillis();
                query.setInt(1, maxChecks == 0 ? Integer.MAX_VALUE : maxChecks);
                query.setLong(2, now);
                try (ResultSet row = query.executeQuery()) {
                    row.next();
                    long oldest = row.getLong(3);
                    return new Summary(row.getLong(1), row.getLong(2),
                            oldest == 0 ? 0 : Math.max(0, now - oldest));
                }
            }
        });
    }

    @Override
    public boolean resume(UUID id, int generation) {
        return transaction(c -> {
            String sql = "UPDATE " + table + " SET check_base=?,checks=?,next_check=?"
                    + " WHERE tx_id=? AND tx_state='PREPARED' AND checks=? AND checks>check_base";
            try (PreparedStatement update = c.prepareStatement(sql)) {
                int next = Math.incrementExact(generation);
                update.setInt(1, next);
                update.setInt(2, next);
                update.setLong(3, System.currentTimeMillis());
                update.setString(4, id.toString());
                update.setInt(5, generation);
                return update.executeUpdate() == 1;
            }
        });
    }

    private Status read(ResultSet row, UUID id) throws SQLException {
        if (!row.next()) {
            throw new NoSuchElementException("Unknown message transaction " + id);
        }
        String published = row.getString("published_id");
        return new Status(State.valueOf(row.getString("tx_state")),
                published == null ? null : UUID.fromString(published), row.getInt("checks"));
    }

    public Status status(UUID id) {
        return transaction(c -> {
            try (PreparedStatement s = c.prepareStatement(
                    "SELECT tx_state,published_id,checks FROM " + table + " WHERE tx_id=?")) {
                s.setString(1, id.toString());
                try (ResultSet row = s.executeQuery()) {
                    return read(row, id);
                }
            }
        });
    }

    private Message message(ResultSet row) throws SQLException {
        String due = row.getString("due");
        return JdbcPayload.decode(row.getString("topic"), row.getString("body"), row.getString("order_key"),
                due == null ? null : Instant.parse(due), row.getString("headers"));
    }

    private static final class Resolution {
        private final Status status;
        private final boolean published;

        Resolution(Status status, boolean published) {
            this.status = status;
            this.published = published;
        }

        Status status() {
            return status;
        }

        boolean published() {
            return published;
        }
    }

    void signalPublication() {
    }

    public Status resolve(UUID id, State decision, Check check) {
        Objects.requireNonNull(decision);
        if (decision == State.PREPARED || (check != null && !check.transactionId().equals(id))) {
            throw new RippleArgumentException(RippleFailure.Code.INVALID_ARGUMENT, "Invalid transaction decision");
        }
        Resolution result = transaction(c -> {
            Status current;
            Message pending;
            try (PreparedStatement s = c.prepareStatement(
                    "SELECT * FROM " + table + " WHERE tx_id=?" + lock)) {
                s.setString(1, id.toString());
                try (ResultSet row = s.executeQuery()) {
                    current = read(row, id);
                    if (current.state() != State.PREPARED) {
                        if (check == null && current.state() != decision) {
                            throw new RippleException(RippleFailure.Code.TRANSACTION_CONFLICT, "Transaction already " + current.state());
                        }
                        return new Resolution(current, false);
                    }
                    if (check != null && check.attempt() != current.checks()) {
                        return new Resolution(current, false);
                    }
                    pending = message(row);
                }
            }
            UUID published = decision == State.COMMITTED ? publish(c, pending) : null;
            String sql = "UPDATE " + table + " SET tx_state=?,published_id=?,body=NULL,"
                    + "order_key=NULL,due=NULL,headers=NULL,next_check=NULL WHERE tx_id=?";
            try (PreparedStatement s = c.prepareStatement(sql)) {
                s.setString(1, decision.name());
                s.setString(2, published == null ? null : published.toString());
                s.setString(3, id.toString());
                if (s.executeUpdate() != 1) {
                    throw new SQLException("Missing transaction during resolution");
                }
            }
            return new Resolution(new Status(decision, published, current.checks()), published != null);
        });
        if (result.published()) {
            signalPublication();
        }
        return result.status();
    }

    public Optional<Check> claimCheck(String topic, Duration retryAfter) {
        return claimCheck(topic, retryAfter, 0);
    }

    public Optional<Check> claimCheck(String topic, Duration retryAfter, int maxChecks) {
        return transaction(c -> {
            if (maxChecks < 0) {
                throw new RippleArgumentException(RippleFailure.Code.INVALID_ARGUMENT, "Negative maxChecks");
            }
            String sql = "SELECT * FROM " + table
                    + " WHERE topic=? AND tx_state='PREPARED' AND next_check<=? AND checks-check_base<?"
                    + " ORDER BY next_check,tx_id LIMIT 1"
                    + (lock.isEmpty() ? "" : lock + " SKIP LOCKED");
            Check check;
            try (PreparedStatement s = c.prepareStatement(sql)) {
                s.setString(1, topic);
                s.setLong(2, System.currentTimeMillis());
                s.setInt(3, maxChecks == 0 ? Integer.MAX_VALUE : maxChecks);
                try (ResultSet row = s.executeQuery()) {
                    if (!row.next()) {
                        return Optional.empty();
                    }
                    check = new Check(UUID.fromString(row.getString("tx_id")),
                            message(row), row.getInt("checks") + 1);
                }
            }
            try (PreparedStatement s = c.prepareStatement(
                    "UPDATE " + table + " SET next_check=?,checks=? WHERE tx_id=?")) {
                s.setLong(1, deadline(retryAfter));
                s.setInt(2, check.attempt());
                s.setString(3, check.transactionId().toString());
                s.executeUpdate();
            }
            return Optional.of(check);
        });
    }
}
