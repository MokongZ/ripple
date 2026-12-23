package com.ripple;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.UUID;
import javax.sql.DataSource;

/** All operations participate in the enclosing append or listener transaction. */
enum JdbcDedup {
    POSTGRES("ripple.dedup"),
    MYSQL("ripple_dedup"),
    FILE("dedup");

    private final String table;

    JdbcDedup(String table) {
        this.table = table;
    }

    UUID existing(Connection connection, Message message) throws SQLException {
        if (message.businessKey() == null) {
            return null;
        }
        // MySQL already holds the topic lock. SQLite uses BEGIN IMMEDIATE.
        if (this == POSTGRES) {
            try (PreparedStatement lock = connection.prepareStatement(
                    "SELECT pg_advisory_xact_lock(hashtextextended(?, 0))")) {
                lock.setString(1, message.topic() + ":" + message.businessKey());
                lock.execute();
            }
        }
        String query = "SELECT id FROM " + table + " WHERE topic=? AND scope_key='P' AND dedup_key=?";
        if (this != FILE) {
            query += " FOR UPDATE";
        }
        try (PreparedStatement statement = connection.prepareStatement(query)) {
            statement.setString(1, message.topic());
            statement.setString(2, message.businessKey());
            try (ResultSet rows = statement.executeQuery()) {
                return rows.next() ? UUID.fromString(rows.getString(1)) : null;
            }
        }
    }

    void remember(Connection connection, Message message, UUID id) throws SQLException {
        if (message.businessKey() != null) {
            insert(connection, message.topic(), "P", message.businessKey(), id, false);
        }
    }

    boolean consume(JdbcScope scope, DataSource source, StorageEngine.Delivery delivery, String key) {
        if (key == null || RippleStrings.isBlank(key) || key.length() > 255) {
            throw new RippleArgumentException(RippleFailure.Code.INVALID_ARGUMENT, "Invalid consumer key");
        }
        try (Connection connection = source.getConnection()) {
            if (!scope.managed(source, connection)) {
                throw new RippleException(RippleFailure.Code.TRANSACTION_REQUIRED, "Consumer deduplication requires a transaction");
            }
            return insert(connection, delivery.message().topic(), "C" + delivery.group(),
                    key, delivery.id(), true);
        } catch (SQLException e) {
            throw new RippleException(RippleFailure.Code.STORAGE, "Consumer deduplication failed", e);
        }
    }

    private boolean insert(Connection connection, String topic, String scope, String key,
                           UUID id, boolean consumer) throws SQLException {
        String sql = consumer
                ? "INSERT INTO " + table.replace("dedup", "consumer_dedup")
                        + "(topic,scope_key,dedup_key,id,recorded_at) VALUES(?,?,?,?,?)"
                : "INSERT INTO " + table + "(topic,scope_key,dedup_key,id) VALUES(?,?,?,?)";
        if (consumer && this == POSTGRES) {
            sql += " ON CONFLICT DO NOTHING";
        }
        try (PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setString(1, topic);
            statement.setString(2, scope);
            statement.setString(3, key);
            statement.setObject(4, this == POSTGRES ? id : id.toString());
            if (consumer) {
                statement.setLong(5, System.currentTimeMillis());
            }
            return statement.executeUpdate() == 1;
        } catch (SQLException e) {
            if (consumer && this == MYSQL && e.getErrorCode() == 1062) {
                return false;
            }
            throw e;
        }
    }
}
