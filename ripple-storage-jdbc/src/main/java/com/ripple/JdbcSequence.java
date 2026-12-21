package com.ripple;

import com.ripple.StorageEngine.Delivery;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import javax.sql.DataSource;

enum JdbcSequence {
    POSTGRES("ripple.sequence_cursor", " ON CONFLICT DO NOTHING"),
    MYSQL("ripple_sequence_cursor", " ON DUPLICATE KEY UPDATE applied=applied");

    private final String insert;
    private final String lock;
    private final String update;

    JdbcSequence(String table, String conflict) {
        String key = " WHERE topic=? AND grp=? AND stream_key=?";
        insert = "INSERT INTO " + table + "(topic,grp,stream_key) VALUES(?,?,?)" + conflict;
        lock = "SELECT applied FROM " + table + key + " FOR UPDATE";
        update = "UPDATE " + table + " SET applied=?" + key;
    }

    private static void bind(PreparedStatement statement, int start, Delivery delivery, String stream)
            throws SQLException {
        statement.setString(start, delivery.message().topic());
        statement.setString(start + 1, delivery.group());
        statement.setString(start + 2, stream);
    }

    boolean advance(JdbcScope scope, DataSource source, Delivery delivery, String stream, long sequence) {
        try (Connection c = source.getConnection()) {
            if (!scope.managed(source, c)) {
                throw new RippleException(RippleFailure.Code.TRANSACTION_REQUIRED, "Sequence requires a transaction");
            }
            try (PreparedStatement statement = c.prepareStatement(insert)) {
                bind(statement, 1, delivery, stream);
                statement.executeUpdate();
            }
            long current;
            try (PreparedStatement statement = c.prepareStatement(lock)) {
                bind(statement, 1, delivery, stream);
                try (ResultSet rows = statement.executeQuery()) {
                    if (!rows.next()) {
                        throw new RippleException(RippleFailure.Code.STORAGE, "Missing cursor");
                    }
                    current = rows.getLong(1);
                }
            }
            if (sequence <= current) {
                return false;
            }
            if (sequence != current + 1) {
                throw new RippleException(RippleFailure.Code.SEQUENCE_GAP, "Sequence gap, expected " + (current + 1));
            }
            try (PreparedStatement statement = c.prepareStatement(update)) {
                statement.setLong(1, sequence);
                bind(statement, 2, delivery, stream);
                if (statement.executeUpdate() != 1) {
                    throw new RippleException(RippleFailure.Code.STORAGE, "Sequence update failed");
                }
            }
            return true;
        } catch (SQLException e) {
            throw new RippleException(RippleFailure.Code.STORAGE, "Sequence advancement failed", e);
        }
    }
}
