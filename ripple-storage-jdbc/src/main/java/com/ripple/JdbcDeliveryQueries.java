package com.ripple;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

enum JdbcDeliveryQueries {
    POSTGRES("ripple.delivery", " JOIN ripple.message USING(id)"),
    MYSQL("ripple_queue", ""),
    FILE("queue", "");

    private final String pending;
    private final String deadLetters;
    private final String failure;

    JdbcDeliveryQueries(String table, String join) {
        String filter = " FROM " + table + join + " WHERE topic=? AND grp=? AND dead=?";
        pending = "SELECT count(*)" + filter;
        deadLetters = "SELECT id" + filter + " ORDER BY seq LIMIT ?";
        failure = "SELECT failure_type FROM " + table + " WHERE id=? AND grp=? AND dead=?";
    }

    private void bindState(PreparedStatement query, boolean dead) throws SQLException {
        if (this == POSTGRES) {
            query.setBoolean(3, dead);
        } else {
            query.setInt(3, dead ? 1 : 0);
        }
    }

    long pending(Connection c, String topic, String group, boolean dead) throws SQLException {
        try (PreparedStatement query = c.prepareStatement(pending)) {
            query.setString(1, topic);
            query.setString(2, group);
            bindState(query, dead);
            try (ResultSet rows = query.executeQuery()) {
                rows.next();
                return rows.getLong(1);
            }
        }
    }

    Optional<String> failure(Connection c, UUID id, String group) throws SQLException {
        try (PreparedStatement query = c.prepareStatement(failure)) {
            query.setObject(1, this == POSTGRES ? id : id.toString());
            query.setString(2, group);
            bindState(query, true);
            try (ResultSet rows = query.executeQuery()) {
                return rows.next() ? Optional.ofNullable(rows.getString(1)) : Optional.empty();
            }
        }
    }

    List<UUID> deadLetters(Connection c, String topic, String group, int limit) throws SQLException {
        try (PreparedStatement query = c.prepareStatement(deadLetters)) {
            query.setString(1, topic);
            query.setString(2, group);
            bindState(query, true);
            query.setInt(4, limit);
            List<UUID> result = new ArrayList<>();
            try (ResultSet rows = query.executeQuery()) {
                while (rows.next()) {
                    result.add(UUID.fromString(rows.getString(1)));
                }
            }
            return result;
        }
    }
}
