package com.ripple;

import com.ripple.StorageEngine.Delivery;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.UUID;

/** Caller holds the selected rows for the duration of the transaction. */
enum JdbcClaims {
    MYSQL("ripple_queue"),
    FILE("queue");

    private final String update;

    JdbcClaims(String table) {
        update = "UPDATE " + table + " SET available=?,attempts=attempts+1,lease=";
    }

    List<Delivery> lease(Connection connection, ResultSet rows, String topic,
                         String group, Duration lease) throws SQLException {
        List<Delivery> deliveries = new ArrayList<>();
        List<Long> sequences = new ArrayList<>();
        while (rows.next()) {
            Message message = JdbcPayload.decode(topic, rows.getString("body"), rows.getString("ordering"),
                    rows.getObject("due") == null ? null : Instant.ofEpochMilli(rows.getLong("due")),
                    rows.getString("headers"));
            deliveries.add(new Delivery(UUID.fromString(rows.getString("id")), group,
                    UUID.randomUUID(), message, rows.getInt("attempts") + 1, rows.getLong("original_seq")));
            sequences.add(rows.getLong("seq"));
        }
        int size = deliveries.size();
        if (size == 0) {
            return Collections.emptyList();
        }
        // One round trip, independent tokens. The bounded batch uses at most 769 parameters.
        String sql = size == 1 ? update + "? WHERE seq=?"
                : update + "CASE seq" + repeat(" WHEN ? THEN ?", size)
                + " END WHERE seq IN (?" + repeat(",?", size - 1) + ")";
        try (PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setLong(1, Math.addExact(System.currentTimeMillis(), lease.toMillis()));
            int index = 2;
            for (int i = 0; i < size; i++) {
                if (size > 1) {
                    statement.setLong(index++, sequences.get(i));
                }
                statement.setString(index++, deliveries.get(i).lease().toString());
            }
            for (long sequence : sequences) {
                statement.setLong(index++, sequence);
            }
            if (statement.executeUpdate() != size) {
                throw new SQLException("Failed to lease all selected deliveries");
            }
        }
        return Collections.unmodifiableList(deliveries);
    }

    private static String repeat(String value, int count) {
        StringBuilder builder = new StringBuilder(value.length() * count);
        for (int i = 0; i < count; i++) {
            builder.append(value);
        }
        return builder.toString();
    }
}
