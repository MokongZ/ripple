package com.ripple;

import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicLong;

final class JdbcReplies implements ReplyStore {
    private static final long SWEEP_INTERVAL_NANOS = 5_000_000_000L;

    private final JdbcAdmin admin;
    private final String table;
    private final AtomicLong lastSweep;

    JdbcReplies(JdbcAdmin admin, String table, AtomicLong lastSweep) {
        this.admin = admin;
        this.table = table;
        this.lastSweep = lastSweep;
    }

    public void reserve(UUID id, long expires) {
        long now = System.nanoTime();
        long previous = lastSweep.get();
        boolean sweep = (previous == Long.MIN_VALUE || now - previous >= SWEEP_INTERVAL_NANOS)
                && lastSweep.compareAndSet(previous, now);
        admin.transaction(c -> {
            if (sweep) {
                admin.update(c, "DELETE FROM " + table + " WHERE expires<=?", System.currentTimeMillis());
            }
            return admin.update(c, "INSERT INTO " + table + "(id,expires) VALUES(?,?)", id.toString(), expires);
        });
    }

    public boolean respond(UUID id, String body) {
        return admin.transaction(c -> admin.update(c,
                "UPDATE " + table + " SET body=? WHERE id=? AND body IS NULL AND expires>?",
                body, id.toString(), System.currentTimeMillis()) == 1);
    }

    public Optional<String> read(UUID id) {
        return admin.transaction(c -> {
            try (PreparedStatement query = c.prepareStatement(
                    "SELECT body FROM " + table + " WHERE id=? AND expires>?")) {
                query.setString(1, id.toString());
                query.setLong(2, System.currentTimeMillis());
                try (ResultSet rows = query.executeQuery()) {
                    return rows.next() ? Optional.ofNullable(rows.getString(1)) : Optional.empty();
                }
            }
        });
    }

    public void release(UUID id) {
        admin.transaction(c -> admin.update(c, "DELETE FROM " + table + " WHERE id=?", id.toString()));
    }
}
