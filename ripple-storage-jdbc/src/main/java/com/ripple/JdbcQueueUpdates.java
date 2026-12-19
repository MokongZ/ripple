package com.ripple;

import com.ripple.StorageEngine.Delivery;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.time.Duration;

/** MySQL and SQLite store lease timestamps in epoch milliseconds and tokens as text. */
enum JdbcQueueUpdates {
    MYSQL("ripple_queue"),
    FILE("queue");

    private static final String ACTIVE = " WHERE id=? AND grp=? AND lease=? AND available>?";
    private final String ack;
    private final String change;
    private final String fail;

    JdbcQueueUpdates(String table) {
        ack = "DELETE FROM " + table + ACTIVE;
        change = "UPDATE " + table + " SET available=?,lease=?,dead=?" + ACTIVE;
        fail = "UPDATE " + table + " SET dead=1,skipped=?,failure_type=?,lease=NULL" + ACTIVE;
    }

    static int update(Connection c, String sql, Object... args) throws SQLException {
        try (PreparedStatement statement = c.prepareStatement(sql)) {
            for (int i = 0; i < args.length; i++) {
                statement.setObject(i + 1, args[i]);
            }
            return statement.executeUpdate();
        }
    }

    boolean ack(Connection c, Delivery d) throws SQLException {
        return update(c, ack, d.id().toString(), d.group(), d.lease().toString(),
                System.currentTimeMillis()) == 1;
    }

    boolean change(Connection c, Delivery d, Duration delay, boolean renew, boolean dead)
            throws SQLException {
        long now = System.currentTimeMillis();
        return update(c, change, Math.addExact(now, delay.toMillis()),
                renew ? d.lease().toString() : null, dead ? 1 : 0,
                d.id().toString(), d.group(), d.lease().toString(), now) == 1;
    }

    boolean fail(Connection c, Delivery d, boolean skip, String reason) throws SQLException {
        return update(c, fail, skip ? 1 : 0, reason, d.id().toString(), d.group(),
                d.lease().toString(), System.currentTimeMillis()) == 1;
    }
}
