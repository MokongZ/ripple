package com.ripple;

import java.sql.*;
import java.util.UUID;

abstract class FileAdmin extends JdbcAdmin {
    FileAdmin() {
        super("", "sub");
    }

    @Override
    protected Object idParameter(UUID id) {
        return id.toString();
    }

    @Override
    protected void lock(Connection c) throws SQLException {
        // FileStorage already holds BEGIN IMMEDIATE.
    }

    @Override
    protected int resetLocked(Connection c, String topic, String group, long from)
            throws SQLException {
        String target = "queue WHERE grp=? AND topic=?";
        try (PreparedStatement s =
                     c.prepareStatement(
                             "SELECT 1 FROM " + target + " AND lease IS NOT NULL AND available>?")) {
            s.setString(1, group);
            s.setString(2, topic);
            s.setLong(3, System.currentTimeMillis());
            try (ResultSet r = s.executeQuery()) {
                if (r.next()) {
                    throw new RippleException(RippleFailure.Code.DELIVERY, "Active deliveries");
                }
            }
        }
        update(c, "DELETE FROM " + target, group, topic);
        return update(
                c,
                "INSERT INTO queue(id,grp,topic,body,ordering,due,available) SELECT id,?,topic,body,ordering,due,coalesce(due,0) FROM history WHERE topic=? AND seq>=? ORDER BY seq",
                group,
                topic,
                from);
    }
}
