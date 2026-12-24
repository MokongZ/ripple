package com.ripple;

import java.sql.*;
import java.util.UUID;

abstract class MysqlAdmin extends JdbcAdmin {
    MysqlAdmin() {
        super("ripple_", "ripple_sub");
    }

    @Override
    protected Object idParameter(UUID id) {
        return id.toString();
    }

    @Override
    protected void lock(Connection c) throws SQLException {
        try (Statement s = c.createStatement();
             ResultSet rows =
                     s.executeQuery(
                             "SELECT topic FROM ripple_catalog ORDER BY topic FOR UPDATE")) {
            while (rows.next()) {
                /* lock until commit */
            }
        }
    }

    @Override
    protected String createTopicSql() {
        return "INSERT INTO #catalog(topic) VALUES (?) ON DUPLICATE KEY UPDATE topic=topic";
    }

    @Override
    protected String heartbeatSql() {
        return "INSERT INTO #clients VALUES(?,?,?,?) AS incoming ON DUPLICATE KEY UPDATE stamp=incoming.stamp";
    }

    @Override
    protected int resetLocked(Connection c, String topic, String group, long from)
            throws SQLException {
        String target = "ripple_queue WHERE grp=? AND topic=?";
        try (PreparedStatement s =
                     c.prepareStatement(
                             "SELECT 1 FROM "
                             + target
                             + " AND lease IS NOT NULL AND available>? FOR UPDATE")) {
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
                "INSERT INTO ripple_queue(id,grp,topic,body,ordering,due,available) SELECT id,?,topic,body,ordering,due,coalesce(due,0) FROM ripple_history WHERE topic=? AND seq>=? ORDER BY seq",
                group,
                topic,
                from);
    }
}
