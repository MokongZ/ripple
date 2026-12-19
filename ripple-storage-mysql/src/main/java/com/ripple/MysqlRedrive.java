package com.ripple;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.UUID;

final class MysqlRedrive {
    private MysqlRedrive() {
    }

    static boolean run(Connection c, UUID id, String group) throws SQLException {
        String topic;
        try (PreparedStatement s = c.prepareStatement(
                "SELECT topic FROM ripple_queue WHERE id=? AND grp=? AND dead=1")) {
            s.setString(1, id.toString());
            s.setString(2, group);
            try (ResultSet rows = s.executeQuery()) {
                if (!rows.next()) {
                    return false;
                }
                topic = rows.getString(1);
            }
        }
        MysqlStorage.lockTopic(c, topic);
        try (PreparedStatement s = c.prepareStatement("""
                SELECT 1 FROM ripple_queue a JOIN ripple_queue busy
                    ON busy.topic=a.topic AND busy.grp=a.grp AND busy.ordering=a.ordering
                WHERE a.id=? AND a.grp=? AND busy.lease IS NOT NULL AND busy.available>?
                LIMIT 1 FOR UPDATE
                """)) {
            s.setString(1, id.toString());
            s.setString(2, group);
            s.setLong(3, System.currentTimeMillis());
            try (ResultSet rows = s.executeQuery()) {
                if (rows.next()) {
                    return false;
                }
            }
        }
        return JdbcQueueUpdates.update(c, "UPDATE ripple_queue SET dead=0,skipped=0,failure_type=NULL,"
                + "attempts=0,available=0 WHERE id=? AND grp=? AND dead=1",
                id.toString(), group) == 1;
    }
}
