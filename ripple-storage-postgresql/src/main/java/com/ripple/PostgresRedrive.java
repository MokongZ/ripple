package com.ripple;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.UUID;

final class PostgresRedrive {
    private PostgresRedrive() {
    }

    static boolean run(Connection c, UUID id, String group) throws SQLException {
        try (PreparedStatement guard = c.prepareStatement("SELECT 1 FROM ripple.subscription sub JOIN ripple.message m ON m.topic=sub.topic\n"
+ "WHERE m.id=? AND sub.grp=? FOR UPDATE OF sub\n")) {
            guard.setObject(1, id);
            guard.setString(2, group);
            try (ResultSet rows = guard.executeQuery()) {
                if (!rows.next()) {
                    return false;
                }
            }
        }
        try (PreparedStatement s = c.prepareStatement("UPDATE ripple.delivery AS d SET dead=false,skipped=false,failure_type=NULL,\n"
+ "    attempts=0,available=clock_timestamp()\n"
+ "WHERE d.dead AND d.id=? AND d.grp=? AND NOT EXISTS (\n"
+ "    SELECT 1 FROM ripple.message a JOIN ripple.message b\n"
+ "        ON b.topic=a.topic AND b.ordering=a.ordering\n"
+ "    JOIN ripple.delivery busy ON busy.id=b.id\n"
+ "    WHERE a.id=d.id AND busy.grp=d.grp AND busy.lease IS NOT NULL\n"
+ "        AND busy.available>clock_timestamp())\n")) {
            s.setObject(1, id);
            s.setString(2, group);
            return s.executeUpdate() == 1;
        }
    }
}
