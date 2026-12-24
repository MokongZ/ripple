package com.ripple;

import java.sql.*;
import java.util.UUID;

abstract class PostgresAdmin extends JdbcAdmin {
    PostgresAdmin() {
        super("ripple.", "ripple.subscription");
    }

    @Override
    protected Object idParameter(UUID id) {
        return id;
    }

    @Override
    protected void lock(Connection c) throws SQLException {
        update(
                c,
                "LOCK TABLE ripple.subscription,ripple.message,ripple.delivery IN SHARE ROW EXCLUSIVE MODE");
    }

    @Override
    protected int resetLocked(Connection c, String topic, String group, long from)
            throws SQLException {
        String target =
                "ripple.delivery WHERE grp=? AND id IN (SELECT id FROM ripple.message WHERE topic=?)";
        try (PreparedStatement s =
                     c.prepareStatement(
                             "SELECT 1 FROM "
                             + target
                             + " AND lease IS NOT NULL AND available>clock_timestamp()")) {
            s.setString(1, group);
            s.setString(2, topic);
            try (ResultSet r = s.executeQuery()) {
                if (r.next()) {
                    throw new RippleException(RippleFailure.Code.DELIVERY, "Active deliveries");
                }
            }
        }
        update(c, "DELETE FROM " + target, group, topic);
        return update(
                c,
                "INSERT INTO ripple.delivery(id,grp,available) SELECT id,?,coalesce(deliver_at,now()) FROM ripple.message WHERE topic=? AND seq>=?",
                group,
                topic,
                from);
    }
}
