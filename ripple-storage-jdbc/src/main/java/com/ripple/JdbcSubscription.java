package com.ripple;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;

enum JdbcSubscription {
    POSTGRES("ripple.subscription", " ON CONFLICT DO NOTHING"),
    MYSQL("ripple_sub", " ON DUPLICATE KEY UPDATE grp=grp"),
    FILE("sub", " ON CONFLICT DO NOTHING");

    private final String table;
    private final String insert;

    JdbcSubscription(String table, String conflict) {
        this.table = table;
        insert = "INSERT INTO " + table + "(topic,grp) VALUES(?,?)" + conflict;
    }

    void register(Connection c, String topic, String group, String contract) throws SQLException {
        JdbcQueueUpdates.update(c, insert, topic, group);
        if (contract == null) {
            return;
        }
        JdbcQueueUpdates.update(c, "UPDATE " + table
                + " SET contract=? WHERE topic=? AND grp=? AND contract IS NULL", contract, topic, group);
        String query = "SELECT contract FROM " + table + " WHERE topic=? AND grp=?"
                + (this == FILE ? "" : " FOR UPDATE");
        try (PreparedStatement statement = c.prepareStatement(query)) {
            statement.setString(1, topic);
            statement.setString(2, group);
            try (ResultSet row = statement.executeQuery()) {
                if (!row.next() || !contract.equals(row.getString(1))) {
                    throw new RippleException(RippleFailure.Code.SUBSCRIPTION_CONFLICT,
                            "Inconsistent subscription for " + topic + " / " + group);
                }
            }
        }
    }
}
