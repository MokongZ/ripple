package com.ripple;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import javax.sql.DataSource;

/** Validates required tables, columns, views, and indexes on startup. */
final class JdbcSchemaCheck {
    private JdbcSchemaCheck() {
    }

    static void verify(
            DataSource source,
            String engine,
            String hint,
            String columnsSql,
            String indexesSql,
            Map<String, List<String>> requiredTables,
            List<String> requiredViews,
            List<String> requiredIndexes,
            List<String> extraMissing) {
        List<String> missing = new ArrayList<>();
        try (Connection connection = source.getConnection()) {
            Map<String, Set<String>> columns = loadColumns(connection, columnsSql);
            for (Map.Entry<String, List<String>> entry : requiredTables.entrySet()) {
                String table = entry.getKey();
                Set<String> present = columns.get(table.toLowerCase(Locale.ROOT));
                if (present == null) {
                    missing.add("table " + table);
                    continue;
                }
                for (String column : entry.getValue()) {
                    if (!present.contains(column.toLowerCase(Locale.ROOT))) {
                        missing.add("column " + table + "." + column);
                    }
                }
            }
            for (String view : requiredViews) {
                if (!columns.containsKey(view.toLowerCase(Locale.ROOT))) {
                    missing.add("view " + view);
                }
            }
            Set<String> indexes = loadSet(connection, indexesSql);
            for (String index : requiredIndexes) {
                if (!indexes.contains(index.toLowerCase(Locale.ROOT))) {
                    missing.add("index " + index);
                }
            }
            missing.addAll(extraMissing);
        } catch (SQLException failure) {
            throw new RippleException(
                    RippleFailure.Code.STORAGE,
                    "Failed to inspect RippleMQ " + engine + " schema. " + hint,
                    failure);
        }
        if (!missing.isEmpty()) {
            Collections.sort(missing);
            throw new RippleException(
                    RippleFailure.Code.STORAGE,
                    "RippleMQ " + engine + " schema is incomplete; missing: "
                            + String.join(", ", missing) + ". " + hint);
        }
    }

    private static Map<String, Set<String>> loadColumns(Connection connection, String sql)
            throws SQLException {
        Map<String, Set<String>> columns = new HashMap<>();
        try (PreparedStatement statement = connection.prepareStatement(sql);
             ResultSet rows = statement.executeQuery()) {
            while (rows.next()) {
                String table = rows.getString(1).toLowerCase(Locale.ROOT);
                String column = rows.getString(2).toLowerCase(Locale.ROOT);
                columns.computeIfAbsent(table, ignored -> new HashSet<>()).add(column);
            }
        }
        return columns;
    }

    static Set<String> loadSet(Connection connection, String sql) throws SQLException {
        Set<String> values = new HashSet<>();
        try (PreparedStatement statement = connection.prepareStatement(sql);
             ResultSet rows = statement.executeQuery()) {
            while (rows.next()) {
                values.add(rows.getString(1).toLowerCase(Locale.ROOT));
            }
        }
        return values;
    }
}
