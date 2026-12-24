package com.ripple;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import javax.sql.DataSource;

final class MysqlSchemaCheck {
    private static final String HINT =
            "Run ripple-storage-mysql/src/main/resources/ripple-mysql.sql (or upgrade-transaction-checks.sql, "
                    + "upgrade-phase13.sql, upgrade-phase15.sql on existing databases) before starting, "
                    + "or set ripple.storage.verify-schema=false to skip.";
    private static final String COLUMNS_SQL =
            "SELECT table_name, column_name FROM information_schema.columns WHERE table_schema = DATABASE()";
    private static final String VIEWS_SQL =
            "SELECT table_name FROM information_schema.views WHERE table_schema = DATABASE()";
    private static final String INDEXES_SQL =
            "SELECT DISTINCT index_name FROM information_schema.statistics WHERE table_schema = DATABASE()";
    private static final Map<String, List<String>> REQUIRED_TABLES = requiredTables();
    private static final List<String> REQUIRED_VIEWS = List.of("ripple_outstanding");
    private static final List<String> REQUIRED_INDEXES = List.of(
            "history_created",
            "events_stamp",
            "tx_due",
            "consumer_expiry",
            "reply_expiry");

    private MysqlSchemaCheck() {
    }

    static void verify(DataSource source) {
        JdbcSchemaCheck.verify(
                source,
                "MySQL",
                HINT,
                COLUMNS_SQL,
                VIEWS_SQL,
                INDEXES_SQL,
                REQUIRED_TABLES,
                REQUIRED_VIEWS,
                REQUIRED_INDEXES,
                null);
    }

    private static Map<String, List<String>> requiredTables() {
        Map<String, List<String>> tables = new LinkedHashMap<>();
        tables.put("ripple_catalog", List.of("topic", "policy"));
        tables.put("ripple_sub", List.of("topic", "grp", "contract"));
        tables.put("ripple_history", List.of("seq", "id", "topic", "body", "ordering",
                "due", "sender", "created", "headers"));
        tables.put("ripple_queue", List.of("seq", "id", "topic", "grp", "body", "ordering",
                "due", "available", "lease", "attempts", "dead", "skipped", "failure_type"));
        tables.put("ripple_clients", List.of("topic", "grp", "instance", "stamp"));
        tables.put("ripple_events", List.of("seq", "id", "grp", "action", "worker", "stamp"));
        tables.put("ripple_sequence_cursor", List.of("topic", "grp", "stream_key", "applied"));
        tables.put("ripple_dedup", List.of("topic", "scope_key", "dedup_key", "id"));
        tables.put("ripple_consumer_dedup", List.of("topic", "scope_key", "dedup_key", "id", "recorded_at"));
        tables.put("ripple_message_tx", List.of("tx_id", "topic", "body", "order_key", "due", "headers",
                "next_check", "tx_state", "checks", "prepared_at", "check_base", "published_id"));
        tables.put("ripple_replies", List.of("id", "expires", "body"));
        return tables;
    }
}
