package com.ripple;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import javax.sql.DataSource;

final class PostgresSchemaCheck {
    private static final String HINT =
            "Run ripple-storage-postgresql/src/main/resources/ripple.sql (idempotent) before starting, "
                    + "or set ripple.storage.verify-schema=false to skip.";
    private static final String COLUMNS_SQL =
            "SELECT table_name, column_name FROM information_schema.columns WHERE table_schema = 'ripple'";
    private static final String INDEXES_SQL =
            "SELECT indexname FROM pg_indexes WHERE schemaname = 'ripple'";
    private static final String FUNCTIONS_SQL =
            "SELECT p.proname FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace WHERE n.nspname = 'ripple'";
    private static final Map<String, List<String>> REQUIRED_TABLES = requiredTables();
    private static final List<String> REQUIRED_VIEWS = List.of("history", "outstanding");
    private static final List<String> REQUIRED_INDEXES = List.of(
            "ripple_order",
            "ripple_ready",
            "ripple_ready_live",
            "ripple_message_topic_seq",
            "ripple_message_created",
            "ripple_events_stamp",
            "ripple_dedup_id",
            "ripple_tx_due",
            "consumer_expiry",
            "ripple_reply_expiry");

    private PostgresSchemaCheck() {
    }

    static void verify(DataSource source) {
        List<String> extraMissing = Collections.emptyList();
        try (Connection connection = source.getConnection()) {
            Set<String> functions = JdbcSchemaCheck.loadSet(connection, FUNCTIONS_SQL);
            if (!functions.contains("publish")) {
                extraMissing = List.of("function ripple.publish");
            }
        } catch (SQLException failure) {
            throw new RippleException(
                    RippleFailure.Code.STORAGE,
                    "Failed to inspect RippleMQ PostgreSQL schema. " + HINT,
                    failure);
        }
        JdbcSchemaCheck.verify(
                source,
                "PostgreSQL",
                HINT,
                COLUMNS_SQL,
                INDEXES_SQL,
                REQUIRED_TABLES,
                REQUIRED_VIEWS,
                REQUIRED_INDEXES,
                extraMissing);
    }

    private static Map<String, List<String>> requiredTables() {
        Map<String, List<String>> tables = new LinkedHashMap<>();
        tables.put("subscription", List.of("topic", "grp", "contract"));
        tables.put("message", List.of("id", "seq", "topic", "body", "ordering", "deliver_at",
                "created_at", "sender", "headers"));
        tables.put("delivery", List.of("id", "grp", "available", "lease", "attempts",
                "dead", "skipped", "failure_type"));
        tables.put("catalog", List.of("topic", "policy"));
        tables.put("clients", List.of("topic", "grp", "instance", "stamp"));
        tables.put("events", List.of("seq", "id", "grp", "action", "worker", "stamp"));
        tables.put("sequence_cursor", List.of("topic", "grp", "stream_key", "applied"));
        tables.put("dedup", List.of("topic", "scope_key", "dedup_key", "id"));
        tables.put("consumer_dedup", List.of("topic", "scope_key", "dedup_key", "id", "recorded_at"));
        tables.put("message_tx", List.of("tx_id", "topic", "body", "order_key", "due", "headers",
                "next_check", "tx_state", "checks", "prepared_at", "check_base", "published_id"));
        tables.put("replies", List.of("id", "expires", "body"));
        return tables;
    }
}
