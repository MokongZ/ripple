package com.ripple;

import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Savepoint;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.ServiceConfigurationError;
import java.util.ServiceLoader;
import javax.sql.DataSource;

/** Pool defaults describe the connection, not the owner of its transaction. */
final class JdbcScope {
    private final List<JdbcTransactionContext> contexts;

    JdbcScope() {
        try {
            List<JdbcTransactionContext> loaded = new ArrayList<>();
            for (JdbcTransactionContext context : ServiceLoader.load(JdbcTransactionContext.class)) {
                loaded.add(context);
            }
            contexts = Collections.unmodifiableList(loaded);
        } catch (ServiceConfigurationError | LinkageError failure) {
            throw new RippleException(RippleFailure.Code.PLUGIN,
                    "Transaction context discovery failed", failure);
        }
    }

    boolean active(DataSource source) {
        return contexts.stream().anyMatch(context -> context.active(source));
    }

    boolean managed(DataSource source, Connection connection) throws SQLException {
        if (!connection.getAutoCommit()) {
            for (JdbcTransactionContext context : contexts) {
                if (context.bound(source, connection)) {
                    return true;
                }
            }
        }
        return false;
    }

    interface Work<T> {
        T run(Connection connection) throws SQLException;
    }

    <T> T run(DataSource source, boolean readCommitted, Work<T> work) {
        try (Connection c = source.getConnection()) {
            boolean external = managed(source, c);
            if (!external) {
                if (readCommitted) {
                    c.setTransactionIsolation(Connection.TRANSACTION_READ_COMMITTED);
                }
                if (c.getAutoCommit()) {
                    c.setAutoCommit(false);
                }
            }
            Savepoint point = external ? c.setSavepoint() : null;
            try {
                T result = work.run(c);
                if (external) {
                    c.releaseSavepoint(point);
                } else {
                    c.commit();
                }
                return result;
            } catch (SQLException | RuntimeException | Error failure) {
                try {
                    if (external) {
                        c.rollback(point);
                        c.releaseSavepoint(point);
                    } else {
                        c.rollback();
                    }
                } catch (SQLException rollback) {
                    failure.addSuppressed(rollback);
                }
                throw failure;
            }
        } catch (SQLException failure) {
            throw new RippleException(RippleFailure.Code.STORAGE, "RippleMQ JDBC transaction failed", failure);
        }
    }
}
