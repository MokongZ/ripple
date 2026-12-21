package com.ripple;

import java.sql.Connection;
import java.sql.SQLException;
import javax.sql.DataSource;

/** Service provider for externally owned JDBC transactions. */
public interface JdbcTransactionContext {
    default boolean active(DataSource source) {
        return false;
    }

    boolean bound(DataSource source, Connection connection) throws SQLException;
}
