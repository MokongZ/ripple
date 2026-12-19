package com.ripple;

import java.sql.Connection;
import java.sql.SQLException;
import javax.sql.DataSource;

/** Service provider for externally owned JDBC transactions. */
public interface JdbcTransactionContext {
    boolean bound(DataSource source, Connection connection) throws SQLException;
}
