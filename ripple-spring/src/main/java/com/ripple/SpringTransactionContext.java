package com.ripple;

import org.springframework.jdbc.datasource.DataSourceUtils;
import org.springframework.jdbc.datasource.TransactionAwareDataSourceProxy;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import java.sql.Connection;
import javax.sql.DataSource;

public final class SpringTransactionContext implements JdbcTransactionContext {
    @Override
    public boolean active(DataSource source) {
        return TransactionSynchronizationManager.isActualTransactionActive();
    }

    @Override
    public boolean bound(DataSource source, Connection connection) {
        DataSource target = source instanceof TransactionAwareDataSourceProxy
                ? ((TransactionAwareDataSourceProxy) source).getTargetDataSource()
                : source;
        return TransactionSynchronizationManager.isActualTransactionActive()
                && DataSourceUtils.isConnectionTransactional(
                        DataSourceUtils.getTargetConnection(connection), target);
    }
}
