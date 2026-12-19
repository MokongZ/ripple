package com.ripple;

import javax.sql.DataSource;

@StorageName("postgresql")
public final class PostgresProvider implements StorageProvider {
    public String name() {
        return "postgresql";
    }

    public StorageEngine open(StorageContext context) {
        return new PostgresStorage(context.require(DataSource.class), JdbcPayload.threshold(context));
    }
}
