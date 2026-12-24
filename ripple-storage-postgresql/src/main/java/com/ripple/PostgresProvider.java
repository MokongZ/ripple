package com.ripple;

import com.ripple.api.util.StringPool;

import javax.sql.DataSource;

@StorageName(StringPool.STORAGE_POSTGRESQL)
public final class PostgresProvider implements StorageProvider {
    @Override
    public String name() {
        return StringPool.STORAGE_POSTGRESQL;
    }

    @Override
    public StorageEngine open(StorageContext context) {
        return new PostgresStorage(context.require(DataSource.class), JdbcPayload.threshold(context));
    }
}
