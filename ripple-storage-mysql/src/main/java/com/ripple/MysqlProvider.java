package com.ripple;

import com.ripple.api.util.StringPool;

import javax.sql.DataSource;

@StorageName(StringPool.STORAGE_MYSQL)
public final class MysqlProvider implements StorageProvider {
    @Override
    public String name() {
        return StringPool.STORAGE_MYSQL;
    }

    @Override
    public StorageEngine open(StorageContext context) {
        DataSource source = context.require(DataSource.class);
        MysqlCoordination coordination = context.option("redis-url", "").isBlank()
                ? null : context.require(MysqlCoordination.class);
        return new MysqlStorage(source, coordination, JdbcPayload.threshold(context));
    }
}
