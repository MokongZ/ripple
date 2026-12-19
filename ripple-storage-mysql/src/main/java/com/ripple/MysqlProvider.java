package com.ripple;

import javax.sql.DataSource;

@StorageName("mysql")
public final class MysqlProvider implements StorageProvider {
    public String name() {
        return "mysql";
    }

    public StorageEngine open(StorageContext context) {
        DataSource source = context.require(DataSource.class);
        return context.option("redis-url", "").isBlank()
                ? new MysqlStorage(source)
                : new MysqlStorage(source, context.require(MysqlCoordination.class));
    }
}
