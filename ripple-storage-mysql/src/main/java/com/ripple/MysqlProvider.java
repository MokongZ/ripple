package com.ripple;

import javax.sql.DataSource;

@StorageName("mysql")
public final class MysqlProvider implements StorageProvider {
    public String name() {
        return "mysql";
    }

    public StorageEngine open(StorageContext context) {
        DataSource source = context.require(DataSource.class);
        MysqlCoordination coordination = RippleStrings.isBlank(context.option("redis-url", ""))
                ? null : context.require(MysqlCoordination.class);
        return new MysqlStorage(source, coordination, JdbcPayload.threshold(context));
    }
}
