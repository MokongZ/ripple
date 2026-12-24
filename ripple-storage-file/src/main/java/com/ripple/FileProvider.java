package com.ripple;

import com.ripple.api.util.StringPool;

import java.nio.file.Path;

@StorageName(StringPool.STORAGE_FILE)
public final class FileProvider implements StorageProvider {
    @Override
    public String name() {
        return StringPool.STORAGE_FILE;
    }

    @Override
    public StorageEngine open(StorageContext context) {
        return new FileStorage(Path.of(context.option("path", "ripple.db")), true, JdbcPayload.threshold(context));
    }
}
