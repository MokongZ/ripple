package com.ripple;

import java.nio.file.Path;

@StorageName("file")
public final class FileProvider implements StorageProvider {
    public String name() {
        return "file";
    }

    public StorageEngine open(StorageContext context) {
        return new FileStorage(Path.of(context.option("path", "ripple.db")), true, JdbcPayload.threshold(context));
    }
}
