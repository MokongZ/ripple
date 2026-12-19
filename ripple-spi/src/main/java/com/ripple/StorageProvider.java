package com.ripple;

import java.nio.file.Path;
import java.util.function.Supplier;

import javax.sql.DataSource;

public interface StorageProvider {
    static StorageProvider select(String type) {
        return select(type, Thread.currentThread().getContextClassLoader());
    }

    static StorageProvider select(String type, ClassLoader loader) {
        return StorageDiscovery.select(type, loader == null ? StorageProvider.class.getClassLoader() : loader);
    }

    String name();

    StorageEngine open(StorageContext context);

    /** Compatibility for existing Java callers. */
    default StorageEngine open(Supplier<DataSource> jdbc, Path path) {
        return open(
                new StorageContext(
                        k -> "path".equals(k) && path != null ? path.toString() : null,
                        type -> type == DataSource.class ? jdbc.get() : null));
    }
}
