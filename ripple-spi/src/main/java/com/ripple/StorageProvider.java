package com.ripple;

import java.nio.file.Path;
import java.util.*;
import java.util.function.Supplier;

import javax.sql.DataSource;

public interface StorageProvider {
    static StorageProvider select(String type) {
        Map<String, StorageProvider> options = new TreeMap<>();
        for (StorageProvider provider : ServiceLoader.load(StorageProvider.class)) {
            if (options.putIfAbsent(provider.name(), provider) != null) {
                throw new IllegalStateException("Duplicate RippleMQ provider " + provider.name());
            }
        }
        if (type.isBlank() && options.size() == 1) {
            return options.values().iterator().next();
        }
        if (!options.containsKey(type)) {
            throw new IllegalStateException(
                    "Set ripple.storage.type to one of " + options.keySet());
        }
        return options.get(type);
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
