package com.ripple;

import java.util.Map;
import java.util.ServiceConfigurationError;
import java.util.ServiceLoader;
import java.util.TreeMap;
import java.util.function.Supplier;

final class StorageDiscovery {
    private StorageDiscovery() {
    }

    static StorageProvider select(String type, ClassLoader loader) {
        if (type == null) {
            throw new RippleArgumentException(RippleFailure.Code.CONFIGURATION, "Missing storage type");
        }
        Map<String, Supplier<StorageProvider>> options = new TreeMap<>();
        try {
            ServiceLoader.load(StorageProvider.class, loader).stream().forEach(candidate -> {
                StorageName marker = candidate.type().getAnnotation(StorageName.class);
                // Legacy providers expose their name only through an instance.
                StorageProvider legacy = marker == null ? candidate.get() : null;
                String name = marker == null ? legacy.name() : marker.value();
                if (name == null || name.isBlank() || !name.equals(name.trim())) {
                    throw new RippleException(RippleFailure.Code.PLUGIN, "Invalid provider name");
                }
                Supplier<StorageProvider> factory = marker == null ? () -> legacy : candidate::get;
                if (options.putIfAbsent(name, factory) != null) {
                    throw new RippleException(RippleFailure.Code.PLUGIN, "Duplicate RippleMQ provider " + name);
                }
            });
            String selected = type.isBlank() && options.size() == 1
                    ? options.keySet().iterator().next() : type;
            Supplier<StorageProvider> factory = options.get(selected);
            if (factory == null) {
                throw new RippleException(RippleFailure.Code.PLUGIN,
                        "Set ripple.storage.type to one of " + options.keySet());
            }
            StorageProvider provider = factory.get();
            if (!selected.equals(provider.name())) {
                throw new RippleException(RippleFailure.Code.PLUGIN, "Provider name mismatch: " + selected);
            }
            return provider;
        } catch (RippleException failure) {
            throw failure;
        } catch (ServiceConfigurationError | LinkageError | RuntimeException failure) {
            throw new RippleException(RippleFailure.Code.PLUGIN, "Storage discovery failed", failure);
        }
    }
}
