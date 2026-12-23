package com.ripple;

import java.util.Objects;
import java.util.function.Function;

/** Configuration and lazy resource lookup for the selected provider only. */
public final class StorageContext {
    private final Function<String, String> settings;
    private final Function<Class<?>, Object> resources;

    public StorageContext(Function<String, String> settings, Function<Class<?>, Object> resources) {
        this.settings = settings;
        this.resources = resources;
    }

    public Function<String, String> settings() {
        return settings;
    }

    public Function<Class<?>, Object> resources() {
        return resources;
    }

    public String option(String key, String fallback) {
        String value = settings.apply(key);
        return value != null ? value : fallback;
    }

    public <T> T require(Class<T> type) {
        Object resource = resources.apply(type);
        if (resource == null) {
            throw new RippleException(
                    RippleFailure.Code.CONFIGURATION, "Missing storage resource: " + type.getName());
        }
        return type.cast(resource);
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof StorageContext)) {
            return false;
        }
        StorageContext that = (StorageContext) o;
        return Objects.equals(settings, that.settings) && Objects.equals(resources, that.resources);
    }

    @Override
    public int hashCode() {
        return Objects.hash(settings, resources);
    }

    @Override
    public String toString() {
        return "StorageContext[settings=" + settings + ", resources=" + resources + "]";
    }
}
