package com.ripple;

import java.util.Objects;
import java.util.function.Function;

/** Configuration and lazy resource lookup for the selected provider only. */
public record StorageContext(
        Function<String, String> settings, Function<Class<?>, Object> resources) {
    public String option(String key, String fallback) {
        return Objects.requireNonNullElse(settings.apply(key), fallback);
    }

    public <T> T require(Class<T> type) {
        Object resource = resources.apply(type);
        if (resource == null) {
            throw new RippleException(RippleFailure.Code.CONFIGURATION, "Missing storage resource: " + type.getName());
        }
        return type.cast(resource);
    }
}
