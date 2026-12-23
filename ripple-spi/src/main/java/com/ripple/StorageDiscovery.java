package com.ripple;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.util.Enumeration;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.ServiceConfigurationError;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;

final class StorageDiscovery {
    private static final String SERVICE = "META-INF/services/" + StorageProvider.class.getName();

    private StorageDiscovery() {
    }

    static StorageProvider select(String type, ClassLoader loader) {
        if (type == null) {
            throw new RippleArgumentException(RippleFailure.Code.CONFIGURATION, "Missing storage type");
        }
        Map<String, Class<? extends StorageProvider>> annotated = new TreeMap<>();
        Map<String, StorageProvider> instantiated = new TreeMap<>();
        try {
            ClassLoader target = loader == null ? Thread.currentThread().getContextClassLoader() : loader;
            if (target == null) {
                target = StorageDiscovery.class.getClassLoader();
            }
            for (String className : readServiceNames(target)) {
                Class<?> raw = Class.forName(className, false, target);
                if (!StorageProvider.class.isAssignableFrom(raw)) {
                    throw new RippleException(
                            RippleFailure.Code.PLUGIN, "Invalid provider class " + className);
                }
                Class<? extends StorageProvider> candidate = raw.asSubclass(StorageProvider.class);
                StorageName marker = candidate.getAnnotation(StorageName.class);
                if (marker != null) {
                    String name = validateName(marker.value());
                    if (annotated.putIfAbsent(name, candidate) != null || instantiated.containsKey(name)) {
                        throw new RippleException(
                                RippleFailure.Code.PLUGIN, "Duplicate RippleMQ provider " + name);
                    }
                } else {
                    StorageProvider legacy = candidate.getDeclaredConstructor().newInstance();
                    String name = validateName(legacy.name());
                    if (annotated.containsKey(name) || instantiated.putIfAbsent(name, legacy) != null) {
                        throw new RippleException(
                                RippleFailure.Code.PLUGIN, "Duplicate RippleMQ provider " + name);
                    }
                }
            }
            Set<String> allNames = new TreeSet<>(annotated.keySet());
            allNames.addAll(instantiated.keySet());
            String selected = RippleStrings.isBlank(type) && allNames.size() == 1
                    ? allNames.iterator().next()
                    : type;
            StorageProvider provider = instantiated.get(selected);
            if (provider == null) {
                Class<? extends StorageProvider> clazz = annotated.get(selected);
                if (clazz == null) {
                    throw new RippleException(
                            RippleFailure.Code.PLUGIN,
                            "Set ripple.storage.type to one of " + allNames);
                }
                provider = clazz.getDeclaredConstructor().newInstance();
            }
            if (!selected.equals(provider.name())) {
                throw new RippleException(
                        RippleFailure.Code.PLUGIN, "Provider name mismatch: " + selected);
            }
            return provider;
        } catch (RippleException failure) {
            throw failure;
        } catch (ReflectiveOperationException | IOException
                 | ServiceConfigurationError | LinkageError | RuntimeException failure) {
            throw new RippleException(RippleFailure.Code.PLUGIN, "Storage discovery failed", failure);
        }
    }

    private static String validateName(String name) {
        if (name == null || RippleStrings.isBlank(name) || !name.equals(name.trim())) {
            throw new RippleException(RippleFailure.Code.PLUGIN, "Invalid provider name");
        }
        return name;
    }

    private static Set<String> readServiceNames(ClassLoader loader) throws IOException {
        Set<String> names = new LinkedHashSet<>();
        Enumeration<URL> resources = loader.getResources(SERVICE);
        while (resources.hasMoreElements()) {
            URL url = resources.nextElement();
            try (InputStream input = url.openStream();
                 BufferedReader reader = new BufferedReader(
                         new InputStreamReader(input, StandardCharsets.UTF_8))) {
                String line;
                while ((line = reader.readLine()) != null) {
                    int comment = line.indexOf('#');
                    if (comment >= 0) {
                        line = line.substring(0, comment);
                    }
                    String trimmed = line.trim();
                    if (!trimmed.isEmpty()) {
                        names.add(trimmed);
                    }
                }
            }
        }
        return names;
    }
}
