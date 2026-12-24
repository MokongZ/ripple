package com.ripple;

import static org.junit.jupiter.api.Assertions.*;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;

import java.io.IOException;
import java.net.URL;
import java.net.URLClassLoader;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.SQLException;
import java.time.Duration;
import java.util.Enumeration;
import java.util.List;
import java.util.UUID;

public class InfrastructureTest {
    @StorageName("broken")
    public static class Broken implements StorageProvider {
        public Broken() {
            throw new IllegalStateException("Unexpected initialization");
        }

        @Override
        public String name() {
            return "broken";
        }

        @Override
        public StorageEngine open(StorageContext context) {
            throw new AssertionError();
        }
    }

    public static class Legacy implements StorageProvider {
        @Override
        public String name() {
            return "legacy";
        }

        @Override
        public StorageEngine open(StorageContext context) {
            throw new AssertionError();
        }
    }

    @StorageName("legacy")
    public static class Duplicate extends Legacy {
    }

    private URLClassLoader isolated(Path dir, Class<?>... providers) throws IOException {
        String service = "META-INF/services/" + StorageProvider.class.getName();
        Path file = dir.resolve(service);
        Files.createDirectories(file.getParent());
        Files.write(file, List.of(providers).stream().map(Class::getName).toList());
        return new URLClassLoader(new URL[]{dir.toUri().toURL()}, getClass().getClassLoader()) {
            @Override
            public Enumeration<URL> getResources(String name) throws IOException {
                return service.equals(name) ? findResources(name) : super.getResources(name);
            }
        };
    }

    @Test
    void isolateProvidersAndPreserveLegacyDiscovery(@TempDir Path dir) throws IOException {
        try (URLClassLoader one = isolated(dir.resolve("one"), Legacy.class, Broken.class);
             URLClassLoader two = isolated(dir.resolve("two"), FileProvider.class);
             URLClassLoader three = isolated(dir.resolve("three"), Legacy.class, Duplicate.class)) {
            assertInstanceOf(Legacy.class, StorageProvider.select("legacy", one));
            assertInstanceOf(FileProvider.class, StorageProvider.select("", two));
            RippleException failure = assertThrows(RippleException.class,
                    () -> StorageProvider.select("broken", one));
            assertEquals(RippleFailure.Code.PLUGIN, failure.code());
            assertNotNull(failure.getCause());
            assertThrows(RippleException.class, () -> StorageProvider.select("file", one));
            assertThrows(RippleException.class, () -> StorageProvider.select("legacy", three));
        }
    }

    @Test
    void rejectInvalidSettingsBeforeCreatingStorage(@TempDir Path dir) {
        Path file = dir.resolve("never-created.db");
        ApplicationContextRunner app = new ApplicationContextRunner()
                .withConfiguration(AutoConfigurations.of(RippleAutoConfiguration.class))
                .withPropertyValues("ripple.storage.type=file", "ripple.storage.path=" + file);
        for (String invalid : List.of("max-message-bytes=0", "max-in-flight=-1",
                "transaction.max-checks=-1", "client.max-retries=-1", "metrics.interval-millis=0",
                "shutdown-timeout-seconds=9223372036854775807", "rule=UNKNOWN")) {
            app.withPropertyValues("ripple." + invalid).run(ctx -> {
                Throwable cause = ctx.getStartupFailure();
                while (cause != null && !(cause instanceof RippleFailure)) {
                    cause = cause.getCause();
                }
                RippleArgumentException error = assertInstanceOf(RippleArgumentException.class, cause);
                assertEquals(RippleFailure.Code.CONFIGURATION, error.code());
                assertTrue(error.getMessage().contains(invalid.split("=")[0]));
                assertFalse(Files.exists(file));
            });
        }
    }

    @Test
    void preserveCausesAndLegacyCatchTypes(@TempDir Path dir) {
        IllegalStateException failure = assertThrows(IllegalStateException.class,
                () -> FileStorage.openExisting(dir.resolve("absent.db")));
        assertEquals(RippleFailure.Code.STORAGE, assertInstanceOf(RippleFailure.class, failure).code());
        assertInstanceOf(SQLException.class, failure.getCause());
        FileStorage store = new FileStorage(dir.resolve("test.db"));
        UUID id = store.transactions().prepare(new Message("orders", "value"), Duration.ofSeconds(1));
        store.transactions().resolve(id, MessageTransactions.State.ROLLED_BACK, null);
        RippleException conflict = assertThrows(RippleException.class,
                () -> store.transactions().resolve(id, MessageTransactions.State.COMMITTED, null));
        assertEquals(RippleFailure.Code.TRANSACTION_CONFLICT, conflict.code());
        DefaultBroker broker = new DefaultBroker(store);
        broker.close();
        assertEquals(RippleFailure.Code.BROKER_CLOSED, assertThrows(RippleException.class, broker::start).code());
    }
}
