package com.ripple;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.ripple.api.GroupType;
import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;

import org.awaitility.Awaitility;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.ServerSocket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.Statement;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;

@EnabledIfEnvironmentVariable(named = "RIPPLE_TEST_URL", matches = ".+")
class MultiProcessRecoveryTest {

    @Test
    void multiJvmOrderedCompetitionWithoutLossOrReorder() throws Exception {
        String url = System.getenv("RIPPLE_TEST_URL");
        String password = System.getenv("RIPPLE_TEST_PASS");
        String topic = "mp-ordered-" + System.nanoTime();
        String group = "mp-workers";
        int keys = 8;
        int perKey = 30;
        int total = keys * perKey;
        try (HikariDataSource ds = openPool(url, "ripple", password, 8)) {
            try (Connection c = ds.getConnection();
                 Statement s = c.createStatement()) {
                s.execute("CREATE TABLE IF NOT EXISTS mp_effect ("
                        + "topic text NOT NULL, ord_seq bigserial PRIMARY KEY, "
                        + "key_name text NOT NULL, item_seq int NOT NULL, worker text NOT NULL, "
                        + "UNIQUE(topic, key_name, item_seq))");
            }
            PostgresStorage storage = new PostgresStorage(ds);
            storage.provision(topic, group);
            List<Message> batch = new ArrayList<>(total);
            for (int seq = 1; seq <= perKey; seq++) {
                for (int k = 0; k < keys; k++) {
                    String key = "k" + k;
                    batch.add(new Message(topic, key + ":" + seq).ordered(key));
                }
            }
            storage.appendBatch(batch);

            List<Process> processes = new ArrayList<>();
            for (int w = 0; w < 3; w++) {
                processes.add(spawnWorker(url, password, topic, group, "jvm-" + w));
            }
            for (Process process : processes) {
                assertTrue(process.waitFor(60, TimeUnit.SECONDS), "Worker JVM timed out");
                String output = readAll(process.getInputStream());
                assertEquals(0, process.exitValue(), "Worker JVM failed: " + output);
            }

            assertEquals(0, storage.pending(topic, group, false));
            assertEquals(0, storage.pending(topic, group, true));

            Map<String, List<Integer>> perKeyOrder = new HashMap<>();
            Set<String> workers = new HashSet<>();
            try (Connection c = ds.getConnection();
                 PreparedStatement s = c.prepareStatement(
                         "SELECT key_name, item_seq, worker FROM mp_effect WHERE topic=? ORDER BY ord_seq")) {
                s.setString(1, topic);
                try (ResultSet rows = s.executeQuery()) {
                    while (rows.next()) {
                        String key = rows.getString(1);
                        int seq = rows.getInt(2);
                        workers.add(rows.getString(3));
                        perKeyOrder.computeIfAbsent(key, ignored -> new ArrayList<>()).add(seq);
                    }
                }
            }
            assertEquals(keys, perKeyOrder.size());
            int count = 0;
            for (List<Integer> seqs : perKeyOrder.values()) {
                assertEquals(perKey, seqs.size());
                for (int i = 0; i < seqs.size(); i++) {
                    assertEquals(i + 1, seqs.get(i));
                    count++;
                }
            }
            assertEquals(total, count);
            assertTrue(workers.size() >= 2, "Expected multiple JVM workers to participate, got " + workers);
        }
    }

    @Test
    void recoversAfterRealPostgresRestart(@TempDir Path dir) throws Exception {
        String pgBin = findPgBin();
        Assumptions.assumeTrue(pgBin != null, "PostgreSQL binaries not found");
        int port = freePort();
        Path dbDir = dir.resolve("db");
        Path logFile = dir.resolve("pg.log");
        Path passFile = dir.resolve("pass");
        String password = "restart-test-pass";
        Files.write(passFile, (password + "\n").getBytes(StandardCharsets.UTF_8));

        runCommand(pgBin + "/initdb", "-D", dbDir.toString(), "-U", "ripple",
                "--pwfile=" + passFile, "--auth-host=scram-sha-256", "--auth-local=trust");
        runCommand(pgBin + "/pg_ctl", "-D", dbDir.toString(), "-l", logFile.toString(),
                "-o", "-k " + dir + " -h 127.0.0.1 -p " + port, "-w", "start");
        try {
            Path sql = locateRippleSql();
            ProcessBuilder psql = new ProcessBuilder(
                    pgBin + "/psql", "-X", "-h", "127.0.0.1", "-p", Integer.toString(port),
                    "-U", "ripple", "-d", "postgres", "-v", "ON_ERROR_STOP=1", "-f", sql.toString());
            psql.environment().put("PGPASSWORD", password);
            psql.redirectErrorStream(true);
            Process initSchema = psql.start();
            assertTrue(initSchema.waitFor(30, TimeUnit.SECONDS));
            assertEquals(0, initSchema.exitValue(), readAll(initSchema.getInputStream()));

            String url = "jdbc:postgresql://127.0.0.1:" + port + "/postgres";
            FlowPolicy flow = new FlowPolicy(0, 0, 0, 0, 0, 2, 300,
                    Collections.emptyMap(), Collections.emptyMap(), Collections.emptyMap());
            BrokerTiming timing = new BrokerTiming(
                    Duration.ofSeconds(3), Duration.ofSeconds(10), Duration.ofSeconds(60), Duration.ofSeconds(5));
            try (HikariDataSource ds = openPool(url, "ripple", password, 6)) {
                PostgresStorage storage = new PostgresStorage(ds);
                List<String> received = new CopyOnWriteArrayList<>();
                try (DefaultBroker broker = new DefaultBroker(storage, "restart-node",
                        4 * 1024 * 1024, true, 0L, RippleAdmin.Rule.FULL, timing, 0, SendPolicy.DEFAULT, flow)) {
                    broker.start();
                    RippleTemplate template = new RippleTemplate(broker);
                    try (DefaultBroker.Subscription ignored = broker.subscribe(
                            "db-restart", "g", GroupType.CLUSTER, 2,
                            Duration.ofSeconds(5), Duration.ofMillis(100), 3,
                            delivery -> received.add(delivery.message().payload()))) {
                        for (int i = 0; i < 5; i++) {
                            template.send("db-restart", "before-" + i);
                        }
                        Awaitility.await().atMost(Duration.ofSeconds(10)).until(() -> received.size() == 5);

                        // Stop real PostgreSQL instance
                        runCommand(pgBin + "/pg_ctl", "-D", dbDir.toString(), "-m", "fast", "-w", "stop");

                        for (int i = 0; i < 3; i++) {
                            try {
                                template.send("db-restart", "during-outage-" + i);
                            } catch (RippleException expected) {
                                // Expected while DB is stopped
                            }
                        }
                        assertTrue(broker.flow().writeCircuitOpen(), "Write circuit should open during DB outage");

                        // Restart real PostgreSQL instance
                        runCommand(pgBin + "/pg_ctl", "-D", dbDir.toString(), "-l", logFile.toString(),
                                "-o", "-k " + dir + " -h 127.0.0.1 -p " + port, "-w", "start");

                        Thread.sleep(400);
                        for (int i = 0; i < 10; i++) {
                            template.send("db-restart", "after-" + i);
                        }
                        assertFalse(broker.flow().writeCircuitOpen(), "Write circuit should recover after DB restart");
                        Awaitility.await().atMost(Duration.ofSeconds(15)).until(() -> received.size() == 15);
                        // Wait for LISTEN notification thread to reconnect (5s backoff), then verify wakeup < 1s (poll is 3s)
                        Awaitility.await().atMost(Duration.ofSeconds(10)).until(() -> hasListener(ds));
                        long sentAt = System.nanoTime();
                        template.send("db-restart", "after-listen-reconnect");
                        Awaitility.await().atMost(Duration.ofSeconds(2)).until(() -> received.size() == 16);
                        long wakeupMillis = (System.nanoTime() - sentAt) / 1_000_000L;
                        assertTrue(wakeupMillis < 1500L,
                                "Expected LISTEN wakeup faster than 3s poll, took " + wakeupMillis + "ms");
                        assertEquals(0, storage.pending("db-restart", "g", false));
                    }
                }
            }
        } finally {
            try {
                runCommand(pgBin + "/pg_ctl", "-D", dbDir.toString(), "-m", "fast", "-w", "stop");
            } catch (Exception ignored) {
                // Already stopped
            }
        }
    }

    private static boolean hasListener(HikariDataSource ds) {
        try (Connection c = ds.getConnection();
             Statement s = c.createStatement();
             ResultSet r = s.executeQuery(
                     "SELECT count(*) FROM pg_stat_activity WHERE pid <> pg_backend_pid() AND query = 'LISTEN ripple_ready'")) {
            return r.next() && r.getInt(1) >= 1;
        } catch (Exception ignored) {
            return false;
        }
    }

    private static HikariDataSource openPool(String url, String user, String password, int size) {
        HikariConfig config = new HikariConfig();
        config.setJdbcUrl(url);
        config.setUsername(user);
        config.setPassword(password);
        config.setMaximumPoolSize(size);
        config.setConnectionTimeout(2000);
        return new HikariDataSource(config);
    }

    private static Process spawnWorker(String url, String password, String topic, String group, String workerId)
            throws IOException {
        String javaBin = Paths.get(System.getProperty("java.home"), "bin", "java").toString();
        String classpath = System.getProperty("java.class.path");
        ProcessBuilder pb = new ProcessBuilder(
                javaBin, "-cp", classpath, WorkerMain.class.getName(),
                url, password, topic, group, workerId);
        pb.redirectErrorStream(true);
        return pb.start();
    }

    private static String findPgBin() {
        Path macDefault = Paths.get("/Library/PostgreSQL/17/bin");
        if (Files.isExecutable(macDefault.resolve("initdb")) && Files.isExecutable(macDefault.resolve("pg_ctl"))) {
            return macDefault.toString();
        }
        String path = System.getenv("PATH");
        if (path != null) {
            for (String entry : path.split(":")) {
                Path candidate = Paths.get(entry);
                if (Files.isExecutable(candidate.resolve("initdb"))
                        && Files.isExecutable(candidate.resolve("pg_ctl"))) {
                    return candidate.toString();
                }
            }
        }
        return null;
    }

    private static Path locateRippleSql() {
        Path current = Paths.get("").toAbsolutePath();
        while (current != null && !Files.isDirectory(current.resolve("ripple-storage-postgresql"))) {
            current = current.getParent();
        }
        if (current == null) {
            throw new IllegalStateException("Cannot locate ripple-storage-postgresql");
        }
        return current.resolve("ripple-storage-postgresql/src/main/resources/ripple.sql");
    }

    private static int freePort() throws IOException {
        try (ServerSocket socket = new ServerSocket(0)) {
            return socket.getLocalPort();
        }
    }

    private static void runCommand(String... command) throws Exception {
        ProcessBuilder pb = new ProcessBuilder(command);
        pb.redirectErrorStream(true);
        Process process = pb.start();
        String output = readAll(process.getInputStream());
        assertTrue(process.waitFor(30, TimeUnit.SECONDS), "Command timed out: " + String.join(" ", command));
        assertEquals(0, process.exitValue(), "Command failed: " + String.join(" ", command) + "\n" + output);
    }

    private static String readAll(InputStream input) throws IOException {
        try (InputStream in = input) {
            ByteArrayOutputStream out = new ByteArrayOutputStream();
            byte[] buffer = new byte[4096];
            int read;
            while ((read = in.read(buffer)) != -1) {
                out.write(buffer, 0, read);
            }
            return new String(out.toByteArray(), StandardCharsets.UTF_8);
        }
    }

    public static final class WorkerMain {
        public static void main(String[] args) throws Exception {
            String url = args[0];
            String password = args[1];
            String topic = args[2];
            String group = args[3];
            String workerId = args[4];
            try (HikariDataSource ds = openPool(url, "ripple", password, 4)) {
                PostgresStorage storage = new PostgresStorage(ds);
                long deadline = System.currentTimeMillis() + 45_000L;
                while (System.currentTimeMillis() < deadline) {
                    List<StorageEngine.Delivery> deliveries =
                            storage.claimBatch(topic, group, Duration.ofSeconds(10), 4);
                    if (deliveries.isEmpty()) {
                        if (storage.pending(topic, group, false) == 0) {
                            return;
                        }
                        Thread.sleep(10);
                        continue;
                    }
                    for (StorageEngine.Delivery delivery : deliveries) {
                        String[] parts = delivery.message().payload().split(":");
                        try (Connection c = ds.getConnection();
                             PreparedStatement s = c.prepareStatement(
                                     "INSERT INTO mp_effect(topic, key_name, item_seq, worker) "
                                             + "VALUES (?, ?, ?, ?)")) {
                            s.setString(1, topic);
                            s.setString(2, parts[0]);
                            s.setInt(3, Integer.parseInt(parts[1]));
                            s.setString(4, workerId);
                            int inserted = s.executeUpdate();
                            if (inserted != 1) {
                                throw new IllegalStateException("Unexpected insert count: " + inserted);
                            }
                        }
                        if (!storage.ack(delivery)) {
                            throw new IllegalStateException("Ack rejected for " + delivery.id());
                        }
                    }
                }
                throw new IllegalStateException("Worker " + workerId + " timed out waiting for drain");
            }
        }
    }
}
