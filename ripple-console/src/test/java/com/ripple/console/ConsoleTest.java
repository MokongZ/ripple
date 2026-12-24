package com.ripple.console;

import static org.junit.jupiter.api.Assertions.*;

import com.ripple.FileStorage;
import com.ripple.Message;
import com.ripple.StorageEngine;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.lang.reflect.Proxy;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

class ConsoleTest {
    private final HttpClient client = HttpClient.newHttpClient();
    private final String token = UUID.randomUUID().toString();

    private HttpResponse<String> request(Console console, String path, boolean auth, String confirmation)
            throws IOException, InterruptedException {
        return request(console, path, auth, confirmation, "X-Confirm-Id", false);
    }

    private HttpResponse<String> request(Console console, String path, boolean auth,
            String confirmation, String confirmHeader, boolean post)
            throws IOException, InterruptedException {
        HttpRequest.Builder builder = HttpRequest.newBuilder(
                URI.create("http://127.0.0.1:" + console.port() + path)).timeout(Duration.ofSeconds(5));
        if (auth) {
            builder.header("Authorization", "Bearer " + token);
        }
        if (confirmation != null) {
            builder.header(confirmHeader, confirmation);
        }
        if (confirmation != null || post) {
            builder.method("POST", HttpRequest.BodyPublishers.noBody());
        }
        return client.send(builder.build(), HttpResponse.BodyHandlers.ofString());
    }

    @Test
    void transactionDecisionsRequireSeparatePermission(@TempDir Path dir) throws Exception {
        FileStorage store = new FileStorage(dir.resolve("tx.db"));
        store.subscribe("payments", "g");
        UUID id = store.transactions().prepare(new Message("payments", "hidden"), Duration.ofMinutes(1));
        String action = "/api/decision?id=" + id + "&generation=0&action=commit";
        try (Console console = new Console(store, token, true, 0)) {
            String list = request(console, "/api/transactions", true, null).body();
            assertTrue(list.contains(id.toString()));
            assertFalse(list.contains("hidden"));
            assertEquals(403, request(console, action, true, id.toString()).statusCode());
        }
        try (Console console = new Console(store, token, false, true, 0)) {
            assertEquals(400, request(console, action, true, "wrong").statusCode());
            assertEquals(409, request(console, action.replace("generation=0", "generation=1"), true, id.toString()).statusCode());
            assertEquals(200, request(console, action, true, id.toString()).statusCode());
            assertEquals(409, request(console, action.replace("commit", "rollback"), true,
                    id.toString()).statusCode());
            assertEquals(1, store.pending("payments", "g", false));
        }
    }

    @Test
    void accessAndRedrive(@TempDir Path dir) throws Exception {
        Path file = dir.resolve("messages.db");
        assertThrows(IllegalStateException.class, () -> FileStorage.openExisting(file));
        assertFalse(Files.exists(file));
        FileStorage writer = new FileStorage(file);
        writer.subscribe("orders", "billing");
        UUID id = writer.append(new Message("orders", "private-content").header("key", "private-header")
                .header("traceId", "trace-orders").businessKey("private-key"));
        StorageEngine.Delivery delivery = writer.claim("orders", "billing", Duration.ofSeconds(10)).orElseThrow();
        writer.admin().record(delivery, "DEAD");
        assertTrue(writer.deadLetter(delivery));
        FileStorage reader = FileStorage.openExisting(file);
        String action = "/api/redrive?group=billing&id=" + id;
        assertThrows(IllegalArgumentException.class, () -> new Console(reader, "", false, 0));
        try (Console console = new Console(reader, token, false, 0)) {
            assertEquals(401, request(console, "/api/overview", false, null).statusCode());
            assertTrue(request(console, "/", false, null).body().contains("RippleMQ"));
            assertTrue(request(console, "/api/overview", true, null).body().contains("orders"));
            assertTrue(request(console, "/api/groups?topic=orders", true, null).body().contains("billing"));
            String history = request(console, "/api/messages?topic=orders", true, null).body();
            assertTrue(history.contains(id.toString()));
            assertTrue(history.contains("trace-orders"));
            assertFalse(history.contains("private-"));
            String query = "/api/messages?topic=orders&field=";
            assertEquals(history, request(console, query + "businessKey&value=private-key", true, null).body());
            assertEquals(history, request(console, query + "traceId&value=trace-orders", true, null).body());
            assertEquals("[]", request(console, query + "traceId&value=trace", true, null).body());
            String detail = request(console, "/api/message?id=" + id, true, null).body();
            assertTrue(detail.contains("DEAD"));
            assertTrue(detail.contains("trace-orders"));
            assertFalse(detail.contains("private-"));
            assertTrue(request(console, "/api/dead?topic=orders&group=billing", true, null).body()
                    .contains(id.toString()));
            assertEquals(403, request(console, action, true, id.toString()).statusCode());
        }
        try (Console console = new Console(reader, token, true, 0)) {
            assertEquals(403, request(console, action, true, null).statusCode());
            assertEquals(400, request(console, action, true, "wrong").statusCode());
            assertEquals(200, request(console, action, true, id.toString()).statusCode());
            assertEquals(409, request(console, action, true, id.toString()).statusCode());
            assertEquals(1, writer.pending("orders", "billing", false));
        }
    }

    @Test
    void batchRedriveRequiresConfirmationAndReportsCounts(@TempDir Path dir) throws Exception {
        Path file = dir.resolve("batch.db");
        FileStorage store = new FileStorage(file);
        store.subscribe("orders", "billing");
        store.subscribe("payments", "billing");
        UUID first = store.append(new Message("orders", "m1"));
        UUID second = store.append(new Message("orders", "m2"));
        UUID live = store.append(new Message("orders", "m3"));
        UUID otherTopic = store.append(new Message("payments", "p1"));
        for (int i = 0; i < 2; i++) {
            StorageEngine.Delivery delivery = store.claim("orders", "billing", Duration.ofSeconds(10)).orElseThrow();
            assertTrue(store.deadLetter(delivery));
        }
        StorageEngine.Delivery foreign = store.claim("payments", "billing", Duration.ofSeconds(10)).orElseThrow();
        assertTrue(store.deadLetter(foreign));
        assertEquals(2, store.pending("orders", "billing", true));
        assertEquals(1, store.pending("orders", "billing", false));
        assertEquals(1, store.pending("payments", "billing", true));

        String ids = first + "," + second + "," + live + "," + otherTopic;
        String path = "/api/redrive-batch?topic=orders&group=billing&ids=" + ids;
        String validConfirm = Console.batchConfirmation("orders", "billing", 4);
        try (Console readonly = new Console(store, token, false, 0)) {
            assertEquals(403, request(readonly, path, true, validConfirm, "X-Confirm-Batch", true)
                    .statusCode());
        }
        try (Console console = new Console(store, token, true, 0)) {
            assertEquals(400, request(console, path, true,
                    Console.batchConfirmation("orders", "billing", 3), "X-Confirm-Batch", true).statusCode());
            assertEquals(400, request(console, "/api/redrive-batch?topic=orders&group=billing&ids=not-a-uuid",
                    true, Console.batchConfirmation("orders", "billing", 1), "X-Confirm-Batch", true).statusCode());
            assertEquals(400, request(console, "/api/redrive-batch?topic=orders&group=billing&ids=",
                    true, Console.batchConfirmation("orders", "billing", 0), "X-Confirm-Batch", true).statusCode());
            assertEquals(400, request(console, "/api/redrive-batch?topic=orders&group=billing&ids="
                    + first + "," + first,
                    true, Console.batchConfirmation("orders", "billing", 1), "X-Confirm-Batch", true).statusCode());
            List<String> tooMany = new ArrayList<>();
            for (int i = 0; i < 101; i++) {
                tooMany.add(UUID.randomUUID().toString());
            }
            assertEquals(400, request(console,
                    "/api/redrive-batch?topic=orders&group=billing&ids=" + String.join(",", tooMany),
                    true, Console.batchConfirmation("orders", "billing", 101), "X-Confirm-Batch", true).statusCode());
            HttpResponse<String> response =
                    request(console, path, true, validConfirm, "X-Confirm-Batch", true);
            assertEquals(200, response.statusCode());
            assertTrue(response.body().contains("\"requested\":4"), response.body());
            assertTrue(response.body().contains("\"redriven\":2"), response.body());
            assertTrue(response.body().contains("\"skipped\":2"), response.body());
            assertTrue(response.body().contains("\"failed\":[]"), response.body());
            assertEquals(0, store.pending("orders", "billing", true));
            assertEquals(3, store.pending("orders", "billing", false));
            assertEquals(1, store.pending("payments", "billing", true));
        }

        UUID failing = store.append(new Message("orders", "m4"));
        UUID succeeding = store.append(new Message("orders", "m5"));
        StorageEngine proxy = (StorageEngine) Proxy.newProxyInstance(
                getClass().getClassLoader(),
                new Class<?>[]{StorageEngine.class},
                (obj, method, args) -> {
                    if ("redrive".equals(method.getName()) && failing.equals(args[0])) {
                        throw new IllegalStateException("simulated failure");
                    }
                    return method.invoke(store, args);
                });
        StorageEngine.Delivery d1 = store.claim("orders", "billing", Duration.ofSeconds(10)).orElseThrow();
        store.ack(d1);
        StorageEngine.Delivery d2 = store.claim("orders", "billing", Duration.ofSeconds(10)).orElseThrow();
        store.ack(d2);
        StorageEngine.Delivery d3 = store.claim("orders", "billing", Duration.ofSeconds(10)).orElseThrow();
        store.ack(d3);
        assertTrue(store.deadLetter(store.claim("orders", "billing", Duration.ofSeconds(10)).orElseThrow()));
        assertTrue(store.deadLetter(store.claim("orders", "billing", Duration.ofSeconds(10)).orElseThrow()));
        try (Console console = new Console(proxy, token, true, 0)) {
            HttpResponse<String> response = request(console,
                    "/api/redrive-batch?topic=orders&group=billing&ids=" + failing + "," + succeeding,
                    true, Console.batchConfirmation("orders", "billing", 2), "X-Confirm-Batch", true);
            assertEquals(200, response.statusCode());
            assertTrue(response.body().contains("\"redriven\":1"), response.body());
            assertTrue(response.body().contains("\"skipped\":0"), response.body());
            assertTrue(response.body().contains(failing.toString()), response.body());
        }
    }
}
