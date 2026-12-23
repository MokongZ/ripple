package com.ripple.console;

import static org.junit.jupiter.api.Assertions.*;

import com.ripple.FileStorage;
import com.ripple.Message;
import com.ripple.StorageEngine;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.HttpURLConnection;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.NoSuchElementException;
import java.util.UUID;

class ConsoleTest {
    private final String token = UUID.randomUUID().toString();

    private static final class Response {
        private final int statusCode;
        private final String body;

        Response(int statusCode, String body) {
            this.statusCode = statusCode;
            this.body = body;
        }

        int statusCode() {
            return statusCode;
        }

        String body() {
            return body;
        }
    }

    private Response request(Console console, String path, boolean auth, String confirmation)
            throws IOException {
        HttpURLConnection conn = (HttpURLConnection) new URL(
                "http://127.0.0.1:" + console.port() + path).openConnection();
        conn.setConnectTimeout(5000);
        conn.setReadTimeout(5000);
        if (auth) {
            conn.setRequestProperty("Authorization", "Bearer " + token);
        }
        if (confirmation != null) {
            conn.setRequestMethod("POST");
            conn.setRequestProperty("X-Confirm-Id", confirmation);
            conn.setFixedLengthStreamingMode(0);
            conn.setDoOutput(true);
            conn.getOutputStream().close();
        }
        int status = conn.getResponseCode();
        InputStream stream = status >= 400 ? conn.getErrorStream() : conn.getInputStream();
        String body = "";
        if (stream != null) {
            try (InputStream in = stream) {
                ByteArrayOutputStream out = new ByteArrayOutputStream();
                byte[] buffer = new byte[4096];
                int read;
                while ((read = in.read(buffer)) != -1) {
                    out.write(buffer, 0, read);
                }
                body = new String(out.toByteArray(), StandardCharsets.UTF_8);
            }
        }
        conn.disconnect();
        return new Response(status, body);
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
        StorageEngine.Delivery delivery = writer.claim("orders", "billing", Duration.ofSeconds(10))
                .orElseThrow(NoSuchElementException::new);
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
}
