package com.ripple.console;

import com.ripple.RippleStrings;

import com.fasterxml.jackson.annotation.JsonAutoDetect;
import com.fasterxml.jackson.annotation.PropertyAccessor;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.ripple.FileStorage;
import com.ripple.MessageTransactions;
import com.ripple.RippleAdmin;
import com.ripple.StorageEngine;
import com.ripple.StorageProvider;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.UnsupportedEncodingException;
import java.net.InetSocketAddress;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.nio.file.Paths;
import java.security.MessageDigest;
import java.time.Instant;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.logging.Level;
import java.util.logging.Logger;
import java.util.stream.Collectors;

public final class Console implements AutoCloseable {
    private static final Logger LOG = Logger.getLogger(Console.class.getName());
    private final ObjectMapper mapper = new ObjectMapper().registerModule(new JavaTimeModule())
            .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS)
            .setVisibility(PropertyAccessor.FIELD, JsonAutoDetect.Visibility.ANY);
    private final HttpServer server;
    private final ThreadPoolExecutor workers;
    private final StorageEngine store;
    private final boolean writable;
    private final boolean decisions;
    private final byte[] authorization;

    Console(StorageEngine store, String token, boolean writable, int port) throws IOException {
        this(store, token, writable, false, port);
    }

    Console(StorageEngine store, String token, boolean writable, boolean decisions, int port)
            throws IOException {
        this.decisions = decisions;
        if (token == null || !token.matches("[!-~]{24,256}")) {
            throw new IllegalArgumentException("RIPPLE_CONSOLE_TOKEN requires 24-256 printable non-space ASCII characters");
        }
        this.store = store;
        this.writable = writable;
        authorization = ("Bearer " + token).getBytes(StandardCharsets.UTF_8);
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", port), 32);
        workers = new ThreadPoolExecutor(4, 4, 0, TimeUnit.SECONDS,
                new ArrayBlockingQueue<>(64), new ThreadPoolExecutor.CallerRunsPolicy());
        server.setExecutor(workers);
        server.createContext("/", this::handle);
        server.start();
    }

    int port() {
        return server.getAddress().getPort();
    }

    private void handle(HttpExchange request) throws IOException {
        try {
            request.getResponseHeaders().set("Cache-Control", "no-store");
            request.getResponseHeaders().set("X-Content-Type-Options", "nosniff");
            request.getResponseHeaders().set("Content-Security-Policy",
                    "default-src 'self'; frame-ancestors 'none'; base-uri 'none'; form-action 'none'");
            String path = request.getRequestURI().getPath();
            String type;
            switch (path) {
                case "/":
                    type = "text/html";
                    break;
                case "/app.js":
                    type = "text/javascript";
                    break;
                case "/app.css":
                    type = "text/css";
                    break;
                default:
                    type = null;
                    break;
            }
            if (type != null && request.getRequestMethod().equals("GET")) {
                String name = path.equals("/") ? "/index.html" : path;
                try (InputStream input = Console.class.getResourceAsStream("/ui" + name)) {
                    if (input != null) {
                        respond(request, 200, type, readAllBytes(input));
                        return;
                    }
                }
            }
            String auth = request.getRequestHeaders().getFirst("Authorization");
            if (auth == null || !MessageDigest.isEqual(authorization, auth.getBytes(StandardCharsets.UTF_8))) {
                json(request, 401, "未授权");
                return;
            }
            try {
                Map<String, String> params = query(request.getRequestURI().getRawQuery());
                if (path.equals("/api/decision")) {
                    if (!decisions || !request.getRequestMethod().equals("POST")) {
                        json(request, 403, "Transaction decisions disabled");
                        return;
                    }
                    UUID id = UUID.fromString(required(params, "id"));
                    if (!id.toString().equals(request.getRequestHeaders().getFirst("X-Confirm-Id"))) {
                        json(request, 400, "Confirm transaction ID");
                        return;
                    }
                    int generation = Integer.parseInt(required(params, "generation"));
                    String action = required(params, "action");
                    boolean changed = decide(id, generation, action);
                    LOG.log(Level.INFO, "Console transaction " + id + " " + action
                            + " accepted=" + changed);
                    json(request, changed ? 200 : 409, changed ? "OK" : "Refresh transaction");
                } else if (path.equals("/api/redrive")) {
                    if (!writable || !request.getRequestMethod().equals("POST")) {
                        json(request, 403, "未开启重投或请求方式错误");
                        return;
                    }
                    UUID id = UUID.fromString(required(params, "id"));
                    if (!id.toString().equals(request.getRequestHeaders().getFirst("X-Confirm-Id"))) {
                        json(request, 400, "请确认消息 ID");
                        return;
                    }
                    boolean changed = store.redrive(id, required(params, "group"));
                    LOG.log(Level.INFO, "Console redrive id=" + id + " accepted=" + changed);
                    json(request, changed ? 200 : 409, changed ? "已重投" : "消息已不在死信队列或同键消息正在投递");
                } else if (request.getRequestMethod().equals("GET")) {
                    Object result = read(path, params);
                    json(request, result == null ? 404 : 200, result == null ? "没有记录" : result);
                } else {
                    json(request, 405, "请求方式错误");
                }
            } catch (IllegalArgumentException error) {
                json(request, 400, "请求参数有误");
            } catch (RuntimeException error) {
                LOG.log(Level.WARNING, "Console request failed: " + error.getClass().getName());
                json(request, 503, "存储查询失败，请检查连接和表结构");
            }
        } finally {
            request.close();
        }
    }

    private static byte[] readAllBytes(InputStream input) throws IOException {
        ByteArrayOutputStream output = new ByteArrayOutputStream();
        byte[] buffer = new byte[4096];
        int read;
        while ((read = input.read(buffer)) != -1) {
            output.write(buffer, 0, read);
        }
        return output.toByteArray();
    }

    private boolean decide(UUID id, int generation, String action) {
        MessageTransactions tx = store.transactions();
        if (action.equals("resume")) {
            return tx.resume(id, generation);
        }
        MessageTransactions.State decision;
        switch (action) {
            case "commit":
                decision = MessageTransactions.State.COMMITTED;
                break;
            case "rollback":
                decision = MessageTransactions.State.ROLLED_BACK;
                break;
            default:
                throw new IllegalArgumentException("Invalid decision");
        }
        MessageTransactions.Check fence = new MessageTransactions.Check(id, null, generation);
        MessageTransactions.Status status = tx.resolve(id, decision, fence);
        return status.state() == decision && status.checks() == generation;
    }

    private Object read(String path, Map<String, String> params) {
        RippleAdmin admin = store.admin();
        switch (path) {
            case "/api/transactions": {
                Map<String, Object> result = new LinkedHashMap<>();
                result.put("items", store.transactions().pending(100));
                result.put("decisions", decisions);
                return result;
            }
            case "/api/overview": {
                Map<String, Object> result = new LinkedHashMap<>();
                result.put("topics", admin.topics());
                result.put("writable", writable);
                result.put("decisions", decisions);
                result.put("clients", admin.clients(Instant.now().minusSeconds(60)));
                return result;
            }
            case "/api/groups":
                return admin.groups(required(params, "topic"));
            case "/api/messages":
                return history(admin, params).stream()
                        .map(this::metadata).collect(Collectors.toList());
            case "/api/message":
                return admin.metadata(UUID.fromString(required(params, "id")))
                        .map(entry -> {
                            Map<String, Object> result = new LinkedHashMap<>();
                            result.put("entry", metadata(entry));
                            result.put("trace", admin.trace(entry.id()));
                            return result;
                        })
                        .orElse(null);
            case "/api/dead":
                return store.deadLetters(required(params, "topic"), required(params, "group"), 100);
            default:
                return null;
        }
    }

    private List<RippleAdmin.Metadata> history(RippleAdmin admin, Map<String, String> params) {
        String topic = required(params, "topic");
        long from = Long.parseLong(params.getOrDefault("from", "0"));
        switch (params.getOrDefault("field", "")) {
            case "":
                return admin.metadata(topic, from, 25);
            case "businessKey":
                return admin.byBusinessKey(topic, required(params, "value"), from, 25);
            case "traceId":
                return admin.byTraceId(topic, required(params, "value"), from, 25);
            default:
                throw new IllegalArgumentException("Unsupported search field");
        }
    }

    private Map<String, String> metadata(RippleAdmin.Metadata entry) {
        Map<String, String> result = new LinkedHashMap<>();
        result.put("id", entry.id().toString());
        result.put("topic", entry.topic());
        result.put("offset", Long.toString(entry.offset()));
        result.put("created", entry.created().toString());
        result.put("traceId", entry.traceId());
        return Collections.unmodifiableMap(result);
    }

    private static Map<String, String> query(String raw) {
        Map<String, String> params = new HashMap<>();
        if (raw != null) {
            for (String pair : raw.split("&")) {
                String[] parts = pair.split("=", 2);
                if (parts.length == 2) {
                    try {
                        params.put(parts[0], URLDecoder.decode(parts[1], StandardCharsets.UTF_8.name()));
                    } catch (UnsupportedEncodingException impossible) {
                        throw new IllegalStateException(impossible);
                    }
                }
            }
        }
        return params;
    }

    private static String required(Map<String, String> values, String name) {
        String value = values.get(name);
        if (value == null || RippleStrings.isBlank(value)) {
            throw new IllegalArgumentException("Missing " + name);
        }
        return value;
    }

    private void json(HttpExchange request, int status, Object value) throws IOException {
        respond(request, status, "application/json", mapper.writeValueAsBytes(value));
    }

    private void respond(HttpExchange request, int status, String type, byte[] bytes) throws IOException {
        request.getResponseHeaders().set("Content-Type", type + "; charset=utf-8");
        request.sendResponseHeaders(status, bytes.length);
        request.getResponseBody().write(bytes);
    }

    public void close() {
        server.stop(1);
        workers.shutdownNow();
    }

    public static void main(String[] args) throws IOException {
        Map<String, String> env = System.getenv();
        String type = env.getOrDefault("RIPPLE_CONSOLE_STORAGE", "postgresql");
        StorageEngine store;
        if ("file".equals(type)) {
            store = FileStorage.openExisting(Paths.get(required(env, "RIPPLE_CONSOLE_FILE")));
        } else {
            StorageProvider provider = StorageProvider.select(type);
            HikariConfig config = new HikariConfig();
            config.setJdbcUrl(required(env, "RIPPLE_CONSOLE_URL"));
            config.setUsername(required(env, "RIPPLE_CONSOLE_USER"));
            config.setPassword(env.get("RIPPLE_CONSOLE_PASSWORD"));
            config.setMaximumPoolSize(4);
            HikariDataSource source = new HikariDataSource(config);
            Runtime.getRuntime().addShutdownHook(new Thread(source::close));
            store = provider.open(() -> source, null);
        }
        Console console = new Console(store, env.get("RIPPLE_CONSOLE_TOKEN"),
                Boolean.parseBoolean(env.get("RIPPLE_CONSOLE_WRITABLE")),
                Boolean.parseBoolean(env.get("RIPPLE_CONSOLE_DECISIONS")),
                Integer.parseInt(env.getOrDefault("RIPPLE_CONSOLE_PORT", "8787")));
        Runtime.getRuntime().addShutdownHook(new Thread(console::close));
        LOG.log(Level.INFO, "Ripple Console http://127.0.0.1:" + console.port());
    }
}
