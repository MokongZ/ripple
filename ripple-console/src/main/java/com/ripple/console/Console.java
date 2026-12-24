package com.ripple.console;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.ripple.FileStorage;
import com.ripple.MessageTransactions;
import com.ripple.RippleAdmin;
import com.ripple.StorageEngine;
import com.ripple.StorageProvider;
import com.ripple.api.util.StringPool;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;

import java.io.IOException;
import java.io.InputStream;
import java.net.InetSocketAddress;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;

public final class Console implements AutoCloseable {
    private static final System.Logger LOG = System.getLogger(Console.class.getName());
    private final ObjectMapper mapper = new ObjectMapper().registerModule(new JavaTimeModule())
            .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);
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
        try (request) {
            request.getResponseHeaders().set("Cache-Control", "no-store");
            request.getResponseHeaders().set("X-Content-Type-Options", "nosniff");
            request.getResponseHeaders().set("Content-Security-Policy",
                    "default-src 'self'; frame-ancestors 'none'; base-uri 'none'; form-action 'none'");
            String path = request.getRequestURI().getPath();
            String type = switch (path) {
                case "/" -> "text/html";
                case "/app.js" -> "text/javascript";
                case "/app.css" -> "text/css";
                default -> null;
            };
            if (type != null && request.getRequestMethod().equals("GET")) {
                String name = path.equals("/") ? "/index.html" : path;
                try (InputStream input = Console.class.getResourceAsStream("/ui" + name)) {
                    if (input != null) {
                        respond(request, 200, type, input.readAllBytes());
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
                    LOG.log(System.Logger.Level.INFO, "Console transaction " + id + " " + action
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
                    LOG.log(System.Logger.Level.INFO, "Console redrive id=" + id + " accepted=" + changed);
                    json(request, changed ? 200 : 409, changed ? "已重投" : "消息已不在死信队列或同键消息正在投递");
                } else if (path.equals("/api/redrive-batch")) {
                    if (!writable || !request.getRequestMethod().equals("POST")) {
                        json(request, 403, "未开启重投或请求方式错误");
                        return;
                    }
                    String topic = required(params, "topic");
                    String group = required(params, "group");
                    List<UUID> ids = parseBatchIds(required(params, "ids"));
                    String expected = batchConfirmation(topic, group, ids.size());
                    if (!expected.equals(request.getRequestHeaders().getFirst("X-Confirm-Batch"))) {
                        json(request, 400, "请确认批量重投参数");
                        return;
                    }
                    Map<String, Object> summary = redriveBatch(topic, group, ids);
                    json(request, 200, summary);
                } else if (request.getRequestMethod().equals("GET")) {
                    Object result = read(path, params);
                    json(request, result == null ? 404 : 200, result == null ? "没有记录" : result);
                } else {
                    json(request, 405, "请求方式错误");
                }
            } catch (IllegalArgumentException error) {
                json(request, 400, "请求参数有误");
            } catch (RuntimeException error) {
                LOG.log(System.Logger.Level.WARNING, "Console request failed: " + error.getClass().getName());
                json(request, 503, "存储查询失败，请检查连接和表结构");
            }
        }
    }

    static String batchConfirmation(String topic, String group, int count) {
        String raw = topic + StringPool.NUL + group + StringPool.NUL + count;
        return Base64.getUrlEncoder().withoutPadding()
                .encodeToString(raw.getBytes(StandardCharsets.UTF_8));
    }

    private List<UUID> parseBatchIds(String raw) {
        String[] parts = raw.split(",", -1);
        Set<UUID> unique = new LinkedHashSet<>();
        for (String part : parts) {
            String trimmed = part.trim();
            if (trimmed.isEmpty()) {
                throw new IllegalArgumentException("Empty message id");
            }
            UUID id = UUID.fromString(trimmed);
            if (!unique.add(id)) {
                throw new IllegalArgumentException("Duplicate message id: " + id);
            }
        }
        if (unique.isEmpty() || unique.size() > 100) {
            throw new IllegalArgumentException("Batch size must be 1..100");
        }
        return new ArrayList<>(unique);
    }

    private Map<String, Object> redriveBatch(String topic, String group, List<UUID> ids) {
        int redriven = 0;
        int skipped = 0;
        List<String> failed = new ArrayList<>();
        RippleAdmin admin = store.admin();
        for (UUID id : ids) {
            try {
                Optional<RippleAdmin.Metadata> metadata = admin.metadata(id);
                if (metadata.isEmpty() || !topic.equals(metadata.get().topic())) {
                    skipped++;
                    continue;
                }
                if (store.redrive(id, group)) {
                    redriven++;
                } else {
                    skipped++;
                }
            } catch (RuntimeException error) {
                LOG.log(System.Logger.Level.WARNING,
                        "Console batch redrive failed id=" + id + " type=" + error.getClass().getName());
                failed.add(id.toString());
            }
        }
        LOG.log(System.Logger.Level.INFO,
                "Console batch redrive topic=" + topic + " group=" + group
                        + " requested=" + ids.size() + " redriven=" + redriven
                        + " skipped=" + skipped + " failed=" + failed.size());
        return Map.of(
                "requested", ids.size(),
                "redriven", redriven,
                "skipped", skipped,
                "failed", failed);
    }

    private boolean decide(UUID id, int generation, String action) {
        MessageTransactions tx = store.transactions();
        if (action.equals("resume")) {
            return tx.resume(id, generation);
        }
        MessageTransactions.State decision = switch (action) {
            case "commit" -> MessageTransactions.State.COMMITTED;
            case "rollback" -> MessageTransactions.State.ROLLED_BACK;
            default -> throw new IllegalArgumentException("Invalid decision");
        };
        MessageTransactions.Check fence = new MessageTransactions.Check(id, null, generation);
        MessageTransactions.Status status = tx.resolve(id, decision, fence);
        return status.state() == decision && status.checks() == generation;
    }

    private Object read(String path, Map<String, String> params) {
        RippleAdmin admin = store.admin();
        return switch (path) {
            case "/api/transactions" -> Map.of("items", store.transactions().pending(100),
                    "decisions", decisions);
            case "/api/overview" -> Map.of("topics", admin.topics(), "writable", writable, "decisions", decisions,
                    "clients", admin.clients(Instant.now().minusSeconds(60)));
            case "/api/groups" -> admin.groups(required(params, "topic"));
            case "/api/messages" -> history(admin, params).stream()
                    .map(this::metadata).toList();
            case "/api/message" -> admin.metadata(UUID.fromString(required(params, "id")))
                    .map(entry -> Map.of("entry", metadata(entry), "trace", admin.trace(entry.id())))
                    .orElse(null);
            case "/api/dead" -> store.deadLetters(required(params, "topic"), required(params, "group"), 100);
            default -> null;
        };
    }

    private List<RippleAdmin.Metadata> history(RippleAdmin admin, Map<String, String> params) {
        String topic = required(params, "topic");
        long from = Long.parseLong(params.getOrDefault("from", "0"));
        return switch (params.getOrDefault("field", "")) {
            case "" -> admin.metadata(topic, from, 25);
            case "businessKey" -> admin.byBusinessKey(topic, required(params, "value"), from, 25);
            case StringPool.HEADER_TRACE_ID -> admin.byTraceId(topic, required(params, "value"), from, 25);
            default -> throw new IllegalArgumentException("Unsupported search field");
        };
    }

    private Map<String, String> metadata(RippleAdmin.Metadata entry) {
        return Map.of("id", entry.id().toString(), "topic", entry.topic(),
                "offset", Long.toString(entry.offset()), "created", entry.created().toString(),
                StringPool.HEADER_TRACE_ID, entry.traceId());
    }

    private static Map<String, String> query(String raw) {
        Map<String, String> params = new HashMap<>();
        if (raw != null) {
            for (String pair : raw.split("&")) {
                String[] parts = pair.split("=", 2);
                if (parts.length == 2) {
                    params.put(parts[0], URLDecoder.decode(parts[1], StandardCharsets.UTF_8));
                }
            }
        }
        return params;
    }

    private static String required(Map<String, String> values, String name) {
        String value = values.get(name);
        if (value == null || value.isBlank()) {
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

    @Override
    public void close() {
        server.stop(1);
        workers.shutdownNow();
    }

    public static void main(String[] args) throws IOException {
        Map<String, String> env = System.getenv();
        String type = env.getOrDefault("RIPPLE_CONSOLE_STORAGE", StringPool.STORAGE_POSTGRESQL);
        StorageEngine store;
        if (StringPool.STORAGE_FILE.equals(type)) {
            store = FileStorage.openExisting(Path.of(required(env, "RIPPLE_CONSOLE_FILE")));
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
        LOG.log(System.Logger.Level.INFO, "Ripple Console http://127.0.0.1:" + console.port());
    }
}
