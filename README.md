# RippleMQ

> **One event. Endless ripples.**
> A lightweight, brokerless, database-backed message queue and transactional event bus for Java 17 & Spring Boot 3.5 — powered by your existing database. **No standalone broker, NameServer, Redis, or Quartz required.**

[![CI](https://github.com/MokongZ/ripple/actions/workflows/ci.yml/badge.svg)](https://github.com/MokongZ/ripple/actions/workflows/ci.yml)
[![Java](https://img.shields.io/badge/Java-17%2B-ED8B00?logo=openjdk&logoColor=white)](pom.xml)
[![Spring Boot](https://img.shields.io/badge/Spring%20Boot-3.5-6DB33F?logo=springboot&logoColor=white)](pom.xml)
[![Storage](https://img.shields.io/badge/Storage-PostgreSQL%20%7C%20MySQL%20%7C%20SQLite-336791)](ARCHITECTURE.md)
[![License](https://img.shields.io/badge/License-Apache%202.0-blue.svg)](LICENSE)

**English** | **[简体中文](README.zh-CN.md)** · [Architecture & Trade-offs](ARCHITECTURE.md) · [Production & Ops Guide](DEPLOYMENT.md) · [Changelog](CHANGELOG.md) · [Contributing](CONTRIBUTING.md)

---

## Why RippleMQ?

Many Spring Boot projects—**especially small on-premise / private-deployment systems where customers provide very limited servers and hardware resources**—hit the same practical gap: **plain Spring Events aren't enough for production workflows, yet deploying and operating a full Kafka or RocketMQ cluster is too heavy for the footprint**.

RippleMQ implements MQ capabilities **directly on top of your existing relational database**—requiring zero extra broker processes while covering everyday **synchronous events, asynchronous events, normal messages, ordered messages, and delayed messages** in a single JAR, keeping critical flows **recordable, traceable, retryable**, and natively aligned with `@Transactional`:

| Capability | Spring `@EventListener` | DIY Outbox Table + Cron | **RippleMQ** | Kafka / RocketMQ |
|---|---|---|---|---|
| **Extra Infrastructure to Operate** | None | None | **None (Reuses App DB)** | Broker + Coordinator Cluster |
| **Survives JVM Crash / Restart** | No | Yes | **Yes (Fenced Leases)** | Yes |
| **Same-TX ACID with Business SQL** | No | Manual | **Native `@Transactional`** | Requires Outbox / 2PC |
| **Per-Key FIFO, Delay & 16-Level Retry** | No | Hard to build right | **Built-in & Composable** | Built-in |
| **Dead-Letter Redrive & Half-TX Check** | No | Manual | **Built-in + Web Console** | Built-in |
| **Rate Limit, Pool Guard & Circuit Breaker** | No | No | **Built-in (`FlowControl`)** | Broker-side |
| **Sweet-Spot Sustained Throughput** | In-memory | Hundreds msg/s | **1k – 30k+ msg/s** | **100k – 1M+ msg/s** |

---

## Try It in 30 Seconds (Zero Dependencies)

Only **JDK 17** (and Maven on first build) is required. `demo.sh` uses a local SQLite file—no database server needed:

```bash
bash demo.sh
```

```text
Received Order[id=42, state=created]
Received Order[id=42, state=paid]
```

Want to inspect topics, consumer progress, message metadata, and delivery traces in the standalone Web UI?

```bash
bash console-demo.sh
# Opens http://127.0.0.1:8787 and prints a one-time access token
```

---

## Quickstart with Spring Boot & PostgreSQL

### 1. Initialize Schema & Import Starter

Apply [ripple.sql](ripple-storage-postgresql/src/main/resources/ripple.sql) once to your PostgreSQL database (creates an isolated `ripple` schema; MySQL 8.4 users can import `ripple-spring-boot-starter-mysql` and run [ripple-mysql.sql](ripple-storage-mysql/src/main/resources/ripple-mysql.sql)):

```xml
<dependencyManagement>
    <dependencies>
        <dependency>
            <groupId>com.ripple</groupId>
            <artifactId>ripple-bom</artifactId>
            <version>0.2.0</version>
            <type>pom</type>
            <scope>import</scope>
        </dependency>
    </dependencies>
</dependencyManagement>

<dependencies>
    <dependency>
        <groupId>com.ripple</groupId>
        <artifactId>ripple-spring-boot-starter</artifactId>
    </dependency>
</dependencies>
```

### 2. Consume Messages with `@RippleListener`

```java
@Component
public class OrderListeners {

    @RippleListener(
            topic = "orders",
            group = "billing",
            concurrency = 4,
            maxRetries = 3,
            idempotent = true,
            idempotentKey = "#order.orderId",
            tags = {"created", "paid"},
            selector = "amount >= 100 AND region = 'EU'")
    public void onOrder(OrderEvent order) {
        // Runs in the same Spring JDBC transaction as consumer_dedup + ACK!
        billingService.issueInvoice(order);
    }
}
```

### 3. Publish Atomically Inside `@Transactional`

Normal, ordered, delayed, and deduplicated attributes compose freely on an immutable `Message`:

```java
@Service
public class OrderService {
    private final RippleTemplate ripple;
    private final RippleJson json;

    @Transactional
    public void createOrder(Order order) {
        orderRepository.save(order);

        // Commits or rolls back atomically with orderRepository.save(order)
        Message event = json.message("orders", new OrderEvent(order.id(), "created"))
                .businessKey("created:" + order.id())
                .ordered(order.id().toString())
                .header("tag", "created")
                .header("amount", "250")
                .header("region", "EU");
        ripple.send(event);

        // Schedule a payment timeout check 15 minutes later
        ripple.send(json.message("order-timeouts", order.id())
                .at(Instant.now().plus(Duration.ofMinutes(15))));
    }
}
```

Need cross-system confirmation before publishing? Use **Half-Transactions** (`ripple.prepare(msg, checkAfter)` → `commit` / `rollback`) with a `TransactionChecker` `@Bean`, or synchronous **Request-Reply** (`ripple.request(msg, timeout)` / `ripple.reply(delivery, body)`).

---

## Architecture Overview

```mermaid
flowchart LR
    subgraph JVM["Host Spring Boot Application"]
        P["@Transactional Business Service<br/>RippleTemplate / Outbox"]
        B["DefaultBroker<br/>FlowControl & Circuit Breaker"]
        W["@RippleListener / RippleConsumer<br/>Auto Lease Renewal & Trace"]
        P --> B
        W --> B
    end

    subgraph DB["Pluggable Storage SPI"]
        PG[("PostgreSQL 17 (Default)<br/>SKIP LOCKED + LISTEN/NOTIFY")]
        MY[("MySQL 8.4 + Optional Redis<br/>InnoDB + Pub/Sub Wakeup")]
        SQ[("SQLite v9<br/>Single-Node File")]
    end

    C["ripple-console<br/>127.0.0.1:8787 Web UI"]
    M["Prometheus / Micrometer<br/>Metrics & Alert Rules"]

    B <--> PG
    B <--> MY
    B <--> SQ
    C -. "Metadata / Redrive / TX Decision" .-> PG
    JVM --> M
```

Read **[ARCHITECTURE.md](ARCHITECTURE.md)** for a deep dive into fenced leases, `autoCommit=false` transaction detection, relational hot-path optimizations, and **when NOT to use RippleMQ**.

---

## Core Capabilities

- **Composable Messaging**: Cluster & instance-isolated broadcast groups, per-key strict ordering (`BLOCK` or `SKIP` policy), delayed delivery (`cancel` / `reschedule`), RocketMQ-style 16-level retry intervals, batch send/claim, optional GZIP payload compression, and Request-Reply RPC.
- **End-to-End Consistency**: Shared-datasource `@Transactional` writes, Spring `ApplicationEvent` Outbox bridge, two-phase half-transactions with automatic `TransactionChecker` recovery, producer `businessKey` deduplication, consumer same-TX JDBC idempotency, and `strictSequence` cursor validation.
- **Traffic Governance & Overload Protection**: Global/topic/group QPS rate limits, async backpressure, 250ms sampled `max-backlog` admission, HikariCP `reserve-connections` & `max-storage-in-flight` guards, independent read/write circuit breakers, and live concurrency resizing (`broker.resize`).
- **Observability & Operations**: Micrometer / Prometheus metrics with ready-to-use alert rules ([monitoring/ripple.rules.yml](monitoring/ripple.rules.yml)), automatic `traceId` propagation (`RippleTrace`), offset & timestamp history replay (`reset` / `resetAt`), and a zero-trust loopback Web console (`ripple-console`).

---

## Verified Benchmark Snapshot

Measured on a single developer machine (JDK 17.0.12, isolated local PostgreSQL 17.4 / SQLite, HikariCP pool = 16, 256-byte payload) via `ripple-benchmark` (`bash bench.sh`):

| Scenario (PostgreSQL 17 unless noted) | Throughput | P50 Latency | P99 Latency |
|---|---:|---:|---:|
| Unordered `sendBatch(128)` (200,000-msg backlog build) | **117,702 msg/s** | 4.11 ms | 9.16 ms |
| Unordered `sendBatch(128)` with `max-backlog=100000` active | **102,035 msg/s** | 4.19 ms | 25.22 ms |
| Unordered single `send()` (4 producer threads) | **21,213 msg/s** | 0.18 ms | 0.39 ms |
| High-backlog catch-up `claimBatch(128)` + `ack` (200,000 msgs) | **19,532 msg/s** | 16.20 ms | 445.95 ms |
| Chunked retention `purge()` (200,000 expired rows, 5k/tx) | **211,438 rows/s** | — | 945.9 ms total |
| Request-Reply with `LISTEN/NOTIFY` + adaptive backoff | **207 – 223 req/s** | 4.44 ms | 5.99 ms |
| Ordered `sendBatch(64)` / `claimBatch(16)` (2,000 msgs, 16 keys) | **33,204 / 1,161 msg/s** | 6.34 / 13.12 ms | 16.47 / 19.54 ms |
| SQLite `sendBatch(128)` / `claimBatch(64)` (5,000 msgs) | **22,841 / 2,357 msg/s** | 3.97 / 21.69 ms | — |

> Numbers above reflect single-host loopback baselines without business I/O. Always benchmark on your target database hardware using `ripple-benchmark` before sizing production pools.

---

## Version Compatibility

| Version / Branch | JDK | Spring Boot | Status & Policy |
|---|---|---|---|
| **`0.2.0`** (`master`, tag `v0.2.0`) | 17+ | 3.5.x | Stable release |
| **`0.2.1-jre8`** (`release-0.2-jdk8`, tag `v0.2.1-jre8`) | 8+ | 2.7.x | Compatibility maintenance (critical bug & security fixes only) |
| **`0.3.x`** (`dev`, `0.3.0-SNAPSHOT`) | Core: 8 (planned), Console/Bench: 17+ | Boot 2.7 & 3.x starters (planned) | Active development |

---

## Project Modules

| Layer | Modules |
|---|---|
| **Contracts & Core** | `ripple-api`, `ripple-spi`, `ripple-core`, `ripple-client`, `ripple-bom` |
| **Storage Engines** | `ripple-storage-jdbc`, `ripple-storage-postgresql`, `ripple-storage-mysql`, `ripple-storage-file`, `ripple-redis`, `ripple-storage-tck` |
| **Spring Boot Integration** | `ripple-spring`, `ripple-spring-boot-starter`, `ripple-spring-boot-starter-mysql` |
| **Tooling & Demos** | `ripple-console`, `ripple-benchmark`, `ripple-example`, `smoke/` |

---

## Documentation

- **[简体中文首页 (README.zh-CN.md)](README.zh-CN.md)** & **[完整中文配置与 API 手册 (docs/USER_GUIDE.zh-CN.md)](docs/USER_GUIDE.zh-CN.md)**
- **[Architecture & Trade-offs (ARCHITECTURE.md)](ARCHITECTURE.md)** ([中文版](docs/ARCHITECTURE.zh-CN.md))
- **[Production Deployment & Operations Guide (DEPLOYMENT.md)](DEPLOYMENT.md)**
- **[Local Release Rehearsal & API Compatibility Gate (release/README.md)](release/README.md)**
- **[Engineering Verification Log (PLAN.md)](PLAN.md)** · **[Contributing](CONTRIBUTING.md)** · **[Changelog](CHANGELOG.md)**

---

## License

Licensed under the **[Apache License, Version 2.0](LICENSE)**. See **[NOTICE](NOTICE)** for copyright details.
