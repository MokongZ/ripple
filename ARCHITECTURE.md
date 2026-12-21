# RippleMQ Architecture & Engineering Trade-offs

[Back to README](README.md) · [简体中文架构文档](docs/ARCHITECTURE.zh-CN.md) · [Production Deployment Guide](DEPLOYMENT.md)

---

## 1. Design Philosophy: Why a Brokerless, Database-Backed Message Queue?

Most Spring Boot applications—**especially small on-premise / private-deployment projects where customers only provision a few servers with tight CPU and memory budgets**—hit a practical gap between two extremes:

- **Plain `Spring Events` aren't enough**: Lightweight for simple in-process callbacks, but insufficient when you need crash durability, multi-instance coordination, ordered/delayed delivery, or business-critical events that must be **recordable, traceable, and retryable**.
- **Full-blown standalone MQs (`Kafka` / `RocketMQ` / `RabbitMQ`) are too heavy**: Deploying and operating a separate broker cluster—plus still building a custom Transactional Outbox to stay consistent with relational writes—is overkill for everyday business systems.

The most pragmatic solution is to **implement MQ capabilities directly on top of your existing relational database**:
1. **Covers Everyday Messaging Scenarios**: Unified support for **synchronous events, asynchronous events, normal messages, ordered messages, and delayed messages** via a single library JAR—no standalone broker required (**PostgreSQL 17** by default, **MySQL 8.4** with optional Redis wakeups, or **SQLite** for single-node setups).
2. **Recordable, Traceable & Retryable**: Persists message history and delivery traces (queryable by `businessKey` / `traceId` with replay), automatic backoff retries, and dead-letter redrive.
3. **Native ACID Alignment**: Publishes messages inside the exact same Spring JDBC `@Transactional` commit as your business SQL.
4. **Deliberate Non-Goals**: RippleMQ does *not* implement a standalone NameServer, network proxy, or custom log-segment storage engine, and is *not* meant for million-TPS telemetry firehoses.

---

## 2. Layered Module Architecture

Module boundaries are strictly enforced at build time by `ArchitectureTest` (no Spring dependencies in core/SPI/JDBC layers; no cross-plugin imports; binary API compatibility guarded by `release/check_api.py`):

```mermaid
flowchart TD
    subgraph App["Host Spring Boot / Java Application"]
        Spring["ripple-spring & starters<br/>(@RippleListener, Outbox, AutoConfig, Metrics)"]
        Client["ripple-client<br/>(SimpleProducer / SimpleConsumer compatibility)"]
        Core["ripple-core<br/>(DefaultBroker, FlowControl, RippleTemplate, RippleWorker)"]
        SPI["ripple-spi & ripple-api<br/>(StorageEngine, StorageProvider, Message, RippleFailure)"]
    end

    subgraph Plugins["Pluggable Storage Engines"]
        JDBC["ripple-storage-jdbc<br/>(Shared SQL projections, dedup, sequence, transactions)"]
        PG["ripple-storage-postgresql<br/>(SKIP LOCKED, LISTEN/NOTIFY, advisory locks)"]
        MY["ripple-storage-mysql + ripple-redis<br/>(InnoDB + optional Redis Pub/Sub wakeup)"]
        SQ["ripple-storage-file<br/>(SQLite v9 auto-migrated local file store)"]
    end

    Ops["ripple-console (127.0.0.1 Web UI)"]

    Spring --> Client --> Core --> SPI
    PG --> JDBC --> SPI
    MY --> JDBC
    SQ --> JDBC
    Ops --> PG
    Ops --> MY
    Ops --> SQ
```

---

## 3. Core Engineering Decisions & Trade-offs

### 3.1 Orthogonal Message Model (Instead of Disjoint Queue Types)

Rather than modeling Normal, Ordered, Delayed, and Transactional messages as mutually exclusive message classes or separate tables, RippleMQ models them as **orthogonal attributes on a single immutable `Message` record**:
- `orderKey` (optional per-key FIFO barrier)
- `deliverAt` (optional earliest visibility timestamp, sharing the same `available` schedule column as retry backoff)
- `businessKey` (optional producer deduplication key)
- Half-transaction lifecycle (`prepare` → `commit` / `rollback`) wrapping publication

This allows natural compositions such as **transactional delayed ordered messages** without combinatorial code paths.

### 3.2 Lock-Free Multi-Instance Claiming & Fenced Leases

To prevent duplicate concurrent claiming across nodes and "split-brain ACKs" after a consumer suffers a long GC pause or network stall:

```mermaid
sequenceDiagram
    participant C1 as Consumer A
    participant DB as PostgreSQL / MySQL
    participant C2 as Consumer B

    C1->>DB: claimBatch (FOR UPDATE SKIP LOCKED)<br/>SET lease = UUID_1, available = now + leaseMs
    DB-->>C1: Delivery (id, lease = UUID_1, attempt = 1)
    Note over C1: Long GC pause / stall exceeds leaseMs
    C2->>DB: claimBatch (available <= now)<br/>SET lease = UUID_2, available = now + leaseMs
    DB-->>C2: Delivery (id, lease = UUID_2, attempt = 2)
    C1->>DB: ack(id, lease = UUID_1)
    DB-->>C1: 0 rows updated (FENCED / REJECTED)
    Note over C1: Rolls back local idempotent business TX!
    C2->>DB: Business write + consumer_dedup + ack(id, lease = UUID_2)
    DB-->>C2: COMMITTED (Exactly-once DB effect)
```

- **Fencing Token**: Every claim stamps a fresh `lease` UUID and advances `available = clock_timestamp() + lease`. All state mutations (`ack`, `renew`, `retry`, `deadLetter`, `fail`) require `WHERE id=? AND grp=? AND lease=? AND available > now`.
- **Automatic Lease Renewal**: Active `RippleWorker` threads renew their lease every `leaseMillis / 3`.
- **Ordered Head-of-Line Guard**: Ordered deliveries add an anti-join (`NOT EXISTS` earlier unskipped delivery with the same `(topic, ordering)` and smaller `seq`), while PostgreSQL serializes sequence allocation per `(topic, orderKey)` via `pg_advisory_xact_lock(hashtext(topic), hashtext(key))`.

### 3.3 Dual Transaction Paths & Connection-Pool Pitfall

1. **Same-Database Local Transaction (Zero-Overhead Outbox)**:
   - When the host service uses PostgreSQL or MySQL, `JdbcScope` discovers Spring's active JDBC connection via `JdbcTransactionContext` (`ServiceLoader`).
   - **Pitfall Solved**: Connection pools configured with `hikari.auto-commit=false` previously looked identical to an active external transaction on raw `Connection.getAutoCommit()`, risking uncommitted writes or leaked leases. RippleMQ explicitly distinguishes Spring-managed transaction synchronization from pool-level `autoCommit=false`connections.
2. **Cross-System Half-Transactions (`prepare` / `commit` / `rollback` + `TransactionChecker`)**:
   - Prepared rows live in `message_tx` (`PREPARED`) and are invisible to consumers until resolved.
   - `claimCheck` uses `FOR UPDATE SKIP LOCKED` and increments a `checks` counter so stale checker results from an older instance cannot overwrite a newer resolution.

### 3.4 Relational Storage Hot-Path Optimizations

Running an MQ on an RDBMS exposes four classic bottlenecks, each addressed and verified in Phase 15–16:

| Bottleneck | Engineering Solution | Measured Impact (Local PG 17) |
|---|---|---|
| **Dead-letter accumulation slows down live claims** | Partial index `ripple_ready_live(grp, available, id) WHERE NOT dead` | Skips 10,000 dead letters in **0.005ms** (1 buffer hit; total claim `0.76ms`) |
| **MySQL single-topic producer serialization** | Downgraded unordered `lockTopic` on `ripple_catalog` from `FOR UPDATE` to `FOR SHARE` (keeping `FOR UPDATE` only for ordered writes and topic deletion) | Eliminates single-row mutex across concurrent unordered producers |
| **`max-backlog` admission running `COUNT(*)` on every `send()`** | 250ms monotonicity-preserving snapshot cache + local committed delta (`FlowControl`), falling back to live DB query only near capacity | `sendBatch(128)` at 50k backlog jumped from **23,110 → 102,035 msg/s (4.4×)**; P50 dropped **21.0ms → 4.2ms** |
| **Retention `purge()` locking tables on large backlogs** | Chunked `5,000`-row transactions with `FOR UPDATE SKIP LOCKED` + `created_at` indexes | Purges **200,000 rows in 946ms** (~211k rows/s) across 40 small transactions |
| **Shared DB pool starvation under traffic spikes** | `max-storage-in-flight` + `reserve-connections` admission guard + independent read/write circuit breakers | Preserves pool headroom for business queries and message ACKs even during overload |

---

## 4. Honest Operational Boundaries (When NOT to Use RippleMQ)

Being upfront about architectural limits is critical for production reliability:

1. **Ultra-High Throughput Streams (> 50k–100k sustained TPS)**: Every delivery incurs relational WAL/InnoDB redo writes plus `events` trace writes. Use Kafka or Pulsar for log/telemetry streaming.
2. **Deep Backlog on a Single Hot `orderKey`**: Because head-of-line ordering checks `NOT EXISTS (seq < current_seq)` per key, thousands of queued messages on *one* hot `orderKey` degrade claim throughput (~1,160 msg/s at 2,000 msgs across 16 keys). Shard order keys finely (e.g., by `orderId` rather than `tenantId`).
3. **Database Resource Coupling**: MQ traffic shares CPU, IOPS, and connection limits with your host database. Always configure `reserve-connections` and tune PostgreSQL `autovacuum` on `ripple.delivery` and `ripple.replies` as documented in [DEPLOYMENT.md](DEPLOYMENT.md).
