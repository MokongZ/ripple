# Changelog

All notable changes to **RippleMQ** are documented in this file.

## [0.3.0-SNAPSHOT] - Unreleased

### Added
- Startup schema preflight verification (`ripple.storage.verify-schema`, enabled by default) for PostgreSQL and MySQL, failing fast with exact missing tables, columns, views, functions, or indexes and migration script hints.
- GitHub Packages publishing workflow (`.github/workflows/release.yml`) and Maven publication metadata (`developers`, `distributionManagement`).
- Batch dead-letter redrive endpoint (`POST /api/redrive-batch` with `X-Confirm-Batch` guard) and multi-select UI controls in `ripple-console`.

### Fixed
- Fixed `.github/workflows/ci.yml` branch trigger from `main` to `master`.

## [0.2.0] - 2026-12-23

### Added
- **Pluggable Storage Architecture**: ServiceLoader-based `StorageEngine` / `StorageProvider` SPI with `@StorageName` lazy discovery, classloader isolation, and cross-engine contract suite (`ripple-storage-tck`).
- **Multi-Engine Support**:
  - **PostgreSQL 17** (default starter): `FOR UPDATE SKIP LOCKED` lock-free claiming, `LISTEN / NOTIFY` low-latency wakeups, per-key `pg_advisory_xact_lock` ordering, and partial live-queue indexing (`WHERE NOT dead`).
  - **MySQL 8.4 + Optional Redis**: InnoDB-backed `ripple-storage-mysql` and `ripple-spring-boot-starter-mysql`, plus optional `ripple-redis` Pub/Sub wakeup, distributed lock (`StreamLock`), and atomic counters.
  - **SQLite File Mode**: Zero-dependency local file storage (`ripple-storage-file`) with automatic versioned schema migrations (v1 → v9).
- **Transactional & Idempotent Messaging**:
  - Shared Spring JDBC local transaction integration (`@Transactional` direct `send` / `RippleEventBridge.Outbox`).
  - Two-phase half-transaction messages (`prepare` / `commit` / `rollback`) with `TransactionChecker` automatic recovery and manual console resolution.
  - Producer deduplication via `businessKey` and consumer same-transaction JDBC idempotency (`idempotent = true`, JSON path `idempotentKey`).
  - Strict consecutive sequence validation (`strictSequence`) and non-retryable `UnprocessableMessageException`.
- **Advanced Messaging Semantics**:
  - Orthogonal message attributes: normal, per-key ordered (`BLOCK` / `SKIP`), delayed (`at` / `cancel` / `reschedule`), and RocketMQ-style 16-level backoff retries.
  - Cluster and instance-isolated broadcast consumption (`@RippleListener(broadcast = true)`).
  - Multi-tag union filtering (`tag` / `tags`) and header attribute selector expressions (`selector`).
  - Batch send (`sendBatch` / `sendBatchAsync`), batch manual pull (`RippleConsumer.receive`), synchronous/asynchronous Request-Reply (`request` / `reply`), optional GZIP payload compression, and point-in-time / offset history replay (`reset` / `resetAt` / `resetTopic`).
- **Flow Control & Overload Protection**:
  - Fixed-window rate limiting (global, per-topic, and cross-topic per-group QPS).
  - Async send backpressure (`max-async`), storage concurrency & HikariCP connection-pool reserve protection (`max-storage-in-flight`, `reserve-connections`), sampled backlog admission guard (`max-backlog`), independent read/write circuit breakers, and runtime dynamic concurrency resizing (`broker.resize`).
- **Observability & Standalone Console**:
  - Micrometer / Prometheus metrics (`ripple_events_total`, `ripple_delivery_seconds`, `ripple_backlog`, `ripple_transaction_*`, `ripple_flow_*`), Prometheus alert rules (`monitoring/ripple.rules.yml`), and automatic `RippleTrace` propagation.
  - Standalone loopback-only Web console (`ripple-console`) with bearer-token authentication, payload privacy isolation, metadata search by `businessKey` / `traceId`, delivery trace inspection, and separately gated DLQ redrive & half-transaction decisions.
- **Benchmarking, Reliability & Release Gates**:
  - Standalone `ripple-benchmark` suite (throughput, high-backlog catch-up, Request-Reply, and `--mode=soak` leak/convergence verification) plus zero-config `bench.sh`.
  - Multi-JVM ordered competition and real PostgreSQL `pg_ctl stop/start` self-healing tests (`MultiProcessRecoveryTest`).
  - Unified Maven BOM (`ripple-bom`), module boundary tests (`ArchitectureTest`), binary API compatibility checker (`release/check_api.py`), local RC rehearsal (`release/rehearse.py`), GitHub Actions PG 17 + MySQL 8.4 + Redis 7 CI matrix, and production operations guide (`DEPLOYMENT.md`).

### Changed & Fixed
- Downgraded MySQL unordered topic writes from `FOR UPDATE` to `FOR SHARE` on `ripple_catalog` to eliminate single-topic producer serialization.
- Converted PostgreSQL and MySQL `purge()` to 5,000-row chunked transactions (`FOR UPDATE SKIP LOCKED` on PostgreSQL) to prevent WAL/undo spikes on large retention cleanups.
- Replaced per-write full-table backlog counts with a 250ms monotonicity-preserving snapshot cache + local commit delta in `FlowControl`.
- Separated HikariCP `autoCommit=false` connection-pool defaults from active Spring-managed transactions via `JdbcTransactionContext` SPI.
- Enforced strict Checkstyle rules across all modules (mandatory braces, explicit types instead of `var`, no inline fully-qualified class names).

## [0.1.0] - Initial Prototype
- Initial Java 17 + Spring Boot 3 brokerless, database-backed message queue prototype with PostgreSQL and SQLite storage plugins, `@RippleListener`, lease renewal, retries, dead-letter queue, and `LISTEN / NOTIFY`.
