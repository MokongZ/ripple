# Contributing to RippleMQ

Thank you for your interest in contributing to **RippleMQ**! RippleMQ aims to stay lean, predictable, and operationally simple—a brokerless, database-backed message queue that teams can run directly inside their Spring Boot applications without operating a separate broker cluster.

---

## Design Guardrails

Before proposing a large feature, please keep RippleMQ's core scope in mind:
1. **Brokerless & Lightweight First**: Core modules (`ripple-api`, `ripple-spi`, `ripple-core`, `ripple-client`, `ripple-storage-jdbc`) must never depend on Spring or require a standalone broker, NameServer, or proxy process.
2. **Strict Module Boundaries**: Enforced automatically by `ArchitectureTest`. Storage plugins must not depend on `ripple-core` or on each other.
3. **Binary API Stability**: Public and protected signatures in SDK modules are checked against `release/api-3f3f761.txt` via `python3 release/check_api.py`. Never remove existing public signatures or add abstract methods without defaults to published interfaces.

---

## Prerequisites

- **JDK 17** (including `javap`)
- **Maven 3.9+**
- **Python 3.9+** (for `release/check_api.py` and `release/rehearse.py`)
- **PostgreSQL 17** CLI tools (`initdb`, `pg_ctl`, `psql`) for local integration tests (`verify.sh` and `bench.sh`)
- *(Optional)* Isolated **MySQL 8.4** and **Redis 7** instances if running `MysqlTest` locally (executed automatically in GitHub Actions CI)

---

## Local Verification Commands

1. **Zero-dependency SQLite smoke demo**:
   ```bash
   bash demo.sh
   ```
2. **Full build, Checkstyle, unit + PostgreSQL integration tests**:
   ```bash
   bash verify.sh verify
   ```
3. **SDK binary compatibility check**:
   ```bash
   python3 release/check_api.py
   ```
4. **Local PostgreSQL benchmark & soak verification**:
   ```bash
   bash bench.sh --mode=all --messages=5000 --notifications=true
   bash bench.sh --mode=soak --soak-seconds=15 --soak-interval-seconds=5 --notifications=true
   ```

---

## Coding Standards (Enforced by Maven Checkstyle)

`checkstyle.xml` runs during `mvn validate` across all `src/main/java` and `src/test/java` files:
1. **Mandatory Braces (`NeedBraces`)**: Every `if`, `else`, `for`, `while`, and `do-while` block must use `{ ... }`.
2. **No `var`**: Always declare explicit Java types.
3. **No Inline Fully-Qualified Type Names**: Import types at the top of the file and use their simple names in code bodies.

---

## Storage Plugin Changes

- Any behavioral change to a storage engine must be covered in `ripple-storage-tck` (`StoreContract`, `AdminContract`, `TransactionContract`) so PostgreSQL, MySQL, and SQLite remain semantically consistent.
- Schema changes must preserve online/incremental upgrade paths (`ripple.sql` idempotency for PostgreSQL, `upgrade-*.sql` for MySQL, and `SCHEMA_VERSION` migration step in `FileStorage` for SQLite).
