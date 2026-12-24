-- RippleMQ MySQL 8.4 Schema (fresh installations)
-- For existing installations, apply in order:
--   1. upgrade-transaction-checks.sql
--   2. upgrade-phase13.sql
--   3. upgrade-phase15.sql

-- =====================================================================
-- 1. Core messaging tables & indexes
-- =====================================================================

CREATE TABLE IF NOT EXISTS ripple_catalog (
    topic  VARCHAR(191) PRIMARY KEY,
    policy VARCHAR(16)  NOT NULL DEFAULT 'FULL'
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;

CREATE TABLE IF NOT EXISTS ripple_sub (
    topic    VARCHAR(191) NOT NULL,
    grp      VARCHAR(255) NOT NULL,
    contract TEXT,
    PRIMARY KEY (topic, grp),
    FOREIGN KEY (topic) REFERENCES ripple_catalog (topic)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;

CREATE TABLE IF NOT EXISTS ripple_history (
    seq      BIGINT       AUTO_INCREMENT PRIMARY KEY,
    id       CHAR(36)     NOT NULL UNIQUE,
    topic    VARCHAR(191) NOT NULL,
    body     LONGTEXT,
    ordering VARCHAR(255),
    due      BIGINT,
    sender   TEXT,
    created  BIGINT       NOT NULL,
    headers  LONGTEXT,
    INDEX (topic, seq),
    INDEX history_created (created)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;

CREATE TABLE IF NOT EXISTS ripple_queue (
    seq          BIGINT       AUTO_INCREMENT PRIMARY KEY,
    id           CHAR(36)     NOT NULL,
    topic        VARCHAR(191) NOT NULL,
    grp          VARCHAR(255) NOT NULL,
    body         LONGTEXT,
    ordering     VARCHAR(255),
    due          BIGINT,
    available    BIGINT       NOT NULL,
    lease        CHAR(36),
    attempts     INT          DEFAULT 0,
    dead         TINYINT      DEFAULT 0,
    skipped      TINYINT      DEFAULT 0,
    failure_type TEXT,
    UNIQUE (id, grp),
    INDEX (topic, grp, ordering, seq),
    INDEX (topic, grp, dead, available, seq),
    FOREIGN KEY (id) REFERENCES ripple_history (id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;

-- =====================================================================
-- 2. Observability, client presence & delivery audit tables
-- =====================================================================

CREATE TABLE IF NOT EXISTS ripple_clients (
    topic    VARCHAR(191) NOT NULL,
    grp      VARCHAR(255) NOT NULL,
    instance VARCHAR(255) NOT NULL,
    stamp    BIGINT,
    PRIMARY KEY (topic, grp, instance)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;

CREATE TABLE IF NOT EXISTS ripple_events (
    seq    BIGINT       AUTO_INCREMENT PRIMARY KEY,
    id     CHAR(36),
    grp    VARCHAR(255),
    action TEXT,
    worker TEXT,
    stamp  BIGINT,
    INDEX (id),
    INDEX events_stamp (stamp)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;

-- =====================================================================
-- 3. Strict sequence, deduplication, half-transactions & request-reply
-- =====================================================================

CREATE TABLE IF NOT EXISTS ripple_sequence_cursor (
    topic      VARCHAR(191) NOT NULL,
    grp        VARCHAR(255) NOT NULL,
    stream_key VARCHAR(255) NOT NULL,
    applied    BIGINT       NOT NULL DEFAULT 0,
    PRIMARY KEY (topic, grp, stream_key)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;

CREATE TABLE IF NOT EXISTS ripple_dedup (
    topic     VARCHAR(191) NOT NULL,
    scope_key VARCHAR(256) NOT NULL,
    dedup_key VARCHAR(255) NOT NULL,
    id        CHAR(36)     NOT NULL,
    PRIMARY KEY (topic, scope_key, dedup_key),
    FOREIGN KEY (id) REFERENCES ripple_history (id) ON DELETE CASCADE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;

-- Preserve legacy consumer keys for a full retention window after upgrade
CREATE TABLE IF NOT EXISTS ripple_consumer_dedup (
    topic       VARCHAR(191) NOT NULL,
    scope_key   VARCHAR(256) NOT NULL,
    dedup_key   VARCHAR(255) NOT NULL,
    id          CHAR(36)     NOT NULL,
    recorded_at BIGINT       NOT NULL,
    PRIMARY KEY (topic, scope_key, dedup_key),
    INDEX consumer_expiry (recorded_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;

INSERT INTO ripple_consumer_dedup (topic, scope_key, dedup_key, id, recorded_at)
SELECT topic, scope_key, dedup_key, id, UNIX_TIMESTAMP(CURRENT_TIMESTAMP(3)) * 1000
FROM ripple_dedup
WHERE scope_key LIKE 'C%'
ON DUPLICATE KEY UPDATE recorded_at = ripple_consumer_dedup.recorded_at;

CREATE TABLE IF NOT EXISTS ripple_message_tx (
    tx_id        VARCHAR(36)  PRIMARY KEY,
    topic        VARCHAR(191) NOT NULL,
    body         LONGTEXT,
    order_key    VARCHAR(255),
    due          VARCHAR(40),
    headers      LONGTEXT,
    next_check   BIGINT,
    tx_state     VARCHAR(16)  NOT NULL,
    checks       INTEGER      NOT NULL,
    prepared_at  BIGINT,
    check_base   INTEGER      NOT NULL DEFAULT 0,
    published_id VARCHAR(36),
    INDEX tx_due (topic, tx_state, next_check, tx_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;

CREATE TABLE IF NOT EXISTS ripple_replies (
    id      CHAR(36) PRIMARY KEY,
    expires BIGINT   NOT NULL,
    body    LONGTEXT,
    INDEX reply_expiry (expires)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;

-- =====================================================================
-- 4. Administrative views
-- =====================================================================

CREATE OR REPLACE SQL SECURITY INVOKER VIEW ripple_outstanding AS
SELECT q.id, q.topic, h.seq, q.grp, q.dead
FROM ripple_queue q
JOIN ripple_history h ON q.id = h.id;
