-- Upgrade step 2/3: subscription filter contract column & request-reply table
-- Run once on existing MySQL installations after upgrade-transaction-checks.sql.

ALTER TABLE ripple_sub
    ADD COLUMN contract TEXT;

CREATE TABLE IF NOT EXISTS ripple_replies (
    id      CHAR(36) PRIMARY KEY,
    expires BIGINT   NOT NULL,
    body    LONGTEXT,
    INDEX reply_expiry (expires)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;
