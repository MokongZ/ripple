-- Upgrade step 1/3: half-transaction check tracking columns
-- Run once on existing MySQL installations before starting upgraded nodes.

ALTER TABLE ripple_message_tx
    ADD COLUMN prepared_at BIGINT,
    ADD COLUMN check_base  INTEGER NOT NULL DEFAULT 0;

UPDATE ripple_message_tx
SET prepared_at = UNIX_TIMESTAMP(CURRENT_TIMESTAMP(3)) * 1000
WHERE prepared_at IS NULL AND tx_state = 'PREPARED';
