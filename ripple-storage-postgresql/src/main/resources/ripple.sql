-- RippleMQ PostgreSQL Schema (idempotent; safe to run on both fresh and existing databases)

CREATE SCHEMA IF NOT EXISTS ripple;

-- =====================================================================
-- 1. Core messaging tables & indexes
-- =====================================================================

CREATE TABLE IF NOT EXISTS ripple.catalog (
    topic  text PRIMARY KEY,
    policy text NOT NULL DEFAULT 'FULL'
);

CREATE TABLE IF NOT EXISTS ripple.subscription (
    topic    text NOT NULL,
    grp      text NOT NULL,
    contract text,
    PRIMARY KEY (topic, grp)
);

CREATE TABLE IF NOT EXISTS ripple.message (
    id         uuid        PRIMARY KEY,
    seq        bigint      GENERATED ALWAYS AS IDENTITY UNIQUE,
    topic      text        NOT NULL,
    body       text        NOT NULL,
    ordering   text,
    deliver_at timestamptz,
    created_at timestamptz NOT NULL DEFAULT now(),
    sender     text,
    headers    text
);

CREATE TABLE IF NOT EXISTS ripple.delivery (
    id           uuid        REFERENCES ripple.message,
    grp          text        NOT NULL,
    available    timestamptz NOT NULL,
    lease        uuid,
    attempts     int         NOT NULL DEFAULT 0,
    dead         boolean     NOT NULL DEFAULT false,
    skipped      boolean     NOT NULL DEFAULT false,
    failure_type text,
    PRIMARY KEY (id, grp)
);

-- Incremental column additions for existing installations
ALTER TABLE ripple.subscription ADD COLUMN IF NOT EXISTS contract     text;
ALTER TABLE ripple.message      ADD COLUMN IF NOT EXISTS created_at   timestamptz NOT NULL DEFAULT now();
ALTER TABLE ripple.message      ADD COLUMN IF NOT EXISTS sender       text;
ALTER TABLE ripple.message      ADD COLUMN IF NOT EXISTS headers      text;
ALTER TABLE ripple.delivery     ADD COLUMN IF NOT EXISTS dead         boolean     NOT NULL DEFAULT false;
ALTER TABLE ripple.delivery     ADD COLUMN IF NOT EXISTS skipped      boolean     NOT NULL DEFAULT false;
ALTER TABLE ripple.delivery     ADD COLUMN IF NOT EXISTS failure_type text;

-- Backfill topic catalog from legacy rows
INSERT INTO ripple.catalog (topic)
SELECT DISTINCT topic FROM ripple.subscription
ON CONFLICT DO NOTHING;

INSERT INTO ripple.catalog (topic)
SELECT DISTINCT topic FROM ripple.message
ON CONFLICT DO NOTHING;

-- Hot-path & retention indexes
CREATE INDEX IF NOT EXISTS ripple_order             ON ripple.message (topic, ordering, seq);
CREATE INDEX IF NOT EXISTS ripple_message_topic_seq ON ripple.message (topic, seq);
CREATE INDEX IF NOT EXISTS ripple_message_created   ON ripple.message (created_at);
CREATE INDEX IF NOT EXISTS ripple_ready             ON ripple.delivery (grp, available);
CREATE INDEX IF NOT EXISTS ripple_ready_live        ON ripple.delivery (grp, available, id) WHERE NOT dead;

-- =====================================================================
-- 2. Observability, client presence & delivery audit tables
-- =====================================================================

CREATE TABLE IF NOT EXISTS ripple.clients (
    topic    text,
    grp      text,
    instance text,
    stamp    bigint,
    PRIMARY KEY (topic, grp, instance)
);

CREATE TABLE IF NOT EXISTS ripple.events (
    seq    bigserial PRIMARY KEY,
    id     text,
    grp    text,
    action text,
    worker text,
    stamp  bigint
);

CREATE INDEX IF NOT EXISTS events_id           ON ripple.events (id);
CREATE INDEX IF NOT EXISTS ripple_events_stamp ON ripple.events (stamp);

-- =====================================================================
-- 3. Strict sequence, deduplication, half-transactions & request-reply
-- =====================================================================

CREATE TABLE IF NOT EXISTS ripple.sequence_cursor (
    topic      text   NOT NULL,
    grp        text   NOT NULL,
    stream_key text   NOT NULL,
    applied    bigint NOT NULL DEFAULT 0 CHECK (applied >= 0),
    PRIMARY KEY (topic, grp, stream_key)
);

CREATE TABLE IF NOT EXISTS ripple.dedup (
    topic     text         NOT NULL,
    scope_key text         NOT NULL,
    dedup_key varchar(255) NOT NULL,
    id        uuid         NOT NULL REFERENCES ripple.message (id) ON DELETE CASCADE,
    PRIMARY KEY (topic, scope_key, dedup_key)
);

CREATE INDEX IF NOT EXISTS ripple_dedup_id ON ripple.dedup (id);

-- Preserve legacy consumer keys for a full retention window after upgrade
CREATE TABLE IF NOT EXISTS ripple.consumer_dedup (
    topic       text         NOT NULL,
    scope_key   text         NOT NULL,
    dedup_key   varchar(255) NOT NULL,
    id          uuid         NOT NULL,
    recorded_at bigint       NOT NULL,
    PRIMARY KEY (topic, scope_key, dedup_key)
);

CREATE INDEX IF NOT EXISTS consumer_expiry ON ripple.consumer_dedup (recorded_at);

INSERT INTO ripple.consumer_dedup (topic, scope_key, dedup_key, id, recorded_at)
SELECT topic, scope_key, dedup_key, id, (EXTRACT(EPOCH FROM clock_timestamp()) * 1000)::bigint
FROM ripple.dedup
WHERE scope_key LIKE 'C%'
ON CONFLICT DO NOTHING;

CREATE TABLE IF NOT EXISTS ripple.message_tx (
    tx_id        varchar(36) PRIMARY KEY,
    topic        text        NOT NULL,
    body         text,
    order_key    text,
    due          varchar(40),
    headers      text,
    next_check   bigint,
    tx_state     varchar(16) NOT NULL,
    checks       integer     NOT NULL,
    prepared_at  bigint,
    check_base   integer     NOT NULL DEFAULT 0,
    published_id varchar(36)
);

ALTER TABLE ripple.message_tx ADD COLUMN IF NOT EXISTS prepared_at bigint;
ALTER TABLE ripple.message_tx ADD COLUMN IF NOT EXISTS check_base  integer NOT NULL DEFAULT 0;

UPDATE ripple.message_tx
SET prepared_at = (EXTRACT(EPOCH FROM clock_timestamp()) * 1000)::bigint
WHERE prepared_at IS NULL AND tx_state = 'PREPARED';

CREATE INDEX IF NOT EXISTS ripple_tx_due ON ripple.message_tx (topic, tx_state, next_check, tx_id);

CREATE TABLE IF NOT EXISTS ripple.replies (
    id      varchar(36) PRIMARY KEY,
    expires bigint      NOT NULL,
    body    text
);

CREATE INDEX IF NOT EXISTS ripple_reply_expiry ON ripple.replies (expires);

-- =====================================================================
-- 4. Administrative views
-- =====================================================================

CREATE OR REPLACE VIEW ripple.history AS
SELECT id,
       seq,
       topic,
       body,
       ordering,
       sender,
       floor(extract(epoch FROM deliver_at) * 1000)::bigint AS due,
       floor(extract(epoch FROM created_at) * 1000)::bigint AS created,
       headers
FROM ripple.message;

CREATE OR REPLACE VIEW ripple.outstanding AS
SELECT id, topic, seq, grp, dead
FROM ripple.message
JOIN ripple.delivery USING (id);

-- =====================================================================
-- 5. Publish function (per-key advisory lock + fan-out + NOTIFY)
-- =====================================================================

-- Acquire the key lock before allocating a sequence, including in outer transactions.
CREATE OR REPLACE FUNCTION ripple.publish(
    mid       uuid,
    t         text,
    body_text text,
    k         text,
    due       timestamptz
)
RETURNS void
LANGUAGE plpgsql
AS $$
BEGIN
    IF NOT EXISTS (
        SELECT FROM ripple.catalog
        WHERE topic = t AND policy IN ('FULL', 'WRITE')
    ) THEN
        RAISE EXCEPTION 'Topic not writable' USING ERRCODE = 'RP001';
    END IF;

    IF k IS NOT NULL THEN
        PERFORM pg_advisory_xact_lock(hashtext(t), hashtext(k));
    END IF;

    INSERT INTO ripple.message (id, topic, body, ordering, deliver_at, sender, headers)
    VALUES (
        mid,
        t,
        body_text,
        k,
        due,
        current_setting('ripple.sender', true),
        current_setting('ripple.headers', true)
    );

    INSERT INTO ripple.delivery (id, grp, available)
    SELECT mid, grp, coalesce(due, statement_timestamp())
    FROM ripple.subscription
    WHERE topic = t;

    IF NOT FOUND THEN
        RAISE EXCEPTION 'No subscriber for topic %', t USING ERRCODE = 'RP002';
    END IF;

    PERFORM pg_notify('ripple_ready', '');
END;
$$;
