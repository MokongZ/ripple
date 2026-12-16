CREATE SCHEMA IF NOT EXISTS ripple;
CREATE TABLE IF NOT EXISTS ripple.subscription
(
    topic
    text
    NOT
    NULL,
    grp
    text
    NOT
    NULL,
    PRIMARY
    KEY
(
    topic,
    grp
)
    );
CREATE TABLE IF NOT EXISTS ripple.message
(
    id
    uuid
    PRIMARY
    KEY,
    seq
    bigint
    GENERATED
    ALWAYS AS
    IDENTITY
    UNIQUE,
    topic
    text
    NOT
    NULL,
    body
    text
    NOT
    NULL,
    ordering
    text,
    deliver_at
    timestamptz
);
CREATE INDEX IF NOT EXISTS ripple_order ON ripple.message(topic, ordering, seq);
CREATE TABLE IF NOT EXISTS ripple.delivery
(
    id
    uuid
    REFERENCES
    ripple
    .
    message,
    grp
    text
    NOT
    NULL,
    available
    timestamptz
    NOT
    NULL,
    lease
    uuid,
    attempts
    int
    NOT
    NULL
    DEFAULT
    0,
    PRIMARY
    KEY
(
    id,
    grp
)
    );
ALTER TABLE ripple.delivery
    ADD COLUMN IF NOT EXISTS dead boolean NOT NULL DEFAULT false;
ALTER TABLE ripple.message
    ADD COLUMN IF NOT EXISTS created_at timestamptz NOT NULL DEFAULT now();
CREATE INDEX IF NOT EXISTS ripple_ready ON ripple.delivery(grp,available);

CREATE TABLE IF NOT EXISTS ripple.catalog
(
    topic
    TEXT
    PRIMARY
    KEY,
    policy
    TEXT
    NOT
    NULL
    DEFAULT
    'FULL'
);
CREATE TABLE IF NOT EXISTS ripple.clients
(
    topic
    TEXT,
    grp
    TEXT,
    instance
    TEXT,
    stamp
    BIGINT,
    PRIMARY
    KEY
(
    topic,
    grp,
    instance
));
CREATE TABLE IF NOT EXISTS ripple.events
(
    seq
    BIGSERIAL
    PRIMARY
    KEY,
    id
    TEXT,
    grp
    TEXT,
    action
    TEXT,
    worker
    TEXT,
    stamp
    BIGINT
);
CREATE INDEX IF NOT EXISTS events_id ON ripple.events(id);
ALTER TABLE ripple.message
    ADD COLUMN IF NOT EXISTS sender text;
ALTER TABLE ripple.message
    ADD COLUMN IF NOT EXISTS headers text;
INSERT INTO ripple.catalog(topic)
SELECT DISTINCT topic
FROM ripple.subscription ON CONFLICT DO NOTHING;
INSERT INTO ripple.catalog(topic)
SELECT DISTINCT topic
FROM ripple.message ON CONFLICT DO NOTHING;
CREATE
OR REPLACE VIEW ripple.history AS
SELECT id,
       seq,
       topic,
       body,
       ordering,
       sender,
       floor(extract(epoch FROM deliver_at) * 1000)::bigint AS due, floor(extract(epoch FROM created_at) * 1000)::bigint AS created,headers
FROM ripple.message;
CREATE
OR REPLACE VIEW ripple.outstanding AS
SELECT id, topic, seq, grp, dead
FROM ripple.message
         JOIN ripple.delivery USING (id);

-- Acquire the key lock before allocating a sequence, including in outer transactions.
CREATE
OR REPLACE FUNCTION ripple.publish(mid uuid, t text, body_text text, k text, due timestamptz)
RETURNS void LANGUAGE plpgsql AS $$
BEGIN
    IF
NOT EXISTS(SELECT FROM ripple.catalog WHERE topic=t AND policy IN ('FULL','WRITE')) THEN
        RAISE EXCEPTION 'Topic not writable';
END IF;
    IF
k IS NOT NULL THEN
        PERFORM pg_advisory_xact_lock(hashtext(t), hashtext(k));
END IF;
INSERT INTO ripple.message(id, topic, body, ordering, deliver_at, sender, headers)
VALUES (mid, t, body_text, k, due, current_setting('ripple.sender', true), current_setting('ripple.headers', true));
INSERT INTO ripple.delivery(id, grp, available)
SELECT mid, grp, coalesce(due, statement_timestamp())
FROM ripple.subscription
WHERE topic = t;
IF
NOT FOUND THEN RAISE EXCEPTION 'No subscriber for topic %', t;
END IF;
    PERFORM
pg_notify('ripple_ready', '');
END;
$$;

ALTER TABLE ripple.delivery
    ADD COLUMN IF NOT EXISTS skipped boolean NOT NULL DEFAULT false;
ALTER TABLE ripple.delivery
    ADD COLUMN IF NOT EXISTS failure_type text;

CREATE TABLE IF NOT EXISTS ripple.sequence_cursor
(
    topic
    text
    NOT
    NULL,
    grp
    text
    NOT
    NULL,
    stream_key
    text
    NOT
    NULL,
    applied
    bigint
    NOT
    NULL
    DEFAULT
    0
    CHECK
(
    applied
    >=
    0
),
    PRIMARY KEY
(
    topic,
    grp,
    stream_key
)
    );
