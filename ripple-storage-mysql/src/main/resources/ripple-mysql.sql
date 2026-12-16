CREATE TABLE IF NOT EXISTS ripple_catalog
(
    topic
    VARCHAR
(
    191
) PRIMARY KEY, policy VARCHAR
(
    16
) NOT NULL DEFAULT 'FULL'
    ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE =utf8mb4_0900_bin;
CREATE TABLE IF NOT EXISTS ripple_sub
(
    topic
    VARCHAR
(
    191
), grp VARCHAR
(
    255
), PRIMARY KEY
(
    topic,
    grp
),
    FOREIGN KEY
(
    topic
) REFERENCES ripple_catalog
(
    topic
)
    ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE =utf8mb4_0900_bin;
CREATE TABLE IF NOT EXISTS ripple_history
(
    seq
    BIGINT
    AUTO_INCREMENT
    PRIMARY
    KEY,
    id
    CHAR
(
    36
) NOT NULL UNIQUE,
    topic VARCHAR
(
    191
) NOT NULL, body LONGTEXT, ordering VARCHAR
(
    255
), due BIGINT,
    sender TEXT, created BIGINT NOT NULL, headers LONGTEXT, INDEX
(
    topic,
    seq
)
    ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE =utf8mb4_0900_bin;
CREATE TABLE IF NOT EXISTS ripple_queue
(
    seq
    BIGINT
    AUTO_INCREMENT
    PRIMARY
    KEY,
    id
    CHAR
(
    36
) NOT NULL,
    topic VARCHAR
(
    191
) NOT NULL, grp VARCHAR
(
    255
) NOT NULL, body LONGTEXT,
    ordering VARCHAR
(
    255
), due BIGINT, available BIGINT NOT NULL, lease CHAR
(
    36
),
    attempts INT DEFAULT 0, dead TINYINT DEFAULT 0, skipped TINYINT DEFAULT 0,
    failure_type TEXT, UNIQUE
(
    id,
    grp
), INDEX
(
    topic,
    grp,
    ordering,
    seq
),
    INDEX
(
    topic,
    grp,
    dead,
    available,
    seq
), FOREIGN KEY
(
    id
) REFERENCES ripple_history
(
    id
)
    ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE =utf8mb4_0900_bin;
CREATE TABLE IF NOT EXISTS ripple_clients
(
    topic
    VARCHAR
(
    191
), grp VARCHAR
(
    255
), instance VARCHAR
(
    255
), stamp BIGINT,
    PRIMARY KEY
(
    topic,
    grp,
    instance
)
    ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE =utf8mb4_0900_bin;
CREATE TABLE IF NOT EXISTS ripple_events
(
    seq
    BIGINT
    AUTO_INCREMENT
    PRIMARY
    KEY,
    id
    CHAR
(
    36
), grp VARCHAR
(
    255
),
    action TEXT, worker TEXT, stamp BIGINT, INDEX
(
    id
)
    ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE =utf8mb4_0900_bin;
CREATE TABLE IF NOT EXISTS ripple_sequence_cursor
(
    topic
    VARCHAR
(
    191
), grp VARCHAR
(
    255
), stream_key VARCHAR
(
    255
),
    applied BIGINT NOT NULL DEFAULT 0, PRIMARY KEY
(
    topic,
    grp,
    stream_key
)
    ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE =utf8mb4_0900_bin;
CREATE
OR REPLACE SQL SECURITY INVOKER VIEW ripple_outstanding AS
SELECT q.id, q.topic, h.seq, q.grp, q.dead
FROM ripple_queue q
         JOIN ripple_history h ON q.id = h.id;
