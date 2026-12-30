CREATE TABLE recordings (
    id          UUID PRIMARY KEY,
    name        TEXT UNIQUE,
    spec        JSONB NOT NULL,
    state       TEXT NOT NULL CHECK (state IN ('recording', 'stopped')),
    origin      TEXT NOT NULL CHECK (origin IN ('api', 'config', 'cli')),
    created_at  TIMESTAMPTZ NOT NULL,
    stopped_at  TIMESTAMPTZ
);

CREATE TABLE recording_events (
    recording_id  UUID NOT NULL REFERENCES recordings (id) ON DELETE CASCADE,
    seq           BIGINT NOT NULL,
    cache_id      TEXT NOT NULL,
    event_type    TEXT NOT NULL,
    item_key      TEXT,
    item_value    TEXT,
    request_id    TEXT,
    received_at   TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (recording_id, seq)
);
