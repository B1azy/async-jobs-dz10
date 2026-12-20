-- Shared database for the DЗ-12 extension.
-- DЗ-10 remains available as the previous Git commit/tag without PostgreSQL.

CREATE TABLE IF NOT EXISTS jobs (
    id              TEXT PRIMARY KEY,
    topic           TEXT NOT NULL,
    status          TEXT NOT NULL DEFAULT 'ACCEPTED',
    result          TEXT,
    created_at      TIMESTAMPTZ NOT NULL,
    completed_at    TIMESTAMPTZ
);

CREATE TABLE IF NOT EXISTS reservations (
    job_id          TEXT PRIMARY KEY REFERENCES jobs(id) ON DELETE CASCADE,
    status          TEXT NOT NULL CHECK (status IN ('RESERVED', 'RELEASED')),
    reserved_at     TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    released_at     TIMESTAMPTZ
);

CREATE TABLE IF NOT EXISTS job_failures (
    job_id          TEXT PRIMARY KEY REFERENCES jobs(id) ON DELETE CASCADE,
    reason          TEXT NOT NULL,
    failed_at       TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS job_results (
    job_id          TEXT PRIMARY KEY REFERENCES jobs(id) ON DELETE CASCADE,
    result          TEXT NOT NULL,
    status          TEXT NOT NULL DEFAULT 'VALID' CHECK (status IN ('VALID', 'INVALIDATED')),
    completed_at    TIMESTAMPTZ NOT NULL
);

-- Idempotency key is (consumer_name, event_id): each consumer may process
-- the same event once, independently from other consumers.
CREATE TABLE IF NOT EXISTS processed_events (
    consumer_name   TEXT NOT NULL,
    event_id        TEXT NOT NULL,
    processed_at    TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (consumer_name, event_id)
);

-- Transactional outbox: the local fact and this row are written in one DB tx.
CREATE TABLE IF NOT EXISTS outbox (
    id              TEXT PRIMARY KEY,
    producer        TEXT NOT NULL,
    event_type      TEXT NOT NULL,
    destination     TEXT NOT NULL,
    payload         JSONB NOT NULL,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    published_at    TIMESTAMPTZ
);

CREATE INDEX IF NOT EXISTS idx_outbox_pending
    ON outbox (producer, created_at)
    WHERE published_at IS NULL;

CREATE INDEX IF NOT EXISTS idx_outbox_job_completed
    ON outbox ((payload ->> 'id'), event_type);
