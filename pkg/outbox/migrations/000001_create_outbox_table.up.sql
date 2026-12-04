CREATE TABLE IF NOT EXISTS outbox_events (
    id              UUID            PRIMARY KEY,
    aggregate_type  VARCHAR(255)    NOT NULL,
    aggregate_id    VARCHAR(255)    NOT NULL,
    event_type      VARCHAR(255)    NOT NULL,
    payload         JSONB           NOT NULL,
    headers         JSONB           NOT NULL DEFAULT '{}'::jsonb,
    status          VARCHAR(32)     NOT NULL DEFAULT 'PENDING',
    retry_count     INT             NOT NULL DEFAULT 0,
    last_error      TEXT,
    created_at      TIMESTAMPTZ     NOT NULL DEFAULT NOW(),
    published_at    TIMESTAMPTZ
);

-- Partial index tuned for relay polling queries.
-- Only indexes rows with status = 'PENDING', ordered by creation time.
-- This keeps the index small and append-only under normal write patterns.
CREATE INDEX idx_outbox_events_pending
ON outbox_events (created_at ASC)
WHERE status = 'PENDING';
