ALTER TABLE outbox_events
    ADD COLUMN IF NOT EXISTS claimed_at TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS next_retry_at TIMESTAMPTZ NOT NULL DEFAULT NOW();

DROP INDEX IF EXISTS idx_outbox_events_pending;

-- Partial index tuned for relay polling queries with backoff scheduling.
CREATE INDEX idx_outbox_events_pending
ON outbox_events (next_retry_at ASC, created_at ASC)
WHERE status = 'PENDING';

-- Tiny partial index for fast stale-lease recovery after relay crashes.
CREATE INDEX idx_outbox_events_inflight
ON outbox_events (claimed_at ASC)
WHERE status = 'IN_FLIGHT';

-- Partial index for bounded compaction deletes without scanning active rows.
CREATE INDEX idx_outbox_events_published
ON outbox_events (published_at ASC)
WHERE status = 'PUBLISHED';
