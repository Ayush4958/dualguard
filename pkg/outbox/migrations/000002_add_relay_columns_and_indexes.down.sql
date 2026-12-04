DROP INDEX IF EXISTS idx_outbox_events_published;
DROP INDEX IF EXISTS idx_outbox_events_inflight;
DROP INDEX IF EXISTS idx_outbox_events_pending;

CREATE INDEX idx_outbox_events_pending
ON outbox_events (created_at ASC)
WHERE status = 'PENDING';

ALTER TABLE outbox_events
    DROP COLUMN IF EXISTS next_retry_at,
    DROP COLUMN IF EXISTS claimed_at;
