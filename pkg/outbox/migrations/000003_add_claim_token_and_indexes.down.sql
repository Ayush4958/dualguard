DROP INDEX IF EXISTS idx_outbox_events_aggregate_active;
DROP INDEX IF EXISTS idx_outbox_events_pending;

CREATE INDEX idx_outbox_events_pending
ON outbox_events (next_retry_at ASC, created_at ASC)
WHERE status = 'PENDING';

ALTER TABLE outbox_events
    DROP COLUMN IF EXISTS claim_token;
