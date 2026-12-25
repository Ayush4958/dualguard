-- Add per-claim fencing token so stale/zombie relay workers cannot overwrite
-- a newer lease or revert a PUBLISHED row back to PENDING/FAILED.
ALTER TABLE outbox_events
    ADD COLUMN IF NOT EXISTS claim_token UUID;

-- Align pending index order with ClaimBatch's ORDER BY (created_at ASC, id ASC)
-- and INCLUDE next_retry_at so skipped backed-off rows avoid heap fetches.
DROP INDEX IF EXISTS idx_outbox_events_pending;

CREATE INDEX idx_outbox_events_pending
ON outbox_events (created_at ASC, id ASC)
INCLUDE (next_retry_at)
WHERE status = 'PENDING';

-- Support optional strict per-aggregate ordering checks (NOT EXISTS earlier active row).
CREATE INDEX IF NOT EXISTS idx_outbox_events_aggregate_active
ON outbox_events (aggregate_type, aggregate_id, created_at ASC, id ASC)
WHERE status IN ('PENDING', 'IN_FLIGHT');
