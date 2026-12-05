CREATE TABLE IF NOT EXISTS idempotency_keys (
    key          VARCHAR(255) NOT NULL,
    handler_name VARCHAR(255) NOT NULL,
    created_at   TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    expires_at   TIMESTAMPTZ  NOT NULL,
    PRIMARY KEY (key, handler_name)
);

-- Index for bounded TTL pruning of expired deduplication keys.
CREATE INDEX IF NOT EXISTS idx_idempotency_keys_expires_at
ON idempotency_keys (expires_at ASC);
