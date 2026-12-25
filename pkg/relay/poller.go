package relay

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"sort"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Ayush4958/dualguard/pkg/event"
)

// OutboxRecord pairs an event envelope with its retry count and per-claim fencing token.
type OutboxRecord struct {
	Envelope   event.Envelope
	RetryCount int
	ClaimToken uuid.UUID
}

// Poller claims pending outbox batches without blocking concurrent workers
// and recovers stale IN_FLIGHT leases left behind by crashed relays.
type Poller interface {
	ClaimBatch(ctx context.Context, limit int) ([]OutboxRecord, error)
	ReclaimStale(ctx context.Context, claimTimeout time.Duration, limit int) (int64, error)
}

type pgxPoller struct {
	pool         *pgxpool.Pool
	queryTimeout time.Duration
	claimQuery   string
	reclaimQuery string
}

// NewPoller constructs a PostgreSQL-backed Poller using FOR UPDATE SKIP LOCKED
// with best-effort per-aggregate ordering. Use NewPollerWithConfig to enable
// strict per-aggregate ordering.
func NewPoller(pool *pgxpool.Pool, tableName string, queryTimeout time.Duration) (Poller, error) {
	cfg := DefaultConfig()
	cfg.TableName = tableName
	if queryTimeout > 0 {
		cfg.QueryTimeout = queryTimeout
	}
	return NewPollerWithConfig(pool, cfg)
}

// NewPollerWithConfig constructs a PostgreSQL-backed Poller using the supplied Config.
func NewPollerWithConfig(pool *pgxpool.Pool, cfg Config) (Poller, error) {
	if pool == nil {
		return nil, fmt.Errorf("relay: connection pool is nil")
	}
	sanitized, err := sanitizeTableName(cfg.TableName)
	if err != nil {
		return nil, err
	}
	queryTimeout := cfg.QueryTimeout
	if queryTimeout <= 0 {
		queryTimeout = DefaultQueryTimeout
	}

	var claimQuery string
	if cfg.StrictAggregateOrdering {
		claimQuery = fmt.Sprintf(`
			WITH claimed AS (
				SELECT o.id
				FROM %s AS o
				WHERE o.status = 'PENDING'
				  AND o.next_retry_at <= NOW()
				  AND NOT EXISTS (
					  SELECT 1
					  FROM %s AS earlier
					  WHERE earlier.aggregate_type = o.aggregate_type
					    AND earlier.aggregate_id = o.aggregate_id
					    AND earlier.status IN ('PENDING', 'IN_FLIGHT')
					    AND (
							earlier.created_at < o.created_at
							OR (earlier.created_at = o.created_at AND earlier.id < o.id)
					    )
				  )
				ORDER BY o.created_at ASC, o.id ASC
				LIMIT $1
				FOR UPDATE OF o SKIP LOCKED
			)
			UPDATE %s AS o
			SET status = 'IN_FLIGHT', claimed_at = NOW(), claim_token = $2
			FROM claimed
			WHERE o.id = claimed.id
			RETURNING o.id, o.aggregate_type, o.aggregate_id, o.event_type,
			          o.payload, o.headers, o.created_at, o.retry_count, o.claim_token
		`, sanitized, sanitized, sanitized)
	} else {
		claimQuery = fmt.Sprintf(`
			WITH claimed AS (
				SELECT id
				FROM %s
				WHERE status = 'PENDING' AND next_retry_at <= NOW()
				ORDER BY created_at ASC, id ASC
				LIMIT $1
				FOR UPDATE SKIP LOCKED
			)
			UPDATE %s AS o
			SET status = 'IN_FLIGHT', claimed_at = NOW(), claim_token = $2
			FROM claimed
			WHERE o.id = claimed.id
			RETURNING o.id, o.aggregate_type, o.aggregate_id, o.event_type,
			          o.payload, o.headers, o.created_at, o.retry_count, o.claim_token
		`, sanitized, sanitized)
	}

	reclaimQuery := fmt.Sprintf(`
		WITH stale AS (
			SELECT id
			FROM %s
			WHERE status = 'IN_FLIGHT'
			  AND claimed_at < NOW() - ($1::bigint * INTERVAL '1 microsecond')
			LIMIT $2
			FOR UPDATE SKIP LOCKED
		)
		UPDATE %s AS o
		SET status = 'PENDING', claimed_at = NULL, claim_token = NULL
		FROM stale
		WHERE o.id = stale.id
	`, sanitized, sanitized)

	return &pgxPoller{
		pool:         pool,
		queryTimeout: queryTimeout,
		claimQuery:   claimQuery,
		reclaimQuery: reclaimQuery,
	}, nil
}

// ClaimBatch atomically transitions up to limit eligible PENDING rows to IN_FLIGHT
// with a fresh fencing token and returns them sorted chronologically.
//
// With default multi-worker settings (StrictAggregateOrdering=false), ordering
// per aggregate is best-effort because parallel workers or retried rows can
// overtake each other. Enable WithStrictAggregateOrdering(true) when strict
// causal ordering per aggregate is required.
func (p *pgxPoller) ClaimBatch(ctx context.Context, limit int) ([]OutboxRecord, error) {
	if limit <= 0 {
		return nil, nil
	}

	claimToken, err := uuid.NewV7()
	if err != nil {
		return nil, fmt.Errorf("relay: generate claim token: %w", err)
	}

	queryCtx, cancel := context.WithTimeout(ctx, p.queryTimeout)
	defer cancel()

	rows, err := p.pool.Query(queryCtx, p.claimQuery, limit, claimToken)
	if err != nil {
		return nil, fmt.Errorf("relay: claim batch: %w", err)
	}
	defer rows.Close()

	var records []OutboxRecord
	for rows.Next() {
		var (
			rec        OutboxRecord
			payloadRaw []byte
			headersRaw []byte
		)
		if err := rows.Scan(
			&rec.Envelope.ID,
			&rec.Envelope.AggregateType,
			&rec.Envelope.AggregateID,
			&rec.Envelope.EventType,
			&payloadRaw,
			&headersRaw,
			&rec.Envelope.CreatedAt,
			&rec.RetryCount,
			&rec.ClaimToken,
		); err != nil {
			return nil, fmt.Errorf("relay: scan claimed row: %w", err)
		}
		rec.Envelope.Payload = json.RawMessage(payloadRaw)

		rec.Envelope.CreatedAt = rec.Envelope.CreatedAt.UTC()
		rec.Envelope.Headers = make(map[string]string)
		if len(headersRaw) > 0 && string(headersRaw) != "null" {
			if err := json.Unmarshal(headersRaw, &rec.Envelope.Headers); err != nil {
				return nil, fmt.Errorf("relay: unmarshal headers for %s: %w", rec.Envelope.ID, err)
			}
		}

		records = append(records, rec)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("relay: iterate claimed rows: %w", err)
	}

	// PostgreSQL UPDATE...RETURNING does not guarantee CTE sort order.
	// Re-sort chronologically (with UUIDv7 byte tie-breaker) so rows within the
	// batch are dispatched to Kafka in emission order.
	sort.Slice(records, func(i, j int) bool {
		if !records[i].Envelope.CreatedAt.Equal(records[j].Envelope.CreatedAt) {
			return records[i].Envelope.CreatedAt.Before(records[j].Envelope.CreatedAt)
		}
		return bytes.Compare(records[i].Envelope.ID[:], records[j].Envelope.ID[:]) < 0
	})

	return records, nil
}

// ReclaimStale resets IN_FLIGHT rows whose claim lease exceeded claimTimeout
// back to PENDING so they can be picked up after a worker crash.
func (p *pgxPoller) ReclaimStale(ctx context.Context, claimTimeout time.Duration, limit int) (int64, error) {
	if limit <= 0 {
		limit = DefaultBatchSize
	}

	queryCtx, cancel := context.WithTimeout(ctx, p.queryTimeout)
	defer cancel()

	tag, err := p.pool.Exec(queryCtx, p.reclaimQuery, intervalMicros(claimTimeout), limit)
	if err != nil {
		return 0, fmt.Errorf("relay: reclaim stale rows: %w", err)
	}
	return tag.RowsAffected(), nil
}
