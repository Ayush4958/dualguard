package relay

import (
	"context"
	"encoding/json"
	"fmt"
	"sort"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Ayush4958/dualguard/pkg/event"
)

// OutboxRecord pairs an event envelope with its current retry attempt count.
type OutboxRecord struct {
	Envelope   event.Envelope
	RetryCount int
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

// NewPoller constructs a PostgreSQL-backed Poller using FOR UPDATE SKIP LOCKED.
func NewPoller(pool *pgxpool.Pool, tableName string, queryTimeout time.Duration) (Poller, error) {
	if pool == nil {
		return nil, fmt.Errorf("relay: connection pool is nil")
	}
	sanitized, err := sanitizeTableName(tableName)
	if err != nil {
		return nil, err
	}
	if queryTimeout <= 0 {
		queryTimeout = DefaultQueryTimeout
	}

	claimQuery := fmt.Sprintf(`
		WITH claimed AS (
			SELECT id
			FROM %s
			WHERE status = 'PENDING' AND next_retry_at <= NOW()
			ORDER BY created_at ASC, id ASC
			LIMIT $1
			FOR UPDATE SKIP LOCKED
		)
		UPDATE %s AS o
		SET status = 'IN_FLIGHT', claimed_at = NOW()
		FROM claimed
		WHERE o.id = claimed.id
		RETURNING o.id, o.aggregate_type, o.aggregate_id, o.event_type,
		          o.payload, o.headers, o.created_at, o.retry_count
	`, sanitized, sanitized)

	reclaimQuery := fmt.Sprintf(`
		WITH stale AS (
			SELECT id
			FROM %s
			WHERE status = 'IN_FLIGHT'
			  AND claimed_at < NOW() - ($1::bigint * INTERVAL '1 millisecond')
			LIMIT $2
			FOR UPDATE SKIP LOCKED
		)
		UPDATE %s AS o
		SET status = 'PENDING', claimed_at = NULL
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
// and returns them ordered chronologically so per-aggregate ordering is preserved.
func (p *pgxPoller) ClaimBatch(ctx context.Context, limit int) ([]OutboxRecord, error) {
	if limit <= 0 {
		return nil, nil
	}

	queryCtx, cancel := context.WithTimeout(ctx, p.queryTimeout)
	defer cancel()

	rows, err := p.pool.Query(queryCtx, p.claimQuery, limit)
	if err != nil {
		return nil, fmt.Errorf("relay: claim batch: %w", err)
	}
	defer rows.Close()

	var records []OutboxRecord
	for rows.Next() {
		var (
			rec        OutboxRecord
			headersRaw []byte
		)
		if err := rows.Scan(
			&rec.Envelope.ID,
			&rec.Envelope.AggregateType,
			&rec.Envelope.AggregateID,
			&rec.Envelope.EventType,
			&rec.Envelope.Payload,
			&headersRaw,
			&rec.Envelope.CreatedAt,
			&rec.RetryCount,
		); err != nil {
			return nil, fmt.Errorf("relay: scan claimed row: %w", err)
		}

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
	// Re-sort chronologically (with UUIDv7 tie-breaker) so events for the same
	// aggregate are dispatched to Kafka in exact emission order.
	sort.Slice(records, func(i, j int) bool {
		if !records[i].Envelope.CreatedAt.Equal(records[j].Envelope.CreatedAt) {
			return records[i].Envelope.CreatedAt.Before(records[j].Envelope.CreatedAt)
		}
		return records[i].Envelope.ID.String() < records[j].Envelope.ID.String()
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

	tag, err := p.pool.Exec(queryCtx, p.reclaimQuery, claimTimeout.Milliseconds(), limit)
	if err != nil {
		return 0, fmt.Errorf("relay: reclaim stale rows: %w", err)
	}
	return tag.RowsAffected(), nil
}
