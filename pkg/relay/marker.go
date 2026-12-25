package relay

import (
	"context"
	"fmt"
	"math/rand/v2"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// ClaimRef identifies a claimed outbox row together with its fencing token.
type ClaimRef struct {
	EventID    uuid.UUID
	ClaimToken uuid.UUID
}

// FailureUpdate captures a failed publish attempt for a single claimed event.
type FailureUpdate struct {
	EventID    uuid.UUID
	ClaimToken uuid.UUID
	RetryCount int
	Err        error
}

// Marker transitions claimed outbox rows after broker publish attempts.
// Implementations must enforce claim-token fencing so stale workers cannot
// overwrite newer leases or revert PUBLISHED rows.
type Marker interface {
	MarkPublished(ctx context.Context, claims []ClaimRef) error
	MarkFailed(ctx context.Context, failures []FailureUpdate) error
	ReleaseClaims(ctx context.Context, claims []ClaimRef) error
}

type pgxMarker struct {
	pool           *pgxpool.Pool
	cfg            Config
	publishedQuery string
	releaseQuery   string
	retryQuery     string
	deadQuery      string
}

// NewMarker creates a PostgreSQL-backed Marker handling ACK updates, exponential
// retry scheduling, and dead-letter transitions.
func NewMarker(pool *pgxpool.Pool, cfg Config) (Marker, error) {
	if pool == nil {
		return nil, fmt.Errorf("relay: connection pool is nil")
	}
	sanitized, err := sanitizeTableName(cfg.TableName)
	if err != nil {
		return nil, err
	}
	if cfg.QueryTimeout <= 0 {
		cfg.QueryTimeout = DefaultQueryTimeout
	}
	if cfg.MaxRetries <= 0 {
		cfg.MaxRetries = DefaultMaxRetries
	}
	if cfg.BaseBackoff <= 0 {
		cfg.BaseBackoff = DefaultBaseBackoff
	}
	if cfg.MaxBackoff < cfg.BaseBackoff {
		cfg.MaxBackoff = DefaultMaxBackoff
	}

	publishedQuery := fmt.Sprintf(`
		UPDATE %s AS o
		SET status = 'PUBLISHED',
		    published_at = NOW(),
		    claimed_at = NULL,
		    claim_token = NULL,
		    last_error = NULL
		FROM unnest($1::uuid[], $2::uuid[]) AS u(id, claim_token)
		WHERE o.id = u.id
		  AND o.status = 'IN_FLIGHT'
		  AND o.claim_token = u.claim_token
	`, sanitized)

	releaseQuery := fmt.Sprintf(`
		UPDATE %s AS o
		SET status = 'PENDING',
		    claimed_at = NULL,
		    claim_token = NULL
		FROM unnest($1::uuid[], $2::uuid[]) AS u(id, claim_token)
		WHERE o.id = u.id
		  AND o.status = 'IN_FLIGHT'
		  AND o.claim_token = u.claim_token
	`, sanitized)

	retryQuery := fmt.Sprintf(`
		UPDATE %s
		SET status = 'PENDING',
		    retry_count = retry_count + 1,
		    last_error = $3,
		    claimed_at = NULL,
		    claim_token = NULL,
		    next_retry_at = NOW() + ($4::bigint * INTERVAL '1 microsecond')
		WHERE id = $1
		  AND status = 'IN_FLIGHT'
		  AND claim_token = $2
	`, sanitized)

	deadQuery := fmt.Sprintf(`
		UPDATE %s
		SET status = 'FAILED',
		    retry_count = retry_count + 1,
		    last_error = $3,
		    claimed_at = NULL,
		    claim_token = NULL
		WHERE id = $1
		  AND status = 'IN_FLIGHT'
		  AND claim_token = $2
	`, sanitized)

	return &pgxMarker{
		pool:           pool,
		cfg:            cfg,
		publishedQuery: publishedQuery,
		releaseQuery:   releaseQuery,
		retryQuery:     retryQuery,
		deadQuery:      deadQuery,
	}, nil
}

// MarkPublished transitions all acknowledged claimed rows to PUBLISHED in one
// fenced batch query. Rows whose lease was reclaimed or completed are skipped.
func (m *pgxMarker) MarkPublished(ctx context.Context, claims []ClaimRef) error {
	if len(claims) == 0 {
		return nil
	}

	ids, tokens := splitClaimRefs(claims)
	queryCtx, cancel := context.WithTimeout(ctx, m.cfg.QueryTimeout)
	defer cancel()

	if _, err := m.pool.Exec(queryCtx, m.publishedQuery, ids, tokens); err != nil {
		return fmt.Errorf("relay: mark published (%d rows): %w", len(claims), err)
	}
	return nil
}

// ReleaseClaims returns IN_FLIGHT rows back to PENDING without incrementing
// retry_count or pushing next_retry_at (used on graceful shutdown cancellation).
func (m *pgxMarker) ReleaseClaims(ctx context.Context, claims []ClaimRef) error {
	if len(claims) == 0 {
		return nil
	}

	ids, tokens := splitClaimRefs(claims)
	queryCtx, cancel := context.WithTimeout(ctx, m.cfg.QueryTimeout)
	defer cancel()

	if _, err := m.pool.Exec(queryCtx, m.releaseQuery, ids, tokens); err != nil {
		return fmt.Errorf("relay: release claims (%d rows): %w", len(claims), err)
	}
	return nil
}

// MarkFailed atomically increments retry_count and schedules exponential backoff,
// or transitions the event to FAILED once MaxRetries attempts are exhausted.
// Uses a transaction + claim_token fencing so batches never partially apply and
// stale workers cannot overwrite newer leases or PUBLISHED rows.
func (m *pgxMarker) MarkFailed(ctx context.Context, failures []FailureUpdate) error {
	if len(failures) == 0 {
		return nil
	}

	batch := &pgx.Batch{}
	for _, f := range failures {
		errMsg := ""
		if f.Err != nil {
			errMsg = f.Err.Error()
		}
		if f.RetryCount+1 >= m.cfg.MaxRetries {
			batch.Queue(m.deadQuery, f.EventID, f.ClaimToken, errMsg)
			continue
		}

		backoff := ComputeBackoff(f.RetryCount, m.cfg.BaseBackoff, m.cfg.MaxBackoff, defaultJitter)
		batch.Queue(m.retryQuery, f.EventID, f.ClaimToken, errMsg, intervalMicros(backoff))
	}

	queryCtx, cancel := context.WithTimeout(ctx, m.cfg.QueryTimeout)
	defer cancel()

	tx, err := m.pool.Begin(queryCtx)
	if err != nil {
		return fmt.Errorf("relay: begin mark failed tx: %w", err)
	}
	committed := false
	defer func() {
		if committed {
			return
		}
		rollbackCtx, rbCancel := context.WithTimeout(context.WithoutCancel(ctx), m.cfg.QueryTimeout)
		defer rbCancel()
		_ = tx.Rollback(rollbackCtx)
	}()

	br := tx.SendBatch(queryCtx, batch)
	for i := 0; i < batch.Len(); i++ {
		if _, err := br.Exec(); err != nil {
			_ = br.Close()
			return fmt.Errorf("relay: mark failed (item %d/%d): %w", i+1, batch.Len(), err)
		}
	}
	if err := br.Close(); err != nil {
		return fmt.Errorf("relay: close mark failed batch: %w", err)
	}
	if err := tx.Commit(queryCtx); err != nil {
		return fmt.Errorf("relay: commit mark failed tx: %w", err)
	}
	committed = true
	return nil
}

func splitClaimRefs(claims []ClaimRef) ([]uuid.UUID, []uuid.UUID) {
	ids := make([]uuid.UUID, len(claims))
	tokens := make([]uuid.UUID, len(claims))
	for i, c := range claims {
		ids[i] = c.EventID
		tokens[i] = c.ClaimToken
	}
	return ids, tokens
}

// ComputeBackoff returns min(maxBackoff, base * 2^retryCount) plus optional jitter.
func ComputeBackoff(retryCount int, base, maxBackoff time.Duration, jitterFn func(time.Duration) time.Duration) time.Duration {
	if base <= 0 {
		base = DefaultBaseBackoff
	}
	if maxBackoff < base {
		maxBackoff = base
	}
	if retryCount < 0 {
		retryCount = 0
	}

	delay := base
	for i := 0; i < retryCount; i++ {
		if delay >= maxBackoff/2 {
			delay = maxBackoff
			break
		}
		delay *= 2
	}

	if jitterFn != nil {
		delay += jitterFn(delay)
		if delay > maxBackoff {
			delay = maxBackoff
		}
	}
	return delay
}

func defaultJitter(d time.Duration) time.Duration {
	quarter := d / 4
	if quarter <= 0 {
		return 0
	}
	return time.Duration(rand.Int64N(int64(quarter) + 1))
}
