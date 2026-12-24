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

// FailureUpdate captures a failed publish attempt for a single event.
type FailureUpdate struct {
	EventID    uuid.UUID
	RetryCount int
	Err        error
}

// Marker transitions outbox rows after broker publish attempts.
type Marker interface {
	MarkPublished(ctx context.Context, ids []uuid.UUID) error
	MarkFailed(ctx context.Context, failures []FailureUpdate) error
}

type pgxMarker struct {
	pool           *pgxpool.Pool
	cfg            Config
	publishedQuery string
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
		UPDATE %s
		SET status = 'PUBLISHED',
		    published_at = NOW(),
		    claimed_at = NULL,
		    last_error = NULL
		WHERE id = ANY($1)
	`, sanitized)

	retryQuery := fmt.Sprintf(`
		UPDATE %s
		SET status = 'PENDING',
		    retry_count = retry_count + 1,
		    last_error = $2,
		    claimed_at = NULL,
		    next_retry_at = NOW() + ($3::bigint * INTERVAL '1 millisecond')
		WHERE id = $1
	`, sanitized)

	deadQuery := fmt.Sprintf(`
		UPDATE %s
		SET status = 'FAILED',
		    retry_count = retry_count + 1,
		    last_error = $2,
		    claimed_at = NULL
		WHERE id = $1
	`, sanitized)

	return &pgxMarker{
		pool:           pool,
		cfg:            cfg,
		publishedQuery: publishedQuery,
		retryQuery:     retryQuery,
		deadQuery:      deadQuery,
	}, nil
}

// MarkPublished transitions all acknowledged event IDs to PUBLISHED in one batch query.
func (m *pgxMarker) MarkPublished(ctx context.Context, ids []uuid.UUID) error {
	if len(ids) == 0 {
		return nil
	}

	queryCtx, cancel := context.WithTimeout(ctx, m.cfg.QueryTimeout)
	defer cancel()

	if _, err := m.pool.Exec(queryCtx, m.publishedQuery, ids); err != nil {
		return fmt.Errorf("relay: mark published (%d rows): %w", len(ids), err)
	}
	return nil
}

// MarkFailed increments retry_count and schedules exponential backoff, or transitions
// the event to FAILED once MaxRetries attempts are exhausted.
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
			batch.Queue(m.deadQuery, f.EventID, errMsg)
			continue
		}

		backoff := ComputeBackoff(f.RetryCount, m.cfg.BaseBackoff, m.cfg.MaxBackoff, defaultJitter)
		batch.Queue(m.retryQuery, f.EventID, errMsg, backoff.Milliseconds())
	}

	queryCtx, cancel := context.WithTimeout(ctx, m.cfg.QueryTimeout)
	defer cancel()

	br := m.pool.SendBatch(queryCtx, batch)
	defer br.Close()

	for i := 0; i < batch.Len(); i++ {
		if _, err := br.Exec(); err != nil {
			return fmt.Errorf("relay: mark failed (item %d/%d): %w", i+1, batch.Len(), err)
		}
	}
	return nil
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
