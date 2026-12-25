package consumer

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// DedupStore persists and prunes processed event keys to convert at-least-once
// broker delivery into exactly-once processing semantics.
type DedupStore interface {
	// Claim atomically records (key, handlerName) inside tx.
	// Returns (true, nil) when this caller claimed the key for first-time
	// execution, or (false, nil) if the key already exists (duplicate).
	Claim(ctx context.Context, tx pgx.Tx, key, handlerName string, expiresAt time.Time) (bool, error)

	// PruneExpired deletes up to limit expired idempotency rows in one batch.
	PruneExpired(ctx context.Context, limit int) (int64, error)
}

type pgxDedupStore struct {
	pool         *pgxpool.Pool
	queryTimeout time.Duration
	claimQuery   string
	pruneQuery   string
}

// NewDedupStore creates a PostgreSQL-backed DedupStore using INSERT ... ON CONFLICT
// DO NOTHING for contention-free, lock-safe deduplication.
func NewDedupStore(pool *pgxpool.Pool, opts ...Option) (DedupStore, error) {
	if pool == nil {
		return nil, fmt.Errorf("consumer: connection pool is nil")
	}

	cfg := DefaultConfig()
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	if err := cfg.Validate(); err != nil {
		return nil, err
	}

	return newPGXDedupStore(pool, cfg)
}

func newPGXDedupStore(pool *pgxpool.Pool, cfg Config) (*pgxDedupStore, error) {
	sanitized, err := sanitizeTableName(cfg.TableName)
	if err != nil {
		return nil, err
	}

	claimQuery := fmt.Sprintf(`
		INSERT INTO %s (key, handler_name, expires_at)
		VALUES ($1, $2, $3)
		ON CONFLICT (key, handler_name) DO NOTHING
	`, sanitized)

	pruneQuery := fmt.Sprintf(`
		WITH expired AS (
			SELECT key, handler_name
			FROM %s
			WHERE expires_at < NOW()
			ORDER BY expires_at ASC
			LIMIT $1
			FOR UPDATE SKIP LOCKED
		)
		DELETE FROM %s AS k
		USING expired
		WHERE k.key = expired.key
		  AND k.handler_name = expired.handler_name
	`, sanitized, sanitized)

	return &pgxDedupStore{
		pool:         pool,
		queryTimeout: cfg.QueryTimeout,
		claimQuery:   claimQuery,
		pruneQuery:   pruneQuery,
	}, nil
}

// Claim attempts to insert (key, handlerName) into the idempotency table within tx.
// Concurrent transactions racing on the same composite key naturally serialize in
// PostgreSQL: only the single committed winner receives true; subsequent callers
// receive false without raising unique-violation transaction aborts.
func (s *pgxDedupStore) Claim(ctx context.Context, tx pgx.Tx, key, handlerName string, expiresAt time.Time) (bool, error) {
	if tx == nil {
		return false, fmt.Errorf("consumer: transaction is nil")
	}
	if strings.TrimSpace(key) == "" {
		return false, fmt.Errorf("consumer: idempotency key is empty")
	}
	if strings.TrimSpace(handlerName) == "" {
		return false, fmt.Errorf("consumer: handler name is empty")
	}
	if expiresAt.IsZero() {
		expiresAt = time.Now().UTC().Add(DefaultDedupWindow)
	}

	queryCtx, cancel := context.WithTimeout(ctx, s.queryTimeout)
	defer cancel()

	tag, err := tx.Exec(queryCtx, s.claimQuery, key, handlerName, expiresAt.UTC())
	if err != nil {
		return false, fmt.Errorf("consumer: claim idempotency key %q: %w", key, err)
	}
	return tag.RowsAffected() == 1, nil
}

// PruneExpired deletes up to limit rows whose expires_at timestamp has passed.
func (s *pgxDedupStore) PruneExpired(ctx context.Context, limit int) (int64, error) {
	if s.pool == nil {
		return 0, fmt.Errorf("consumer: connection pool is nil")
	}
	if limit <= 0 {
		limit = DefaultCleanBatchSize
	}

	queryCtx, cancel := context.WithTimeout(ctx, s.queryTimeout)
	defer cancel()

	tag, err := s.pool.Exec(queryCtx, s.pruneQuery, limit)
	if err != nil {
		return 0, fmt.Errorf("consumer: prune expired idempotency keys: %w", err)
	}
	return tag.RowsAffected(), nil
}
