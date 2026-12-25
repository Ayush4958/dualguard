// Package outbox implements the Transactional Outbox pattern for PostgreSQL.
//
// The core guarantee: domain state mutations and event staging happen inside
// the same local ACID transaction. Either both persist or neither does.
// The outbox table is later drained asynchronously by a relay process (Phase 2).
package outbox

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Ayush4958/dualguard/pkg/event"
)

// Writer defines the outbox's public API.
//
// WithTransaction opens a database transaction, invokes the caller's business
// logic, and commits or rolls back atomically. Enqueue inserts an event into
// the outbox table using the caller's active transaction — it never manages
// its own transaction boundary.
type Writer interface {
	// WithTransaction executes fn inside a PostgreSQL transaction.
	// If fn returns nil, the transaction commits. If fn returns an error
	// or panics, the transaction rolls back.
	WithTransaction(ctx context.Context, fn func(tx pgx.Tx) error) error

	// Enqueue inserts an event envelope into the outbox table using the
	// provided transaction. The caller MUST pass a tx obtained from
	// WithTransaction. Enqueue validates the envelope before executing SQL.
	Enqueue(ctx context.Context, tx pgx.Tx, evt event.Envelope) error
}

// pgxWriter is the production implementation of Writer backed by pgxpool.
type pgxWriter struct {
	pool        *pgxpool.Pool
	cfg         Config
	insertQuery string
}

// NewWriter creates a Writer backed by the given pgx connection pool.
// It fails fast if pool is nil or any configured option is invalid.
func NewWriter(pool *pgxpool.Pool, opts ...Option) (Writer, error) {
	if pool == nil {
		return nil, fmt.Errorf("outbox: connection pool is nil")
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

	sanitizedTable, err := sanitizeTableName(cfg.TableName)
	if err != nil {
		return nil, err
	}

	insertQuery := fmt.Sprintf(`
		INSERT INTO %s (
			id, aggregate_type, aggregate_id, event_type,
			payload, headers, status, retry_count, created_at
		) VALUES ($1, $2, $3, $4, $5, $6, 'PENDING', 0, $7)
	`, sanitizedTable)

	return &pgxWriter{
		pool:        pool,
		cfg:         cfg,
		insertQuery: insertQuery,
	}, nil
}

func sanitizeTableName(tableName string) (string, error) {
	if strings.TrimSpace(tableName) == "" {
		return "", fmt.Errorf("outbox: table name is empty")
	}
	parts := strings.Split(tableName, ".")
	if len(parts) > 2 {
		return "", fmt.Errorf("outbox: invalid table name %q", tableName)
	}
	for _, part := range parts {
		if strings.TrimSpace(part) == "" {
			return "", fmt.Errorf("outbox: invalid table name %q", tableName)
		}
	}
	return pgx.Identifier(parts).Sanitize(), nil
}

// WithTransaction acquires a connection from the pool, begins a transaction,
// and invokes fn. The transaction is committed if fn returns nil; otherwise
// it is rolled back and the error from fn is returned.
//
// A deferred Rollback uses context.WithoutCancel so cleanup still executes
// if the caller's context was canceled or timed out mid-callback.
func (w *pgxWriter) WithTransaction(ctx context.Context, fn func(tx pgx.Tx) error) error {
	if w.pool == nil {
		return fmt.Errorf("outbox: connection pool is nil")
	}
	if fn == nil {
		return fmt.Errorf("outbox: transaction callback is nil")
	}

	beginCtx, beginCancel := context.WithTimeout(ctx, w.cfg.QueryTimeout)
	tx, err := w.pool.Begin(beginCtx)
	beginCancel()
	if err != nil {
		return fmt.Errorf("outbox: begin transaction: %w", err)
	}

	committed := false
	defer func() {
		if committed {
			return
		}
		rollbackCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), w.cfg.QueryTimeout)
		defer cancel()
		_ = tx.Rollback(rollbackCtx)
	}()

	if err := fn(tx); err != nil {
		return err
	}

	commitCtx, commitCancel := context.WithTimeout(ctx, w.cfg.QueryTimeout)
	defer commitCancel()
	if err := tx.Commit(commitCtx); err != nil {
		return fmt.Errorf("outbox: commit transaction: %w", err)
	}
	committed = true

	return nil
}

// Enqueue validates the envelope, serializes its headers, and inserts a row
// into the outbox table using the caller's transaction. The row is created
// with status = 'PENDING' and retry_count = 0.
//
// Enqueue does NOT commit or begin its own transaction. It operates on the
// pgx.Tx the caller passes in. This is the fundamental atomicity contract:
// the business insert and the outbox insert live in the same BEGIN...COMMIT.
func (w *pgxWriter) Enqueue(ctx context.Context, tx pgx.Tx, evt event.Envelope) error {
	if tx == nil {
		return fmt.Errorf("outbox: transaction is nil")
	}
	if err := evt.Validate(); err != nil {
		return fmt.Errorf("outbox: %w", err)
	}

	// Clone headers into a non-nil map and inject any active W3C trace context
	// so JSONB stores '{}' instead of 'null' and preserves traceparent across async relay.
	headers := injectTraceHeaders(ctx, evt.Headers)
	headersJSON, err := json.Marshal(headers)
	if err != nil {
		return fmt.Errorf("outbox: marshal headers: %w", err)
	}

	createdAt := evt.CreatedAt
	if createdAt.IsZero() {
		createdAt = time.Now().UTC()
	} else {
		createdAt = createdAt.UTC()
	}

	queryCtx, cancel := context.WithTimeout(ctx, w.cfg.QueryTimeout)
	defer cancel()

	_, err = tx.Exec(queryCtx, w.insertQuery,
		evt.ID,
		evt.AggregateType,
		evt.AggregateID,
		evt.EventType,
		[]byte(evt.Payload),
		headersJSON,
		createdAt,
	)
	if err != nil {
		return fmt.Errorf("outbox: insert event %s: %w", evt.ID, err)
	}

	return nil
}
