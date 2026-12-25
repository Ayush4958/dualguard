package relay

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

// Cleaner prunes expired PUBLISHED outbox rows in bounded batches to prevent
// PostgreSQL table and index bloat.
type Cleaner interface {
	CleanOnce(ctx context.Context) (int64, error)
	Run(ctx context.Context) error
}

type pgxCleaner struct {
	pool          *pgxpool.Pool
	retention     time.Duration
	cleanInterval time.Duration
	batchSize     int
	queryTimeout  time.Duration
	deleteQuery   string
	logger        *slog.Logger
}

// NewCleaner builds a bounded-batch compaction cleaner for PUBLISHED outbox rows.
func NewCleaner(pool *pgxpool.Pool, cfg Config) (Cleaner, error) {
	if pool == nil {
		return nil, fmt.Errorf("relay: connection pool is nil")
	}
	sanitized, err := sanitizeTableName(cfg.TableName)
	if err != nil {
		return nil, err
	}
	if cfg.RetentionTime <= 0 {
		cfg.RetentionTime = DefaultRetentionTime
	}
	if cfg.CleanInterval <= 0 {
		cfg.CleanInterval = DefaultCleanInterval
	}
	if cfg.CleanBatchSize <= 0 {
		cfg.CleanBatchSize = DefaultCleanBatchSize
	}
	if cfg.QueryTimeout <= 0 {
		cfg.QueryTimeout = DefaultQueryTimeout
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}

	deleteQuery := fmt.Sprintf(`
		WITH expired AS (
			SELECT id
			FROM %s
			WHERE status = 'PUBLISHED'
			  AND published_at < NOW() - ($1::bigint * INTERVAL '1 microsecond')
			ORDER BY published_at ASC
			LIMIT $2
			FOR UPDATE SKIP LOCKED
		)
		DELETE FROM %s AS o
		USING expired
		WHERE o.id = expired.id
	`, sanitized, sanitized)

	return &pgxCleaner{
		pool:          pool,
		retention:     cfg.RetentionTime,
		cleanInterval: cfg.CleanInterval,
		batchSize:     cfg.CleanBatchSize,
		queryTimeout:  cfg.QueryTimeout,
		deleteQuery:   deleteQuery,
		logger:        cfg.Logger,
	}, nil
}

// CleanOnce deletes up to batchSize PUBLISHED rows older than RetentionTime.
func (c *pgxCleaner) CleanOnce(ctx context.Context) (int64, error) {
	queryCtx, cancel := context.WithTimeout(ctx, c.queryTimeout)
	defer cancel()

	tag, err := c.pool.Exec(queryCtx, c.deleteQuery, intervalMicros(c.retention), c.batchSize)
	if err != nil {
		return 0, fmt.Errorf("relay: compact published rows: %w", err)
	}
	return tag.RowsAffected(), nil
}

// Run periodically compacts expired PUBLISHED rows until ctx is canceled.
// If a batch deletes the full batchSize, it immediately continues draining the backlog.
func (c *pgxCleaner) Run(ctx context.Context) error {
	ticker := time.NewTicker(c.cleanInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
			for {
				if ctx.Err() != nil {
					return nil
				}
				deleted, err := c.CleanOnce(ctx)
				if err != nil {
					if ctx.Err() != nil {
						return nil
					}
					c.logger.Warn("outbox compaction failed", "error", err)
					break
				}
				if deleted > 0 {
					c.logger.Debug("compacted published outbox rows", "deleted", deleted)
				}
				if deleted < int64(c.batchSize) {
					break
				}
				if !sleepWithContext(ctx, 10*time.Millisecond) {
					return nil
				}
			}
		}
	}
}
