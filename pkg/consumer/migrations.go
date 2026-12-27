package consumer

import (
	"context"
	"embed"
	"fmt"
	"hash/fnv"
	"strings"
	"unicode"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Migrations embeds DualGuard's versioned PostgreSQL consumer idempotency SQL
// migrations under the "migrations" directory for use with migration tools
// such as golang-migrate (iofs.New(consumer.Migrations, "migrations")) or goose.
//
//go:embed migrations/*.sql
var Migrations embed.FS

// EnsureSchema idempotently creates the PostgreSQL consumer deduplication table
// and expiration pruning index configured by opts (respecting WithTableName
// and QueryTimeout). Concurrent callers are serialized with an advisory
// transaction lock so multi-replica startups are safe.
//
// EnsureSchema is intended for application startup, tests, and containers.
// For zero-downtime live schema management in large deployments, apply the
// versioned .sql files from Migrations instead.
func EnsureSchema(ctx context.Context, pool *pgxpool.Pool, opts ...Option) error {
	if pool == nil {
		return fmt.Errorf("consumer: connection pool is nil")
	}

	cfg := DefaultConfig()
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	if err := cfg.Validate(); err != nil {
		return err
	}

	sanitizedTable, err := sanitizeTableName(cfg.TableName)
	if err != nil {
		return err
	}

	parts := strings.Split(cfg.TableName, ".")
	tableOnly := strings.TrimSpace(parts[len(parts)-1])
	expiresIdx := consumerIndexName(tableOnly)

	qCtx, cancel := context.WithTimeout(ctx, cfg.QueryTimeout)
	defer cancel()

	tx, err := pool.Begin(qCtx)
	if err != nil {
		return fmt.Errorf("consumer: begin schema migration tx: %w", err)
	}
	committed := false
	defer func() {
		if committed {
			return
		}
		rbCtx, rbCancel := context.WithTimeout(context.WithoutCancel(ctx), cfg.QueryTimeout)
		defer rbCancel()
		_ = tx.Rollback(rbCtx)
	}()

	lockKey := "dualguard:consumer:" + cfg.TableName
	if _, err := tx.Exec(qCtx, "SELECT pg_advisory_xact_lock(hashtext($1))", lockKey); err != nil {
		return fmt.Errorf("consumer: acquire schema lock: %w", err)
	}

	ddl := fmt.Sprintf(`
		CREATE TABLE IF NOT EXISTS %s (
			key          VARCHAR(255) NOT NULL,
			handler_name VARCHAR(255) NOT NULL,
			created_at   TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
			expires_at   TIMESTAMPTZ  NOT NULL,
			PRIMARY KEY (key, handler_name)
		);

		CREATE INDEX IF NOT EXISTS %s
		ON %s (expires_at ASC);
	`, sanitizedTable, pgx.Identifier{expiresIdx}.Sanitize(), sanitizedTable)

	if _, err := tx.Exec(qCtx, ddl); err != nil {
		return fmt.Errorf("consumer: ensure schema %s: %w", cfg.TableName, err)
	}

	if err := tx.Commit(qCtx); err != nil {
		return fmt.Errorf("consumer: commit schema migration tx: %w", err)
	}
	committed = true
	return nil
}

func consumerIndexName(tableOnly string) string {
	if tableOnly == DefaultTableName {
		return "idx_idempotency_keys_expires_at"
	}
	var b strings.Builder
	for _, r := range strings.ToLower(tableOnly) {
		if unicode.IsLetter(r) || unicode.IsDigit(r) || r == '_' {
			b.WriteRune(r)
		} else {
			b.WriteByte('_')
		}
	}
	clean := strings.Trim(b.String(), "_")
	if clean == "" {
		clean = "idempotency_keys"
	}
	const suffix = "expires_at"
	full := fmt.Sprintf("idx_%s_%s", clean, suffix)
	if len(full) <= 63 {
		return full
	}

	h := fnv.New32a()
	_, _ = h.Write([]byte(tableOnly))
	hashSuffix := fmt.Sprintf("_%08x_%s", h.Sum32(), suffix)
	maxClean := 63 - len("idx_") - len(hashSuffix)
	if maxClean < 1 {
		maxClean = 1
	}
	return "idx_" + clean[:maxClean] + hashSuffix
}
