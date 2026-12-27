package outbox

import (
	"context"
	"embed"
	"errors"
	"fmt"
	"hash/fnv"
	"strings"
	"unicode"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Migrations embeds DualGuard's versioned PostgreSQL outbox SQL migrations
// under the "migrations" directory for use with migration tools such as
// golang-migrate (iofs.New(outbox.Migrations, "migrations")) or goose.
//
//go:embed migrations/*.sql
var Migrations embed.FS

// EnsureSchema idempotently creates and upgrades the PostgreSQL outbox table
// and partial relay indexes configured by opts (respecting WithTableName and
// WithQueryTimeout). Concurrent callers are serialized with an advisory
// transaction lock so multi-replica startups are safe.
//
// EnsureSchema is intended for application startup, tests, and containers.
// For zero-downtime live upgrades on large production tables, apply the
// versioned .sql files from Migrations instead.
func EnsureSchema(ctx context.Context, pool *pgxpool.Pool, opts ...Option) error {
	if pool == nil {
		return fmt.Errorf("outbox: connection pool is nil")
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

	schemaName, tableOnly, sanitizedTable, err := parseTableParts(cfg.TableName)
	if err != nil {
		return err
	}

	pendingIdx, inflightIdx, publishedIdx, aggActiveIdx := outboxIndexNames(tableOnly)

	qCtx, cancel := context.WithTimeout(ctx, cfg.QueryTimeout)
	defer cancel()

	tx, err := pool.Begin(qCtx)
	if err != nil {
		return fmt.Errorf("outbox: begin schema migration tx: %w", err)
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

	lockKey := "dualguard:outbox:" + cfg.TableName
	if _, err := tx.Exec(qCtx, "SELECT pg_advisory_xact_lock(hashtext($1))", lockKey); err != nil {
		return fmt.Errorf("outbox: acquire schema lock: %w", err)
	}

	tableDDL := fmt.Sprintf(`
		CREATE TABLE IF NOT EXISTS %s (
			id              UUID            PRIMARY KEY,
			aggregate_type  VARCHAR(255)    NOT NULL,
			aggregate_id    VARCHAR(255)    NOT NULL,
			event_type      VARCHAR(255)    NOT NULL,
			payload         JSONB           NOT NULL,
			headers         JSONB           NOT NULL DEFAULT '{}'::jsonb,
			status          VARCHAR(32)     NOT NULL DEFAULT 'PENDING',
			retry_count     INT             NOT NULL DEFAULT 0,
			last_error      TEXT,
			created_at      TIMESTAMPTZ     NOT NULL DEFAULT NOW(),
			published_at    TIMESTAMPTZ,
			claimed_at      TIMESTAMPTZ,
			claim_token     UUID,
			next_retry_at   TIMESTAMPTZ     NOT NULL DEFAULT NOW()
		);

		ALTER TABLE %s
			ADD COLUMN IF NOT EXISTS claimed_at TIMESTAMPTZ,
			ADD COLUMN IF NOT EXISTS claim_token UUID,
			ADD COLUMN IF NOT EXISTS next_retry_at TIMESTAMPTZ NOT NULL DEFAULT NOW();
	`, sanitizedTable, sanitizedTable)
	if _, err := tx.Exec(qCtx, tableDDL); err != nil {
		return fmt.Errorf("outbox: ensure table %s: %w", cfg.TableName, err)
	}

	// Remove older demokit pending_v2 index or outdated v1/v2 pending index definitions
	// before creating the canonical 000003 partial index.
	if tableOnly == DefaultTableName {
		if _, err := tx.Exec(qCtx, fmt.Sprintf("DROP INDEX IF EXISTS %s", qualifyIndexName(schemaName, "idx_outbox_events_pending_v2"))); err != nil {
			return fmt.Errorf("outbox: drop legacy pending_v2 index: %w", err)
		}
	}

	var existingIndexDef string
	err = tx.QueryRow(qCtx, `
		SELECT indexdef
		FROM pg_indexes
		WHERE schemaname = COALESCE(NULLIF($1, ''), current_schema())
		  AND tablename = $2
		  AND indexname = $3
	`, schemaName, tableOnly, pendingIdx).Scan(&existingIndexDef)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return fmt.Errorf("outbox: inspect existing pending index: %w", err)
	}
	if err == nil && !strings.Contains(strings.ToLower(existingIndexDef), "include (next_retry_at)") {
		if _, dropErr := tx.Exec(qCtx, fmt.Sprintf("DROP INDEX IF EXISTS %s", qualifyIndexName(schemaName, pendingIdx))); dropErr != nil {
			return fmt.Errorf("outbox: drop outdated pending index %s: %w", pendingIdx, dropErr)
		}
	}

	indexesDDL := fmt.Sprintf(`
		CREATE INDEX IF NOT EXISTS %s
		ON %s (created_at ASC, id ASC)
		INCLUDE (next_retry_at)
		WHERE status = 'PENDING';

		CREATE INDEX IF NOT EXISTS %s
		ON %s (aggregate_type, aggregate_id, created_at ASC, id ASC)
		WHERE status IN ('PENDING', 'IN_FLIGHT');

		CREATE INDEX IF NOT EXISTS %s
		ON %s (claimed_at ASC)
		WHERE status = 'IN_FLIGHT';

		CREATE INDEX IF NOT EXISTS %s
		ON %s (published_at ASC)
		WHERE status = 'PUBLISHED';
	`,
		pgx.Identifier{pendingIdx}.Sanitize(), sanitizedTable,
		pgx.Identifier{aggActiveIdx}.Sanitize(), sanitizedTable,
		pgx.Identifier{inflightIdx}.Sanitize(), sanitizedTable,
		pgx.Identifier{publishedIdx}.Sanitize(), sanitizedTable,
	)
	if _, err := tx.Exec(qCtx, indexesDDL); err != nil {
		return fmt.Errorf("outbox: ensure indexes on %s: %w", cfg.TableName, err)
	}

	if err := tx.Commit(qCtx); err != nil {
		return fmt.Errorf("outbox: commit schema migration tx: %w", err)
	}
	committed = true
	return nil
}

func parseTableParts(tableName string) (schemaName, tableOnly, sanitized string, err error) {
	sanitized, err = sanitizeTableName(tableName)
	if err != nil {
		return "", "", "", err
	}
	parts := strings.Split(tableName, ".")
	if len(parts) == 2 {
		return strings.TrimSpace(parts[0]), strings.TrimSpace(parts[1]), sanitized, nil
	}
	return "", strings.TrimSpace(parts[0]), sanitized, nil
}

func qualifyIndexName(schemaName, idxName string) string {
	if schemaName != "" {
		return pgx.Identifier{schemaName, idxName}.Sanitize()
	}
	return pgx.Identifier{idxName}.Sanitize()
}

func outboxIndexNames(tableOnly string) (pending, inflight, published, aggActive string) {
	if tableOnly == DefaultTableName {
		return "idx_outbox_events_pending",
			"idx_outbox_events_inflight",
			"idx_outbox_events_published",
			"idx_outbox_events_aggregate_active"
	}
	return boundedIndexName(tableOnly, "pending"),
		boundedIndexName(tableOnly, "inflight"),
		boundedIndexName(tableOnly, "published"),
		boundedIndexName(tableOnly, "aggregate_active")
}

func boundedIndexName(tableOnly, suffix string) string {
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
		clean = "outbox"
	}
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
