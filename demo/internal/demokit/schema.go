package demokit

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

// ConnectPool opens a pgxpool against dbURL, auto-creating the target database
// if Postgres reports SQLSTATE 3D000 (useful when reusing an older pgdata volume).
func ConnectPool(ctx context.Context, dbURL string) (*pgxpool.Pool, error) {
	if err := ensureDatabaseExists(ctx, dbURL); err != nil {
		return nil, err
	}

	poolCfg, err := pgxpool.ParseConfig(dbURL)
	if err != nil {
		return nil, fmt.Errorf("parse pgx pool config: %w", err)
	}
	if poolCfg.MinConns < 4 {
		poolCfg.MinConns = 4
	}
	if poolCfg.MaxConns < 16 {
		poolCfg.MaxConns = 16
	}
	poolCfg.MaxConnLifetime = 30 * time.Minute

	pool, err := pgxpool.NewWithConfig(ctx, poolCfg)
	if err != nil {
		return nil, fmt.Errorf("create pgx pool: %w", err)
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("ping postgres: %w", err)
	}
	return pool, nil
}

func ensureDatabaseExists(ctx context.Context, dbURL string) error {
	cfg, err := pgx.ParseConfig(dbURL)
	if err != nil {
		return fmt.Errorf("parse database URL: %w", err)
	}
	targetDB := cfg.Database
	if targetDB == "" || targetDB == "postgres" {
		return nil
	}

	conn, err := pgx.ConnectConfig(ctx, cfg)
	if err == nil {
		_ = conn.Close(ctx)
		return nil
	}

	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) || pgErr.Code != "3D000" {
		return nil
	}

	parsed, parseErr := url.Parse(dbURL)
	if parseErr != nil {
		return err
	}
	parsed.Path = "/postgres"

	adminConn, adminErr := pgx.Connect(ctx, parsed.String())
	if adminErr != nil {
		return fmt.Errorf("connect maintenance db to create %q: %w", targetDB, adminErr)
	}
	defer adminConn.Close(ctx)

	var exists bool
	if qErr := adminConn.QueryRow(ctx, "SELECT EXISTS(SELECT 1 FROM pg_database WHERE datname = $1)", targetDB).Scan(&exists); qErr != nil {
		return fmt.Errorf("check database %q existence: %w", targetDB, qErr)
	}
	if !exists {
		query := fmt.Sprintf("CREATE DATABASE %s", pgx.Identifier{targetDB}.Sanitize())
		if _, cErr := adminConn.Exec(ctx, query); cErr != nil && !strings.Contains(cErr.Error(), "already exists") {
			return fmt.Errorf("create database %q: %w", targetDB, cErr)
		}
	}
	return nil
}

// EnsureOrdersTable creates the orders domain table idempotently.
func EnsureOrdersTable(ctx context.Context, pool *pgxpool.Pool) error {
	qCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()

	_, err := pool.Exec(qCtx, `
		CREATE TABLE IF NOT EXISTS orders (
			id          VARCHAR(255)   PRIMARY KEY,
			customer_id VARCHAR(255)   NOT NULL,
			amount      NUMERIC(12,2)  NOT NULL,
			items       JSONB          NOT NULL DEFAULT '[]'::jsonb,
			status      VARCHAR(32)    NOT NULL DEFAULT 'PLACED',
			created_at  TIMESTAMPTZ    NOT NULL DEFAULT NOW()
		);
		CREATE INDEX IF NOT EXISTS idx_orders_customer_id ON orders (customer_id);
	`)
	return err
}

// EnsureOutboxSchema creates the outbox_events table and Phase 2 relay indexes idempotently.
func EnsureOutboxSchema(ctx context.Context, pool *pgxpool.Pool) error {
	qCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()

	_, err := pool.Exec(qCtx, `
		CREATE TABLE IF NOT EXISTS outbox_events (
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

		ALTER TABLE outbox_events
			ADD COLUMN IF NOT EXISTS claim_token UUID;

		CREATE INDEX IF NOT EXISTS idx_outbox_events_pending_v2
		ON outbox_events (created_at ASC, id ASC)
		INCLUDE (next_retry_at)
		WHERE status = 'PENDING';

		DROP INDEX IF EXISTS idx_outbox_events_pending;

		CREATE INDEX IF NOT EXISTS idx_outbox_events_aggregate_active
		ON outbox_events (aggregate_type, aggregate_id, created_at ASC, id ASC)
		WHERE status IN ('PENDING', 'IN_FLIGHT');

		CREATE INDEX IF NOT EXISTS idx_outbox_events_inflight
		ON outbox_events (claimed_at ASC)
		WHERE status = 'IN_FLIGHT';

		CREATE INDEX IF NOT EXISTS idx_outbox_events_published
		ON outbox_events (published_at ASC)
		WHERE status = 'PUBLISHED';
	`)
	return err
}

// EnsureShipmentsTable creates the shipments domain table idempotently.
func EnsureShipmentsTable(ctx context.Context, pool *pgxpool.Pool) error {
	qCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()

	_, err := pool.Exec(qCtx, `
		CREATE TABLE IF NOT EXISTS shipments (
			id          VARCHAR(255)  PRIMARY KEY,
			order_id    VARCHAR(255)  NOT NULL,
			customer_id VARCHAR(255)  NOT NULL,
			status      VARCHAR(32)   NOT NULL DEFAULT 'CREATED',
			created_at  TIMESTAMPTZ   NOT NULL DEFAULT NOW()
		);
		CREATE INDEX IF NOT EXISTS idx_shipments_order_id ON shipments (order_id);
	`)
	return err
}

// EnsureIdempotencySchema creates the consumer idempotency_keys table idempotently.
func EnsureIdempotencySchema(ctx context.Context, pool *pgxpool.Pool) error {
	qCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()

	_, err := pool.Exec(qCtx, `
		CREATE TABLE IF NOT EXISTS idempotency_keys (
			key          VARCHAR(255) NOT NULL,
			handler_name VARCHAR(255) NOT NULL,
			created_at   TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
			expires_at   TIMESTAMPTZ  NOT NULL,
			PRIMARY KEY (key, handler_name)
		);
		CREATE INDEX IF NOT EXISTS idx_idempotency_keys_expires_at
		ON idempotency_keys (expires_at ASC);
	`)
	return err
}
