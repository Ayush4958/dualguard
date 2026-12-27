//go:build integration

package outbox_test

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/postgres"
	"github.com/testcontainers/testcontainers-go/wait"

	"github.com/Ayush4958/dualguard/pkg/event"
	"github.com/Ayush4958/dualguard/pkg/outbox"
)

var sharedPool *pgxpool.Pool

// TestMain boots a single PostgreSQL container once for all integration tests
// in pkg/outbox, skipping container startup entirely when -short is passed.
func TestMain(m *testing.M) {
	flag.Parse()
	if testing.Short() {
		os.Exit(m.Run())
	}

	ctx := context.Background()
	pgContainer, err := postgres.Run(ctx,
		"postgres:16-alpine",
		postgres.WithDatabase("dualguard_test"),
		postgres.WithUsername("test"),
		postgres.WithPassword("test"),
		testcontainers.WithWaitStrategyAndDeadline(
			180*time.Second,
			wait.ForLog("database system is ready to accept connections").
				WithOccurrence(2).
				WithStartupTimeout(180*time.Second),
		),
	)
	if err != nil {
		fmt.Fprintf(os.Stderr, "failed to start postgres container: %v\n", err)
		os.Exit(1)
	}

	cleanup := func() {
		if sharedPool != nil {
			sharedPool.Close()
		}
		if err := pgContainer.Terminate(ctx); err != nil {
			fmt.Fprintf(os.Stderr, "warning: failed to terminate postgres container: %v\n", err)
		}
	}

	connStr, err := pgContainer.ConnectionString(ctx, "sslmode=disable")
	if err != nil {
		cleanup()
		fmt.Fprintf(os.Stderr, "failed to get connection string: %v\n", err)
		os.Exit(1)
	}

	pool, err := pgxpool.New(ctx, connStr)
	if err != nil {
		cleanup()
		fmt.Fprintf(os.Stderr, "failed to create connection pool: %v\n", err)
		os.Exit(1)
	}
	sharedPool = pool

	migrationSQL, err := os.ReadFile(filepath.Join("migrations", "000001_create_outbox_table.up.sql"))
	if err != nil {
		cleanup()
		fmt.Fprintf(os.Stderr, "failed to read outbox migration SQL: %v\n", err)
		os.Exit(1)
	}

	if _, err := sharedPool.Exec(ctx, string(migrationSQL)); err != nil {
		cleanup()
		fmt.Fprintf(os.Stderr, "failed to apply outbox migration: %v\n", err)
		os.Exit(1)
	}

	if _, err := sharedPool.Exec(ctx, `
		CREATE TABLE IF NOT EXISTS test_orders (
			id          VARCHAR(255) PRIMARY KEY,
			customer_id VARCHAR(255) NOT NULL,
			amount      NUMERIC(12,2) NOT NULL,
			created_at  TIMESTAMPTZ NOT NULL DEFAULT NOW()
		);
	`); err != nil {
		cleanup()
		fmt.Fprintf(os.Stderr, "failed to create test_orders table: %v\n", err)
		os.Exit(1)
	}

	code := m.Run()
	cleanup()
	os.Exit(code)
}

func requirePostgres(t *testing.T) *pgxpool.Pool {
	t.Helper()
	if testing.Short() {
		t.Skip("skipping PostgreSQL integration test in -short mode")
	}
	if sharedPool == nil {
		t.Fatal("shared PostgreSQL pool is not initialized")
	}
	if _, err := sharedPool.Exec(context.Background(), "TRUNCATE outbox_events, test_orders"); err != nil {
		t.Fatalf("failed to truncate tables: %v", err)
	}
	return sharedPool
}

func mustQueryInt(t *testing.T, pool *pgxpool.Pool, query string, args ...any) int {
	t.Helper()
	var count int
	if err := pool.QueryRow(context.Background(), query, args...).Scan(&count); err != nil {
		t.Fatalf("query %q failed: %v", query, err)
	}
	return count
}

func mustNewWriter(t *testing.T, pool *pgxpool.Pool, opts ...outbox.Option) outbox.Writer {
	t.Helper()
	w, err := outbox.NewWriter(pool, opts...)
	if err != nil {
		t.Fatalf("outbox.NewWriter: %v", err)
	}
	return w
}

func TestAtomicCommit(t *testing.T) {
	pool := requirePostgres(t)
	ctx := context.Background()
	writer := mustNewWriter(t, pool)

	orderID := "ord-001"
	payload := []byte(fmt.Sprintf(`{"order_id":"%s","amount":149.99}`, orderID))
	env := event.New("Order", orderID, "OrderPlaced", payload)

	err := writer.WithTransaction(ctx, func(tx pgx.Tx) error {
		_, err := tx.Exec(ctx, `
			INSERT INTO test_orders (id, customer_id, amount, created_at) VALUES ($1, $2, $3, $4)
		`, orderID, "cust-001", 149.99, env.CreatedAt)
		if err != nil {
			return err
		}
		return writer.Enqueue(ctx, tx, env)
	})
	if err != nil {
		t.Fatalf("WithTransaction failed: %v", err)
	}

	if got := mustQueryInt(t, pool, "SELECT COUNT(*) FROM test_orders WHERE id = $1", orderID); got != 1 {
		t.Fatalf("expected 1 order row, got %d", got)
	}
	if got := mustQueryInt(t, pool, "SELECT COUNT(*) FROM outbox_events WHERE aggregate_id = $1", orderID); got != 1 {
		t.Fatalf("expected 1 outbox row, got %d", got)
	}

	var status string
	var orderCreatedAt, outboxCreatedAt time.Time
	if err := pool.QueryRow(ctx, `
		SELECT o.created_at, e.created_at, e.status
		FROM test_orders o
		JOIN outbox_events e ON o.id = e.aggregate_id
		WHERE o.id = $1
	`, orderID).Scan(&orderCreatedAt, &outboxCreatedAt, &status); err != nil {
		t.Fatalf("failed to verify joined order & outbox row: %v", err)
	}

	if status != "PENDING" {
		t.Fatalf("expected status PENDING, got %s", status)
	}
	if !orderCreatedAt.Equal(outboxCreatedAt) {
		t.Fatalf("timestamp mismatch: order=%v outbox=%v", orderCreatedAt, outboxCreatedAt)
	}
}

func TestAtomicRollback(t *testing.T) {
	pool := requirePostgres(t)
	ctx := context.Background()
	writer := mustNewWriter(t, pool)

	orderID := "ord-rollback"
	env := event.New("Order", orderID, "OrderPlaced", []byte(`{"order_id":"ord-rollback"}`))
	simulatedErr := errors.New("simulated business logic failure")

	err := writer.WithTransaction(ctx, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `
			INSERT INTO test_orders (id, customer_id, amount) VALUES ($1, $2, $3)
		`, orderID, "cust-002", 50.00); err != nil {
			return err
		}
		if err := writer.Enqueue(ctx, tx, env); err != nil {
			return err
		}
		return simulatedErr
	})
	if !errors.Is(err, simulatedErr) {
		t.Fatalf("expected simulated error, got: %v", err)
	}

	if got := mustQueryInt(t, pool, "SELECT COUNT(*) FROM test_orders"); got != 0 {
		t.Fatalf("expected 0 order rows after rollback, got %d", got)
	}
	if got := mustQueryInt(t, pool, "SELECT COUNT(*) FROM outbox_events"); got != 0 {
		t.Fatalf("expected 0 outbox rows after rollback, got %d", got)
	}
}

func TestWithTransaction_PanicTriggersRollback(t *testing.T) {
	pool := requirePostgres(t)
	ctx := context.Background()
	writer := mustNewWriter(t, pool)

	env := event.New("Order", "ord-panic", "OrderPlaced", []byte(`{"id":"ord-panic"}`))

	func() {
		defer func() {
			if r := recover(); r == nil {
				t.Fatal("expected panic to propagate")
			}
		}()
		_ = writer.WithTransaction(ctx, func(tx pgx.Tx) error {
			if err := writer.Enqueue(ctx, tx, env); err != nil {
				return err
			}
			panic("unexpected crash mid-transaction")
		})
	}()

	if got := mustQueryInt(t, pool, "SELECT COUNT(*) FROM outbox_events"); got != 0 {
		t.Fatalf("expected 0 outbox rows after panic rollback, got %d", got)
	}
}

func TestWithTransaction_CancelledContextRollback(t *testing.T) {
	pool := requirePostgres(t)
	baseCtx := context.Background()
	writer := mustNewWriter(t, pool)

	txCtx, cancel := context.WithCancel(baseCtx)
	env := event.New("Order", "ord-cancel", "OrderPlaced", []byte(`{"id":"ord-cancel"}`))

	err := writer.WithTransaction(txCtx, func(tx pgx.Tx) error {
		if err := writer.Enqueue(txCtx, tx, env); err != nil {
			return err
		}
		cancel()
		return errors.New("canceled mid-flight")
	})
	if err == nil {
		t.Fatal("expected error from canceled transaction")
	}

	if got := mustQueryInt(t, pool, "SELECT COUNT(*) FROM outbox_events"); got != 0 {
		t.Fatalf("expected 0 outbox rows after canceled rollback, got %d", got)
	}
}

func TestWithTransaction_NilCallback(t *testing.T) {
	pool := requirePostgres(t)
	writer := mustNewWriter(t, pool)

	err := writer.WithTransaction(context.Background(), nil)
	if err == nil {
		t.Fatal("expected error for nil callback")
	}
}

func TestEnqueueValidation(t *testing.T) {
	pool := requirePostgres(t)
	ctx := context.Background()
	writer := mustNewWriter(t, pool)

	invalidEnv := event.Envelope{
		Payload: []byte(`{"data":"test"}`),
	}

	err := writer.WithTransaction(ctx, func(tx pgx.Tx) error {
		return writer.Enqueue(ctx, tx, invalidEnv)
	})
	if err == nil {
		t.Fatal("expected validation error for invalid envelope, got nil")
	}

	if got := mustQueryInt(t, pool, "SELECT COUNT(*) FROM outbox_events"); got != 0 {
		t.Fatalf("expected 0 outbox rows after validation failure, got %d", got)
	}
}

func TestMultipleEnqueuesInSingleTransaction(t *testing.T) {
	pool := requirePostgres(t)
	ctx := context.Background()
	writer := mustNewWriter(t, pool)

	events := []event.Envelope{
		event.New("Order", "ord-m1", "OrderPlaced", []byte(`{"id":"m1"}`)),
		event.New("Order", "ord-m2", "OrderPlaced", []byte(`{"id":"m2"}`)),
		event.New("Order", "ord-m3", "OrderPlaced", []byte(`{"id":"m3"}`)),
	}

	err := writer.WithTransaction(ctx, func(tx pgx.Tx) error {
		for _, env := range events {
			if err := writer.Enqueue(ctx, tx, env); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		t.Fatalf("WithTransaction failed: %v", err)
	}

	if got := mustQueryInt(t, pool, "SELECT COUNT(*) FROM outbox_events"); got != 3 {
		t.Fatalf("expected 3 outbox rows, got %d", got)
	}
}

func TestMultipleEnqueues_RollbackAll(t *testing.T) {
	pool := requirePostgres(t)
	ctx := context.Background()
	writer := mustNewWriter(t, pool)

	events := []event.Envelope{
		event.New("Order", "ord-r1", "OrderPlaced", []byte(`{"id":"r1"}`)),
		event.New("Order", "ord-r2", "OrderPlaced", []byte(`{"id":"r2"}`)),
		event.New("Order", "ord-r3", "OrderPlaced", []byte(`{"id":"r3"}`)),
	}

	err := writer.WithTransaction(ctx, func(tx pgx.Tx) error {
		for _, env := range events {
			if err := writer.Enqueue(ctx, tx, env); err != nil {
				return err
			}
		}
		return errors.New("late failure after all enqueues")
	})
	if err == nil {
		t.Fatal("expected error from WithTransaction")
	}

	if got := mustQueryInt(t, pool, "SELECT COUNT(*) FROM outbox_events"); got != 0 {
		t.Fatalf("expected 0 outbox rows after rollback, got %d", got)
	}
}

func TestEnvelopeFieldPersistence(t *testing.T) {
	pool := requirePostgres(t)
	ctx := context.Background()
	writer := mustNewWriter(t, pool)

	payload := []byte(`{"order_id":"persist-test","amount":250.00,"items":["a","b"]}`)
	env := event.New("Order", "ord-persist", "OrderPlaced", payload)
	env = env.WithHeader("traceparent", "00-abcdef1234567890-fedcba0987654321-01")
	env = env.WithHeader("x-custom", "custom-value")

	err := writer.WithTransaction(ctx, func(tx pgx.Tx) error {
		return writer.Enqueue(ctx, tx, env)
	})
	if err != nil {
		t.Fatalf("WithTransaction failed: %v", err)
	}

	var (
		id            string
		aggregateType string
		aggregateID   string
		eventType     string
		payloadDB     []byte
		headersDB     []byte
		status        string
		retryCount    int
	)
	err = pool.QueryRow(ctx, `
		SELECT id, aggregate_type, aggregate_id, event_type,
		       payload, headers, status, retry_count
		FROM outbox_events WHERE aggregate_id = $1
	`, "ord-persist").Scan(&id, &aggregateType, &aggregateID, &eventType,
		&payloadDB, &headersDB, &status, &retryCount)
	if err != nil {
		t.Fatalf("failed to read back outbox row: %v", err)
	}

	if id != env.ID.String() {
		t.Fatalf("ID mismatch: got %s, want %s", id, env.ID.String())
	}
	if aggregateType != "Order" {
		t.Fatalf("aggregate_type mismatch: got %s", aggregateType)
	}
	if aggregateID != "ord-persist" {
		t.Fatalf("aggregate_id mismatch: got %s", aggregateID)
	}
	if eventType != "OrderPlaced" {
		t.Fatalf("event_type mismatch: got %s", eventType)
	}
	if status != "PENDING" {
		t.Fatalf("status mismatch: got %s, want PENDING", status)
	}
	if retryCount != 0 {
		t.Fatalf("retry_count mismatch: got %d, want 0", retryCount)
	}

	var gotPayload, wantPayload map[string]any
	if err := json.Unmarshal(payloadDB, &gotPayload); err != nil {
		t.Fatalf("unmarshal payloadDB: %v", err)
	}
	if err := json.Unmarshal(payload, &wantPayload); err != nil {
		t.Fatalf("unmarshal wantPayload: %v", err)
	}
	if fmt.Sprint(gotPayload) != fmt.Sprint(wantPayload) {
		t.Fatalf("payload mismatch:\n  got:  %v\n  want: %v", gotPayload, wantPayload)
	}

	var headers map[string]string
	if err := json.Unmarshal(headersDB, &headers); err != nil {
		t.Fatalf("failed to unmarshal headers: %v", err)
	}
	if headers["traceparent"] != "00-abcdef1234567890-fedcba0987654321-01" {
		t.Fatalf("traceparent header mismatch: got %q", headers["traceparent"])
	}
	if headers["x-custom"] != "custom-value" {
		t.Fatalf("x-custom header mismatch: got %q", headers["x-custom"])
	}
}

func TestEnqueue_NilHeadersAndZeroTimestamp(t *testing.T) {
	pool := requirePostgres(t)
	ctx := context.Background()
	writer := mustNewWriter(t, pool)

	manualEnv := event.New("Order", "ord-manual", "OrderPlaced", []byte(`{"manual":true}`))
	manualEnv.Headers = nil
	manualEnv.CreatedAt = time.Time{}

	err := writer.WithTransaction(ctx, func(tx pgx.Tx) error {
		return writer.Enqueue(ctx, tx, manualEnv)
	})
	if err != nil {
		t.Fatalf("WithTransaction failed: %v", err)
	}

	var headersRaw string
	var createdAt time.Time
	if err := pool.QueryRow(ctx, `
		SELECT headers::text, created_at FROM outbox_events WHERE aggregate_id = $1
	`, "ord-manual").Scan(&headersRaw, &createdAt); err != nil {
		t.Fatalf("query failed: %v", err)
	}
	if headersRaw != "{}" {
		t.Fatalf("expected headers JSONB '{}', got %q", headersRaw)
	}
	if createdAt.Year() < 2024 {
		t.Fatalf("expected defaulted non-zero created_at, got %v", createdAt)
	}
}

func TestWithTableName_CustomTable(t *testing.T) {
	pool := requirePostgres(t)
	ctx := context.Background()

	_, err := pool.Exec(ctx, `
		CREATE TABLE IF NOT EXISTS custom_outbox_events (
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
			published_at    TIMESTAMPTZ
		);
		TRUNCATE custom_outbox_events;
	`)
	if err != nil {
		t.Fatalf("failed to create custom table: %v", err)
	}

	writer := mustNewWriter(t, pool, outbox.WithTableName("public.custom_outbox_events"))
	env := event.New("Order", "ord-custom", "OrderPlaced", []byte(`{"custom":true}`))

	if err := writer.WithTransaction(ctx, func(tx pgx.Tx) error {
		return writer.Enqueue(ctx, tx, env)
	}); err != nil {
		t.Fatalf("WithTransaction on custom table failed: %v", err)
	}

	if got := mustQueryInt(t, pool, "SELECT COUNT(*) FROM public.custom_outbox_events WHERE aggregate_id = $1", "ord-custom"); got != 1 {
		t.Fatalf("expected 1 row in custom_outbox_events, got %d", got)
	}
}

func TestEnsureSchema_IdempotentAndUpgradesLegacyTable(t *testing.T) {
	pool := requirePostgres(t)
	ctx := context.Background()

	// 1. Fresh default schema + repeated idempotent call.
	if _, err := pool.Exec(ctx, "DROP TABLE IF EXISTS outbox_events"); err != nil {
		t.Fatalf("drop outbox_events: %v", err)
	}
	if err := outbox.EnsureSchema(ctx, pool); err != nil {
		t.Fatalf("EnsureSchema fresh: %v", err)
	}
	if err := outbox.EnsureSchema(ctx, pool); err != nil {
		t.Fatalf("EnsureSchema repeat: %v", err)
	}

	var indexCount int
	if err := pool.QueryRow(ctx, `
		SELECT COUNT(*)
		FROM pg_indexes
		WHERE schemaname = 'public'
		  AND tablename = 'outbox_events'
		  AND indexname IN (
			'idx_outbox_events_pending',
			'idx_outbox_events_inflight',
			'idx_outbox_events_published',
			'idx_outbox_events_aggregate_active'
		  )
	`).Scan(&indexCount); err != nil {
		t.Fatalf("count outbox indexes: %v", err)
	}
	if indexCount != 4 {
		t.Fatalf("expected 4 canonical outbox indexes, got %d", indexCount)
	}

	// 2. Upgrade a 000001-only schema cleanly without leaving outdated/duplicate indexes.
	if _, err := pool.Exec(ctx, "DROP TABLE IF EXISTS outbox_events"); err != nil {
		t.Fatalf("drop outbox_events for 000001 test: %v", err)
	}
	v1SQL, err := outbox.Migrations.ReadFile("migrations/000001_create_outbox_table.up.sql")
	if err != nil {
		t.Fatalf("read embedded 000001: %v", err)
	}
	if _, err := pool.Exec(ctx, string(v1SQL)); err != nil {
		t.Fatalf("apply 000001: %v", err)
	}
	if err := outbox.EnsureSchema(ctx, pool); err != nil {
		t.Fatalf("EnsureSchema upgrade from 000001: %v", err)
	}

	var hasClaimToken bool
	if err := pool.QueryRow(ctx, `
		SELECT EXISTS (
			SELECT 1
			FROM information_schema.columns
			WHERE table_schema = 'public'
			  AND table_name = 'outbox_events'
			  AND column_name = 'claim_token'
		)
	`).Scan(&hasClaimToken); err != nil {
		t.Fatalf("check claim_token column: %v", err)
	}
	if !hasClaimToken {
		t.Fatal("expected EnsureSchema to add claim_token column")
	}

	var pendingDef string
	if err := pool.QueryRow(ctx, `
		SELECT indexdef FROM pg_indexes
		WHERE schemaname = 'public' AND tablename = 'outbox_events' AND indexname = 'idx_outbox_events_pending'
	`).Scan(&pendingDef); err != nil {
		t.Fatalf("query pending indexdef: %v", err)
	}
	if !strings.Contains(strings.ToLower(pendingDef), "include (next_retry_at)") {
		t.Fatalf("expected upgraded idx_outbox_events_pending with INCLUDE (next_retry_at), got: %s", pendingDef)
	}

	// 3. Custom schema-qualified table creation and enqueueing.
	if _, err := pool.Exec(ctx, "DROP TABLE IF EXISTS public.custom_ensure_outbox"); err != nil {
		t.Fatalf("drop custom_ensure_outbox: %v", err)
	}
	if err := outbox.EnsureSchema(ctx, pool, outbox.WithTableName("public.custom_ensure_outbox")); err != nil {
		t.Fatalf("EnsureSchema custom table: %v", err)
	}
	writer := mustNewWriter(t, pool, outbox.WithTableName("public.custom_ensure_outbox"))
	env := event.New("Order", "ord-ensure-1", "OrderPlaced", []byte(`{"ok":true}`))
	if err := writer.WithTransaction(ctx, func(tx pgx.Tx) error {
		return writer.Enqueue(ctx, tx, env)
	}); err != nil {
		t.Fatalf("enqueue into custom_ensure_outbox: %v", err)
	}
	if got := mustQueryInt(t, pool, "SELECT COUNT(*) FROM public.custom_ensure_outbox WHERE aggregate_id = $1", "ord-ensure-1"); got != 1 {
		t.Fatalf("expected 1 row in custom_ensure_outbox, got %d", got)
	}
}
