//go:build integration

package relay_test

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/segmentio/kafka-go"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/postgres"
	"github.com/testcontainers/testcontainers-go/wait"

	"github.com/Ayush4958/dualguard/pkg/relay"
	"github.com/Ayush4958/dualguard/internal/testinfra"
	"github.com/Ayush4958/dualguard/pkg/event"
	"github.com/Ayush4958/dualguard/pkg/outbox"
)

var (
	sharedPool    *pgxpool.Pool
	sharedBrokers []string
)

func TestMain(m *testing.M) {
	flag.Parse()
	if testing.Short() {
		os.Exit(m.Run())
	}

	ctx := context.Background()

	pgContainer, err := postgres.Run(ctx,
		"postgres:16-alpine",
		postgres.WithDatabase("dualguard_relay_test"),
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

	kafkaContainer, brokers, err := testinfra.StartApacheKafka(ctx)
	if err != nil {
		_ = pgContainer.Terminate(ctx)
		fmt.Fprintf(os.Stderr, "failed to start kafka container: %v\n", err)
		os.Exit(1)
	}
	sharedBrokers = brokers

	cleanup := func() {
		if sharedPool != nil {
			sharedPool.Close()
		}
		_ = kafkaContainer.Terminate(ctx)
		_ = pgContainer.Terminate(ctx)
	}

	connStr, err := pgContainer.ConnectionString(ctx, "sslmode=disable")
	if err != nil {
		cleanup()
		fmt.Fprintf(os.Stderr, "postgres connection string: %v\n", err)
		os.Exit(1)
	}

	sharedPool, err = pgxpool.New(ctx, connStr)
	if err != nil {
		cleanup()
		fmt.Fprintf(os.Stderr, "pgxpool.New: %v\n", err)
		os.Exit(1)
	}

	// Apply Phase 1 & Phase 2 outbox migrations in order.
	migrationsDir := filepath.Join("..", "..", "pkg", "outbox", "migrations")
	entries, err := os.ReadDir(migrationsDir)
	if err != nil {
		cleanup()
		fmt.Fprintf(os.Stderr, "read migrations dir: %v\n", err)
		os.Exit(1)
	}

	var upFiles []string
	for _, e := range entries {
		if !e.IsDir() && strings.HasSuffix(e.Name(), ".up.sql") {
			upFiles = append(upFiles, e.Name())
		}
	}
	sort.Strings(upFiles)

	for _, name := range upFiles {
		sqlBytes, err := os.ReadFile(filepath.Join(migrationsDir, name))
		if err != nil {
			cleanup()
			fmt.Fprintf(os.Stderr, "read migration %s: %v\n", name, err)
			os.Exit(1)
		}
		if _, err := sharedPool.Exec(ctx, string(sqlBytes)); err != nil {
			cleanup()
			fmt.Fprintf(os.Stderr, "apply migration %s: %v\n", name, err)
			os.Exit(1)
		}
	}

	code := m.Run()
	cleanup()
	os.Exit(code)
}

func requireInfra(t *testing.T) (*pgxpool.Pool, []string) {
	t.Helper()
	if testing.Short() {
		t.Skip("skipping relay integration test in -short mode")
	}
	if sharedPool == nil || len(sharedBrokers) == 0 {
		t.Fatal("shared PostgreSQL/Kafka infrastructure is not initialized")
	}
	if _, err := sharedPool.Exec(context.Background(), "TRUNCATE outbox_events"); err != nil {
		t.Fatalf("failed to truncate outbox_events: %v", err)
	}
	return sharedPool, sharedBrokers
}

func quietLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

func createTopic(t *testing.T, broker, topic string, partitions int) {
	t.Helper()
	conn, err := kafka.Dial("tcp", broker)
	if err != nil {
		t.Fatalf("dial kafka %s: %v", broker, err)
	}
	defer conn.Close()

	var createErr error
	controller, err := conn.Controller()
	if err == nil {
		if ctrlConn, dialErr := kafka.Dial("tcp", net.JoinHostPort(controller.Host, fmt.Sprintf("%d", controller.Port))); dialErr == nil {
			createErr = ctrlConn.CreateTopics(kafka.TopicConfig{
				Topic:             topic,
				NumPartitions:     partitions,
				ReplicationFactor: 1,
			})
			_ = ctrlConn.Close()
		} else {
			createErr = conn.CreateTopics(kafka.TopicConfig{
				Topic:             topic,
				NumPartitions:     partitions,
				ReplicationFactor: 1,
			})
		}
	} else {
		createErr = conn.CreateTopics(kafka.TopicConfig{
			Topic:             topic,
			NumPartitions:     partitions,
			ReplicationFactor: 1,
		})
	}
	if createErr != nil {
		t.Fatalf("create topic %s: %v", topic, createErr)
	}

	// Wait until all partition leaders are elected and visible in cluster metadata.
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		parts, err := conn.ReadPartitions(topic)
		if err == nil && len(parts) == partitions {
			allReady := true
			for _, p := range parts {
				if p.Leader.ID < 0 {
					allReady = false
					break
				}
			}
			if allReady {
				return
			}
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %d partitions on topic %q", partitions, topic)
}

func readAllFromTopic(t *testing.T, brokers []string, topic string, partitions, expected int, timeout time.Duration) []kafka.Message {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()

	var (
		mu        sync.Mutex
		collected = make([]kafka.Message, 0, expected)
		wg        sync.WaitGroup
	)

	for p := 0; p < partitions; p++ {
		wg.Add(1)
		go func(partition int) {
			defer wg.Done()
			reader := kafka.NewReader(kafka.ReaderConfig{
				Brokers:     brokers,
				Topic:       topic,
				Partition:   partition,
				StartOffset: kafka.FirstOffset,
				MinBytes:    1,
				MaxBytes:    10e6,
				MaxWait:     200 * time.Millisecond,
			})
			defer reader.Close()

			for {
				msg, err := reader.ReadMessage(ctx)
				if err != nil {
					return
				}
				mu.Lock()
				collected = append(collected, msg)
				done := len(collected) >= expected
				mu.Unlock()
				if done {
					cancel()
					return
				}
			}
		}(p)
	}

	wg.Wait()

	if len(collected) != expected {
		t.Fatalf("expected %d kafka messages on %q, got %d", expected, topic, len(collected))
	}
	return collected
}

func waitUntilCount(t *testing.T, pool *pgxpool.Pool, query string, want int, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		var got int
		if err := pool.QueryRow(context.Background(), query).Scan(&got); err == nil && got == want {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	var final int
	_ = pool.QueryRow(context.Background(), query).Scan(&final)
	t.Fatalf("timed out waiting for %q = %d (last=%d)", query, want, final)
}

func startRelayAsync(t *testing.T, r *relay.Relay) func() {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- r.Start(ctx)
	}()
	return func() {
		cancel()
		if err := <-done; err != nil {
			t.Fatalf("Relay.Start shutdown error: %v", err)
		}
	}
}

func mustNewWriter(t *testing.T, pool *pgxpool.Pool) outbox.Writer {
	t.Helper()
	w, err := outbox.NewWriter(pool)
	if err != nil {
		t.Fatalf("outbox.NewWriter: %v", err)
	}
	return w
}

func TestRelay_EndToEndDispatch(t *testing.T) {
	pool, brokers := requireInfra(t)
	topic := "e2e-dispatch-events"
	createTopic(t, brokers[0], topic, 3)

	writer := mustNewWriter(t, pool)
	const total = 50
	expectedIDs := make(map[uuid.UUID]bool, total)

	ctx := context.Background()
	for i := 0; i < total; i++ {
		env := event.New("Order", fmt.Sprintf("ord-%d", i%5), "OrderPlaced", []byte(fmt.Sprintf(`{"seq":%d}`, i))).
			WithHeader("traceparent", fmt.Sprintf("00-trace-%d-01", i))
		expectedIDs[env.ID] = false

		if err := writer.WithTransaction(ctx, func(tx pgx.Tx) error {
			return writer.Enqueue(ctx, tx, env)
		}); err != nil {
			t.Fatalf("enqueue %d: %v", i, err)
		}
	}

	r, err := relay.New(pool, brokers,
		relay.WithDefaultTopic(topic),
		relay.WithWorkerCount(2),
		relay.WithBatchSize(20),
		relay.WithPollInterval(25*time.Millisecond),
		relay.WithPublishTimeout(30*time.Second),
		relay.WithLogger(quietLogger()),
	)
	if err != nil {
		t.Fatalf("relay.New: %v", err)
	}
	stop := startRelayAsync(t, r)
	defer stop()

	waitUntilCount(t, pool, "SELECT COUNT(*) FROM outbox_events WHERE status = 'PUBLISHED'", total, 15*time.Second)

	msgs := readAllFromTopic(t, brokers, topic, 3, total, 10*time.Second)
	for _, msg := range msgs {
		var env event.Envelope
		if err := json.Unmarshal(msg.Value, &env); err != nil {
			t.Fatalf("unmarshal kafka message: %v", err)
		}
		if _, ok := expectedIDs[env.ID]; !ok {
			t.Fatalf("unexpected event ID %s in Kafka", env.ID)
		}
		var hasTraceparent bool
		for _, h := range msg.Headers {
			if h.Key == "traceparent" && strings.HasPrefix(string(h.Value), "00-trace-") {
				hasTraceparent = true
				break
			}
		}
		if !hasTraceparent {
			t.Fatalf("expected traceparent header on Kafka message %s, got %+v", env.ID, msg.Headers)
		}
		expectedIDs[env.ID] = true
	}
	for id, seen := range expectedIDs {
		if !seen {
			t.Fatalf("event %s missing from Kafka", id)
		}
	}
}

func TestRelay_ConcurrentWorkersNoDuplicates(t *testing.T) {
	pool, brokers := requireInfra(t)
	topic := "concurrent-workers-events"
	createTopic(t, brokers[0], topic, 3)

	writer := mustNewWriter(t, pool)
	const total = 200
	ctx := context.Background()

	if err := writer.WithTransaction(ctx, func(tx pgx.Tx) error {
		for i := 0; i < total; i++ {
			env := event.New("Order", fmt.Sprintf("agg-%d", i), "OrderPlaced", []byte(fmt.Sprintf(`{"i":%d}`, i)))
			if err := writer.Enqueue(ctx, tx, env); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatalf("seed 200 events: %v", err)
	}

	r, err := relay.New(pool, brokers,
		relay.WithDefaultTopic(topic),
		relay.WithWorkerCount(8),
		relay.WithBatchSize(10),
		relay.WithPollInterval(15*time.Millisecond),
		relay.WithPublishTimeout(30*time.Second),
		relay.WithLogger(quietLogger()),
	)
	if err != nil {
		t.Fatalf("relay.New: %v", err)
	}
	stop := startRelayAsync(t, r)
	defer stop()

	waitUntilCount(t, pool, "SELECT COUNT(*) FROM outbox_events WHERE status = 'PUBLISHED'", total, 20*time.Second)

	msgs := readAllFromTopic(t, brokers, topic, 3, total, 10*time.Second)
	seen := make(map[uuid.UUID]int, total)
	for _, msg := range msgs {
		var env event.Envelope
		if err := json.Unmarshal(msg.Value, &env); err != nil {
			t.Fatalf("unmarshal message: %v", err)
		}
		seen[env.ID]++
		if seen[env.ID] > 1 {
			t.Fatalf("duplicate event ID %s published under SKIP LOCKED", env.ID)
		}
	}
	if len(seen) != total {
		t.Fatalf("expected %d unique event IDs, got %d", total, len(seen))
	}
}

func TestRelay_PerAggregatePartitionOrdering(t *testing.T) {
	pool, brokers := requireInfra(t)
	topic := "partition-ordering-events"
	createTopic(t, brokers[0], topic, 3)

	writer := mustNewWriter(t, pool)
	ctx := context.Background()
	aggregates := []string{"ord-ordered-1", "ord-ordered-2"}
	const perAgg = 20

	type seqPayload struct {
		Seq int `json:"seq"`
	}

	for seq := 1; seq <= perAgg; seq++ {
		for _, agg := range aggregates {
			payload, _ := json.Marshal(seqPayload{Seq: seq})
			env := event.New("Order", agg, "OrderUpdated", payload)
			if err := writer.WithTransaction(ctx, func(tx pgx.Tx) error {
				return writer.Enqueue(ctx, tx, env)
			}); err != nil {
				t.Fatalf("enqueue %s seq %d: %v", agg, seq, err)
			}
			// Ensure strictly increasing CreatedAt timestamps.
			time.Sleep(1 * time.Millisecond)
		}
	}

	// Multi-worker strict ordering prevents interleaving and retry overtaking.
	r, err := relay.New(pool, brokers,
		relay.WithDefaultTopic(topic),
		relay.WithWorkerCount(4),
		relay.WithStrictAggregateOrdering(true),
		relay.WithBatchSize(50),
		relay.WithPollInterval(20*time.Millisecond),
		relay.WithPublishTimeout(30*time.Second),
		relay.WithLogger(quietLogger()),
	)
	if err != nil {
		t.Fatalf("relay.New: %v", err)
	}
	stop := startRelayAsync(t, r)
	defer stop()

	waitUntilCount(t, pool, "SELECT COUNT(*) FROM outbox_events WHERE status = 'PUBLISHED'", len(aggregates)*perAgg, 15*time.Second)

	msgs := readAllFromTopic(t, brokers, topic, 3, len(aggregates)*perAgg, 10*time.Second)
	partitionsByAgg := make(map[string]map[int]bool)
	seqsByAgg := make(map[string][]int)

	for _, msg := range msgs {
		var env event.Envelope
		if err := json.Unmarshal(msg.Value, &env); err != nil {
			t.Fatalf("unmarshal envelope: %v", err)
		}
		var p seqPayload
		if err := json.Unmarshal(env.Payload, &p); err != nil {
			t.Fatalf("unmarshal seqPayload: %v", err)
		}
		if partitionsByAgg[env.AggregateID] == nil {
			partitionsByAgg[env.AggregateID] = make(map[int]bool)
		}
		partitionsByAgg[env.AggregateID][msg.Partition] = true
		seqsByAgg[env.AggregateID] = append(seqsByAgg[env.AggregateID], p.Seq)
	}

	for _, agg := range aggregates {
		if len(partitionsByAgg[agg]) != 1 {
			t.Fatalf("aggregate %s spread across partitions %v; expected single partition", agg, partitionsByAgg[agg])
		}
		got := seqsByAgg[agg]
		if len(got) != perAgg {
			t.Fatalf("aggregate %s: expected %d events, got %d", agg, perAgg, len(got))
		}
		for i, seq := range got {
			if seq != i+1 {
				t.Fatalf("aggregate %s out of order at index %d: got seq %d, want %d (full=%v)", agg, i, seq, i+1, got)
			}
		}
	}
}

func TestRelay_StaleInFlightRecovery(t *testing.T) {
	pool, brokers := requireInfra(t)
	topic := "stale-inflight-events"
	createTopic(t, brokers[0], topic, 3)

	ctx := context.Background()
	const total = 5
	for i := 0; i < total; i++ {
		id := uuid.Must(uuid.NewV7())
		if _, err := pool.Exec(ctx, `
			INSERT INTO outbox_events (
				id, aggregate_type, aggregate_id, event_type,
				payload, headers, status, retry_count, claimed_at, created_at
			) VALUES ($1, 'Order', $2, 'OrderPlaced', $3, '{}'::jsonb, 'IN_FLIGHT', 0, NOW() - INTERVAL '2 minutes', NOW() - INTERVAL '2 minutes')
		`, id, fmt.Sprintf("stale-%d", i), []byte(`{"stale":true}`)); err != nil {
			t.Fatalf("insert stale row %d: %v", i, err)
		}
	}

	r, err := relay.New(pool, brokers,
		relay.WithDefaultTopic(topic),
		relay.WithWorkerCount(1),
		relay.WithClaimTimeout(5*time.Second),
		relay.WithPollInterval(25*time.Millisecond),
		relay.WithPublishTimeout(30*time.Second),
		relay.WithLogger(quietLogger()),
	)
	if err != nil {
		t.Fatalf("relay.New: %v", err)
	}
	stop := startRelayAsync(t, r)
	defer stop()

	waitUntilCount(t, pool, "SELECT COUNT(*) FROM outbox_events WHERE status = 'PUBLISHED'", total, 15*time.Second)
	_ = readAllFromTopic(t, brokers, topic, 3, total, 10*time.Second)
}

func TestRelay_RetryBackoffAndDeadLetter(t *testing.T) {
	pool, brokers := requireInfra(t)
	ctx := context.Background()
	writer := mustNewWriter(t, pool)

	env := event.New("Order", "ord-deadletter", "OrderPlaced", []byte(`{"fail":true}`))
	if err := writer.WithTransaction(ctx, func(tx pgx.Tx) error {
		return writer.Enqueue(ctx, tx, env)
	}); err != nil {
		t.Fatalf("enqueue: %v", err)
	}

	// Find an unused localhost TCP port so dial fails immediately.
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen ephemeral port: %v", err)
	}
	deadAddr := ln.Addr().String()
	_ = ln.Close()

	r, err := relay.New(pool, []string{deadAddr},
		relay.WithDefaultTopic("unreachable-topic"),
		relay.WithWorkerCount(1),
		relay.WithPollInterval(20*time.Millisecond),
		relay.WithPublishTimeout(300*time.Millisecond),
		relay.WithMaxRetries(3),
		relay.WithBackoff(30*time.Millisecond, 60*time.Millisecond),
		relay.WithLogger(quietLogger()),
	)
	if err != nil {
		t.Fatalf("relay.New: %v", err)
	}
	stop := startRelayAsync(t, r)

	waitUntilCount(t, pool, "SELECT COUNT(*) FROM outbox_events WHERE status = 'FAILED' AND retry_count = 3", 1, 15*time.Second)
	stop()

	var lastError string
	if err := pool.QueryRow(ctx, "SELECT COALESCE(last_error, '') FROM outbox_events WHERE id = $1", env.ID).Scan(&lastError); err != nil {
		t.Fatalf("query last_error: %v", err)
	}
	if lastError == "" {
		t.Fatal("expected non-empty last_error on FAILED row")
	}

	// Now verify transient failure recovery: insert a PENDING event, fail it once via Marker,
	// ensure next_retry_at is in the future, then start a healthy Relay and verify recovery.
	transient := event.New("Order", "ord-recover", "OrderPlaced", []byte(`{"recover":true}`))
	if err := writer.WithTransaction(ctx, func(tx pgx.Tx) error {
		return writer.Enqueue(ctx, tx, transient)
	}); err != nil {
		t.Fatalf("enqueue transient: %v", err)
	}

	cfg := relay.DefaultConfig()
	cfg.BaseBackoff = 150 * time.Millisecond
	cfg.MaxBackoff = 300 * time.Millisecond
	cfg.MaxRetries = 5
	poller, err := relay.NewPollerWithConfig(pool, cfg)
	if err != nil {
		t.Fatalf("NewPollerWithConfig: %v", err)
	}
	claimed, err := poller.ClaimBatch(ctx, 10)
	if err != nil || len(claimed) != 1 || claimed[0].Envelope.ID != transient.ID {
		t.Fatalf("ClaimBatch transient failed: len=%d err=%v", len(claimed), err)
	}
	marker, err := relay.NewMarker(pool, cfg)
	if err != nil {
		t.Fatalf("NewMarker: %v", err)
	}
	// A stale fencing token must NOT modify the active IN_FLIGHT claim.
	staleToken := uuid.Must(uuid.NewV7())
	if err := marker.MarkFailed(ctx, []relay.FailureUpdate{{
		EventID:    transient.ID,
		ClaimToken: staleToken,
		RetryCount: 0,
		Err:        errors.New("zombie worker failure"),
	}}); err != nil {
		t.Fatalf("stale MarkFailed returned unexpected error: %v", err)
	}
	var statusAfterStale string
	if err := pool.QueryRow(ctx, `SELECT status FROM outbox_events WHERE id = $1`, transient.ID).Scan(&statusAfterStale); err != nil {
		t.Fatalf("query status after stale fence: %v", err)
	}
	if statusAfterStale != "IN_FLIGHT" {
		t.Fatalf("stale fencing token clobbered active claim: status=%s", statusAfterStale)
	}
	if err := marker.MarkFailed(ctx, []relay.FailureUpdate{{
		EventID:    transient.ID,
		ClaimToken: claimed[0].ClaimToken,
		RetryCount: 0,
		Err:        errors.New("transient broker timeout"),
	}}); err != nil {
		t.Fatalf("MarkFailed: %v", err)
	}

	var status string
	var retryCount int
	var nextRetryAt time.Time
	if err := pool.QueryRow(ctx, `
		SELECT status, retry_count, next_retry_at FROM outbox_events WHERE id = $1
	`, transient.ID).Scan(&status, &retryCount, &nextRetryAt); err != nil {
		t.Fatalf("query transient row: %v", err)
	}
	if status != "PENDING" || retryCount != 1 {
		t.Fatalf("expected status=PENDING retry_count=1, got status=%s retry_count=%d", status, retryCount)
	}

	recoveryTopic := "recovery-events"
	createTopic(t, brokers[0], recoveryTopic, 3)

	healthyRelay, err := relay.New(pool, brokers,
		relay.WithDefaultTopic(recoveryTopic),
		relay.WithWorkerCount(1),
		relay.WithPollInterval(25*time.Millisecond),
		relay.WithPublishTimeout(30*time.Second),
		relay.WithLogger(quietLogger()),
	)
	if err != nil {
		t.Fatalf("healthy relay.New: %v", err)
	}
	stopHealthy := startRelayAsync(t, healthyRelay)
	defer stopHealthy()

	waitUntilCount(t, pool, "SELECT COUNT(*) FROM outbox_events WHERE id = '"+transient.ID.String()+"' AND status = 'PUBLISHED'", 1, 15*time.Second)
	_ = readAllFromTopic(t, brokers, recoveryTopic, 3, 1, 10*time.Second)
}

func TestCleaner_PurgesExpiredOnly(t *testing.T) {
	pool, _ := requireInfra(t)
	ctx := context.Background()

	insertRow := func(status string, publishedAge time.Duration) uuid.UUID {
		id := uuid.Must(uuid.NewV7())
		var publishedAt any
		if status == "PUBLISHED" {
			publishedAt = time.Now().UTC().Add(-publishedAge)
		}
		if _, err := pool.Exec(ctx, `
			INSERT INTO outbox_events (
				id, aggregate_type, aggregate_id, event_type,
				payload, headers, status, retry_count, published_at
			) VALUES ($1, 'Order', 'ord-clean', 'OrderPlaced', '{"ok":true}'::jsonb, '{}'::jsonb, $2, 0, $3)
		`, id, status, publishedAt); err != nil {
			t.Fatalf("insert %s row: %v", status, err)
		}
		return id
	}

	for i := 0; i < 3; i++ {
		insertRow("PUBLISHED", 48*time.Hour)
	}
	for i := 0; i < 2; i++ {
		insertRow("PUBLISHED", 1*time.Hour)
		insertRow("PENDING", 0)
	}

	cfg := relay.DefaultConfig()
	cfg.RetentionTime = 24 * time.Hour
	cfg.CleanBatchSize = 100
	cleaner, err := relay.NewCleaner(pool, cfg)
	if err != nil {
		t.Fatalf("NewCleaner: %v", err)
	}

	deleted, err := cleaner.CleanOnce(ctx)
	if err != nil {
		t.Fatalf("CleanOnce: %v", err)
	}
	if deleted != 3 {
		t.Fatalf("expected 3 expired rows deleted, got %d", deleted)
	}

	var remainingPublished, remainingPending int
	if err := pool.QueryRow(ctx, "SELECT COUNT(*) FROM outbox_events WHERE status = 'PUBLISHED'").Scan(&remainingPublished); err != nil {
		t.Fatalf("count published: %v", err)
	}
	if err := pool.QueryRow(ctx, "SELECT COUNT(*) FROM outbox_events WHERE status = 'PENDING'").Scan(&remainingPending); err != nil {
		t.Fatalf("count pending: %v", err)
	}
	if remainingPublished != 2 || remainingPending != 2 {
		t.Fatalf("expected 2 published + 2 pending remaining, got published=%d pending=%d", remainingPublished, remainingPending)
	}
}
