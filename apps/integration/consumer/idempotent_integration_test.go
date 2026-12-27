//go:build integration

package consumer_test

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"net"
	"os"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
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
	"github.com/Ayush4958/dualguard/apps/internal/testinfra"
	"github.com/Ayush4958/dualguard/pkg/consumer"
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
		postgres.WithDatabase("dualguard_consumer_test"),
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

	// Apply embedded outbox migrations (for end-to-end Phase 1->2->3 test) + consumer migrations.
	applyMigrationsFS(ctx, sharedPool, outbox.Migrations, "outbox", cleanup)
	applyMigrationsFS(ctx, sharedPool, consumer.Migrations, "consumer", cleanup)

	if _, err := sharedPool.Exec(ctx, `
		CREATE TABLE IF NOT EXISTS processed_orders (
			id         SERIAL PRIMARY KEY,
			event_id   UUID NOT NULL,
			order_id   VARCHAR(255) NOT NULL,
			handler    VARCHAR(255) NOT NULL,
			created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
		);
	`); err != nil {
		cleanup()
		fmt.Fprintf(os.Stderr, "create processed_orders table: %v\n", err)
		os.Exit(1)
	}

	code := m.Run()
	cleanup()
	os.Exit(code)
}

func applyMigrationsFS(ctx context.Context, pool *pgxpool.Pool, fsys fs.FS, label string, cleanup func()) {
	entries, err := fs.ReadDir(fsys, "migrations")
	if err != nil {
		cleanup()
		fmt.Fprintf(os.Stderr, "read embedded %s migrations: %v\n", label, err)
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
		sqlBytes, err := fs.ReadFile(fsys, "migrations/"+name)
		if err != nil {
			cleanup()
			fmt.Fprintf(os.Stderr, "read embedded %s migration %s: %v\n", label, name, err)
			os.Exit(1)
		}
		if _, err := pool.Exec(ctx, string(sqlBytes)); err != nil {
			cleanup()
			fmt.Fprintf(os.Stderr, "apply %s migration %s: %v\n", label, name, err)
			os.Exit(1)
		}
	}
}

func requireInfra(t *testing.T) (*pgxpool.Pool, []string) {
	t.Helper()
	if testing.Short() {
		t.Skip("skipping consumer integration test in -short mode")
	}
	if sharedPool == nil || len(sharedBrokers) == 0 {
		t.Fatal("shared PostgreSQL/Kafka infrastructure is not initialized")
	}
	if _, err := sharedPool.Exec(context.Background(), "TRUNCATE outbox_events, idempotency_keys, processed_orders"); err != nil {
		t.Fatalf("failed to truncate tables: %v", err)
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
	if controller, err := conn.Controller(); err == nil {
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

	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if parts, err := conn.ReadPartitions(topic); err == nil && len(parts) == partitions {
			allElected := true
			for _, p := range parts {
				if p.Leader.ID < 0 {
					allElected = false
					break
				}
			}
			if allElected {
				return
			}
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %d partitions on topic %q", partitions, topic)
}

func produceEnvelopes(t *testing.T, brokers []string, topic string, envs ...event.Envelope) {
	t.Helper()
	w := &kafka.Writer{
		Addr:         kafka.TCP(brokers...),
		Topic:        topic,
		Balancer:     &kafka.Hash{},
		RequiredAcks: kafka.RequireAll,
	}
	defer w.Close()

	msgs := make([]kafka.Message, 0, len(envs))
	for _, env := range envs {
		b, err := json.Marshal(env)
		if err != nil {
			t.Fatalf("marshal envelope: %v", err)
		}
		msgs = append(msgs, kafka.Message{
			Key:   []byte(env.AggregateID),
			Value: b,
		})
	}

	var lastErr error
	for attempt := 0; attempt < 40; attempt++ {
		if err := w.WriteMessages(context.Background(), msgs...); err == nil {
			return
		} else {
			lastErr = err
		}
		time.Sleep(250 * time.Millisecond)
	}
	t.Fatalf("write kafka messages: %v", lastErr)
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

func startConsumerAsync(t *testing.T, c *consumer.Consumer) func() {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- c.Start(ctx)
	}()
	return func() {
		cancel()
		if err := <-done; err != nil {
			t.Fatalf("Consumer.Start error: %v", err)
		}
	}
}

func TestConsumer_DuplicateSuppression(t *testing.T) {
	pool, brokers := requireInfra(t)
	topic := "consumer-dedup-test"
	createTopic(t, brokers[0], topic, 3)

	c, err := consumer.New(pool, brokers, "shipping-dedup-grp", topic,
		consumer.WithLogger(quietLogger()),
	)
	if err != nil {
		t.Fatalf("consumer.New: %v", err)
	}

	var handlerCalls atomic.Int32
	if err := c.Register("OrderPlaced", func(ctx context.Context, tx pgx.Tx, evt event.Envelope) error {
		handlerCalls.Add(1)
		_, err := tx.Exec(ctx, `
			INSERT INTO processed_orders (event_id, order_id, handler) VALUES ($1, $2, 'shipping')
		`, evt.ID, evt.AggregateID)
		return err
	}); err != nil {
		t.Fatalf("Register: %v", err)
	}

	stop := startConsumerAsync(t, c)
	defer stop()

	fixedID := uuid.MustParse("e9b46237-7cf4-44b4-a28a-773a4b9c5123")
	dup := event.New("Order", "ord-dup-1", "OrderPlaced", []byte(`{"order_id":"ord-dup-1"}`))
	dup.ID = fixedID

	// Produce exact same event ID twice.
	produceEnvelopes(t, brokers, topic, dup, dup)

	// Allow cold KRaft __consumer_offsets election on the first consumer group join.
	waitUntilCount(t, pool, "SELECT COUNT(*) FROM processed_orders WHERE event_id = '"+fixedID.String()+"'", 1, 30*time.Second)
	// Allow time for the second duplicate delivery to pass through the consumer loop.
	time.Sleep(1 * time.Second)

	if got := handlerCalls.Load(); got != 1 {
		t.Fatalf("expected handler called once, got %d", got)
	}

	var processedCnt, keyCnt int
	if err := pool.QueryRow(context.Background(), "SELECT COUNT(*) FROM processed_orders WHERE event_id = $1", fixedID).Scan(&processedCnt); err != nil {
		t.Fatalf("query processed_orders: %v", err)
	}
	if err := pool.QueryRow(context.Background(), "SELECT COUNT(*) FROM idempotency_keys WHERE key = $1", fixedID.String()).Scan(&keyCnt); err != nil {
		t.Fatalf("query idempotency_keys: %v", err)
	}
	if processedCnt != 1 || keyCnt != 1 {
		t.Fatalf("expected processed=1 and idempotency_keys=1, got processed=%d keys=%d", processedCnt, keyCnt)
	}
}

func TestConsumer_EndToEndOutboxToIdempotentConsumer(t *testing.T) {
	pool, brokers := requireInfra(t)
	topic := "e2e-outbox-consumer"
	createTopic(t, brokers[0], topic, 3)

	ctx := context.Background()
	writer, err := outbox.NewWriter(pool)
	if err != nil {
		t.Fatalf("outbox.NewWriter: %v", err)
	}

	const total = 25
	for i := 0; i < total; i++ {
		ordID := fmt.Sprintf("ord-e2e-%02d", i)
		env := event.New("Order", ordID, "OrderPlaced", []byte(fmt.Sprintf(`{"order_id":"%s"}`, ordID)))
		if err := writer.WithTransaction(ctx, func(tx pgx.Tx) error {
			return writer.Enqueue(ctx, tx, env)
		}); err != nil {
			t.Fatalf("enqueue %d: %v", i, err)
		}
	}

	r, err := relay.New(pool, brokers,
		relay.WithDefaultTopic(topic),
		relay.WithWorkerCount(2),
		relay.WithPollInterval(25*time.Millisecond),
		relay.WithPublishTimeout(30*time.Second),
		relay.WithLogger(quietLogger()),
	)
	if err != nil {
		t.Fatalf("relay.New: %v", err)
	}
	relayCtx, cancelRelay := context.WithCancel(ctx)
	relayDone := make(chan error, 1)
	go func() { relayDone <- r.Start(relayCtx) }()
	defer func() {
		cancelRelay()
		if err := <-relayDone; err != nil {
			t.Fatalf("relay shutdown: %v", err)
		}
	}()

	c, err := consumer.New(pool, brokers, "shipping-e2e-grp", topic,
		consumer.WithLogger(quietLogger()),
	)
	if err != nil {
		t.Fatalf("consumer.New: %v", err)
	}
	if err := c.Register("OrderPlaced", func(ctx context.Context, tx pgx.Tx, evt event.Envelope) error {
		_, err := tx.Exec(ctx, `
			INSERT INTO processed_orders (event_id, order_id, handler) VALUES ($1, $2, 'shipping-e2e')
		`, evt.ID, evt.AggregateID)
		return err
	}); err != nil {
		t.Fatalf("Register: %v", err)
	}
	stopConsumer := startConsumerAsync(t, c)
	defer stopConsumer()

	waitUntilCount(t, pool, "SELECT COUNT(*) FROM outbox_events WHERE status = 'PUBLISHED'", total, 15*time.Second)
	waitUntilCount(t, pool, "SELECT COUNT(*) FROM processed_orders WHERE handler = 'shipping-e2e'", total, 20*time.Second)
	waitUntilCount(t, pool, "SELECT COUNT(*) FROM idempotency_keys", total, 15*time.Second)
}

func TestConsumer_RollbackOnHandlerFailureThenRecover(t *testing.T) {
	pool, brokers := requireInfra(t)
	topic := "consumer-rollback-recover"
	createTopic(t, brokers[0], topic, 1)

	c, err := consumer.New(pool, brokers, "shipping-retry-grp", topic,
		consumer.WithRetry(3, 50*time.Millisecond),
		consumer.WithLogger(quietLogger()),
	)
	if err != nil {
		t.Fatalf("consumer.New: %v", err)
	}

	var attempt atomic.Int32
	if err := c.Register("OrderPlaced", func(ctx context.Context, tx pgx.Tx, evt event.Envelope) error {
		if _, err := tx.Exec(ctx, `
			INSERT INTO processed_orders (event_id, order_id, handler) VALUES ($1, $2, 'retry-handler')
		`, evt.ID, evt.AggregateID); err != nil {
			return err
		}
		if attempt.Add(1) == 1 {
			return errors.New("simulated downstream failure after insert")
		}
		return nil
	}); err != nil {
		t.Fatalf("Register: %v", err)
	}

	stop := startConsumerAsync(t, c)
	defer stop()

	env := event.New("Order", "ord-retry-1", "OrderPlaced", []byte(`{"id":"ord-retry-1"}`))
	produceEnvelopes(t, brokers, topic, env)

	waitUntilCount(t, pool, "SELECT COUNT(*) FROM processed_orders WHERE order_id = 'ord-retry-1'", 1, 15*time.Second)

	if got := attempt.Load(); got != 2 {
		t.Fatalf("expected 2 handler attempts (1 failed + 1 recovered), got %d", got)
	}
	var idempCount int
	if err := pool.QueryRow(context.Background(), "SELECT COUNT(*) FROM idempotency_keys WHERE key = $1", env.ID.String()).Scan(&idempCount); err != nil {
		t.Fatalf("query idempotency_keys: %v", err)
	}
	if idempCount != 1 {
		t.Fatalf("expected 1 idempotency key after rollback+retry, got %d", idempCount)
	}
}

func TestConsumer_MultipleHandlersSameEventID(t *testing.T) {
	pool, brokers := requireInfra(t)
	topic := "consumer-multi-handler"
	createTopic(t, brokers[0], topic, 1)

	newHandler := func(group string) *consumer.Consumer {
		c, err := consumer.New(pool, brokers, group, topic, consumer.WithLogger(quietLogger()))
		if err != nil {
			t.Fatalf("consumer.New(%s): %v", group, err)
		}
		if err := c.Register("OrderPlaced", func(ctx context.Context, tx pgx.Tx, evt event.Envelope) error {
			_, err := tx.Exec(ctx, `
				INSERT INTO processed_orders (event_id, order_id, handler) VALUES ($1, $2, $3)
			`, evt.ID, evt.AggregateID, group)
			return err
		}); err != nil {
			t.Fatalf("Register(%s): %v", group, err)
		}
		return c
	}

	c1 := newHandler("shipping-service")
	c2 := newHandler("analytics-service")
	stop1 := startConsumerAsync(t, c1)
	defer stop1()
	stop2 := startConsumerAsync(t, c2)
	defer stop2()

	env := event.New("Order", "ord-shared-1", "OrderPlaced", []byte(`{"id":"ord-shared-1"}`))
	produceEnvelopes(t, brokers, topic, env, env)

	waitUntilCount(t, pool, "SELECT COUNT(*) FROM processed_orders WHERE event_id = '"+env.ID.String()+"'", 2, 20*time.Second)
	waitUntilCount(t, pool, "SELECT COUNT(*) FROM idempotency_keys WHERE key = '"+env.ID.String()+"'", 2, 15*time.Second)
}

func TestConsumer_ConcurrentDuplicateRace(t *testing.T) {
	pool, _ := requireInfra(t)
	ctx := context.Background()

	store, err := consumer.NewDedupStore(pool)
	if err != nil {
		t.Fatalf("NewDedupStore: %v", err)
	}

	const workers = 10
	key := uuid.NewString()
	expires := time.Now().UTC().Add(time.Hour)

	var (
		wg      sync.WaitGroup
		winners atomic.Int32
		startCh = make(chan struct{})
	)

	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-startCh

			tx, err := pool.Begin(ctx)
			if err != nil {
				t.Errorf("Begin: %v", err)
				return
			}
			defer func() { _ = tx.Rollback(ctx) }()

			claimed, err := store.Claim(ctx, tx, key, "race-grp:OrderPlaced", expires)
			if err != nil {
				t.Errorf("Claim: %v", err)
				return
			}
			if claimed {
				if err := tx.Commit(ctx); err != nil {
					t.Errorf("Commit: %v", err)
					return
				}
				winners.Add(1)
			}
		}()
	}

	close(startCh)
	wg.Wait()

	if got := winners.Load(); got != 1 {
		t.Fatalf("expected exactly 1 winner under concurrent race, got %d", got)
	}
}

func TestDedupStore_PruneExpired(t *testing.T) {
	pool, _ := requireInfra(t)
	ctx := context.Background()

	for i := 0; i < 4; i++ {
		if _, err := pool.Exec(ctx, `
			INSERT INTO idempotency_keys (key, handler_name, expires_at)
			VALUES ($1, 'prune-grp:OrderPlaced', NOW() - INTERVAL '1 hour')
		`, fmt.Sprintf("expired-%d", i)); err != nil {
			t.Fatalf("insert expired key: %v", err)
		}
	}
	for i := 0; i < 2; i++ {
		if _, err := pool.Exec(ctx, `
			INSERT INTO idempotency_keys (key, handler_name, expires_at)
			VALUES ($1, 'prune-grp:OrderPlaced', NOW() + INTERVAL '24 hours')
		`, fmt.Sprintf("active-%d", i)); err != nil {
			t.Fatalf("insert active key: %v", err)
		}
	}

	store, err := consumer.NewDedupStore(pool)
	if err != nil {
		t.Fatalf("NewDedupStore: %v", err)
	}

	deleted, err := store.PruneExpired(ctx, 100)
	if err != nil {
		t.Fatalf("PruneExpired: %v", err)
	}
	if deleted != 4 {
		t.Fatalf("expected 4 expired keys deleted, got %d", deleted)
	}

	var remaining int
	if err := pool.QueryRow(ctx, "SELECT COUNT(*) FROM idempotency_keys").Scan(&remaining); err != nil {
		t.Fatalf("count remaining keys: %v", err)
	}
	if remaining != 2 {
		t.Fatalf("expected 2 active keys remaining, got %d", remaining)
	}
}

func TestConsumer_EnsureSchema(t *testing.T) {
	pool, _ := requireInfra(t)
	ctx := context.Background()

	// Default table idempotent bootstrap + repeat call.
	if _, err := pool.Exec(ctx, "DROP TABLE IF EXISTS idempotency_keys"); err != nil {
		t.Fatalf("drop idempotency_keys: %v", err)
	}
	if err := consumer.EnsureSchema(ctx, pool); err != nil {
		t.Fatalf("EnsureSchema fresh: %v", err)
	}
	if err := consumer.EnsureSchema(ctx, pool); err != nil {
		t.Fatalf("EnsureSchema repeat: %v", err)
	}

	// Custom schema-qualified table + DedupStore claim check.
	if _, err := pool.Exec(ctx, "DROP TABLE IF EXISTS public.custom_idempotency_keys"); err != nil {
		t.Fatalf("drop custom_idempotency_keys: %v", err)
	}
	if err := consumer.EnsureSchema(ctx, pool, consumer.WithTableName("public.custom_idempotency_keys")); err != nil {
		t.Fatalf("EnsureSchema custom table: %v", err)
	}

	store, err := consumer.NewDedupStore(pool, consumer.WithTableName("public.custom_idempotency_keys"))
	if err != nil {
		t.Fatalf("NewDedupStore custom: %v", err)
	}
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatalf("Begin: %v", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	claimed, err := store.Claim(ctx, tx, "evt-custom-1", "custom:OrderPlaced", time.Now().UTC().Add(time.Hour))
	if err != nil || !claimed {
		t.Fatalf("Claim on custom table failed: claimed=%v err=%v", claimed, err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("Commit: %v", err)
	}
}
