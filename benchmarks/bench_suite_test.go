//go:build integration

package benchmarks_test

import (
	"context"
	"flag"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/segmentio/kafka-go"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/postgres"
	"github.com/testcontainers/testcontainers-go/wait"

	"github.com/Ayush4958/dualguard/internal/testinfra"
)

var (
	benchPool    *pgxpool.Pool
	benchBrokers []string
)

func TestMain(m *testing.M) {
	flag.Parse()
	if testing.Short() {
		os.Exit(m.Run())
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()

	var cleanupFns []func()
	cleanup := func() {
		for i := len(cleanupFns) - 1; i >= 0; i-- {
			cleanupFns[i]()
		}
	}

	extDB := strings.TrimSpace(os.Getenv("BENCH_DATABASE_URL"))
	extBrokers := strings.TrimSpace(os.Getenv("BENCH_KAFKA_BROKERS"))

	if extDB != "" && extBrokers != "" {
		pool, err := pgxpool.New(ctx, extDB)
		if err != nil {
			fmt.Fprintf(os.Stderr, "bench: connect BENCH_DATABASE_URL: %v\n", err)
			os.Exit(1)
		}
		cleanupFns = append(cleanupFns, pool.Close)
		benchPool = pool
		for _, b := range strings.Split(extBrokers, ",") {
			if s := strings.TrimSpace(b); s != "" {
				benchBrokers = append(benchBrokers, s)
			}
		}
	} else {
		pgContainer, err := postgres.Run(ctx,
			"postgres:16-alpine",
			postgres.WithDatabase("dualguard_bench"),
			postgres.WithUsername("postgres"),
			postgres.WithPassword("postgres"),
			testcontainers.WithWaitStrategyAndDeadline(
				180*time.Second,
				wait.ForLog("database system is ready to accept connections").
					WithOccurrence(2).
					WithStartupTimeout(180*time.Second),
			),
		)
		if err != nil {
			fmt.Fprintf(os.Stderr, "bench: start postgres container: %v\n", err)
			os.Exit(1)
		}
		cleanupFns = append(cleanupFns, func() {
			tCtx, tCancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer tCancel()
			_ = pgContainer.Terminate(tCtx)
		})

		connStr, err := pgContainer.ConnectionString(ctx, "sslmode=disable")
		if err != nil {
			cleanup()
			fmt.Fprintf(os.Stderr, "bench: postgres connection string: %v\n", err)
			os.Exit(1)
		}

		pool, err := pgxpool.New(ctx, connStr)
		if err != nil {
			cleanup()
			fmt.Fprintf(os.Stderr, "bench: pgxpool.New: %v\n", err)
			os.Exit(1)
		}
		cleanupFns = append(cleanupFns, pool.Close)
		benchPool = pool

		kafkaContainer, brokers, err := testinfra.StartApacheKafka(ctx)
		if err != nil {
			cleanup()
			fmt.Fprintf(os.Stderr, "bench: start apache kafka container: %v\n", err)
			os.Exit(1)
		}
		cleanupFns = append(cleanupFns, func() {
			tCtx, tCancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer tCancel()
			_ = kafkaContainer.Terminate(tCtx)
		})
		benchBrokers = brokers
	}

	if err := applyBenchMigrations(ctx, benchPool); err != nil {
		cleanup()
		fmt.Fprintf(os.Stderr, "bench: apply migrations: %v\n", err)
		os.Exit(1)
	}

	code := m.Run()
	cleanup()
	os.Exit(code)
}

func applyBenchMigrations(ctx context.Context, pool *pgxpool.Pool) error {
	dirs := []string{
		filepath.Join("..", "pkg", "outbox", "migrations"),
		filepath.Join("..", "pkg", "consumer", "migrations"),
	}
	for _, dir := range dirs {
		entries, err := os.ReadDir(dir)
		if err != nil {
			return fmt.Errorf("read migrations %s: %w", dir, err)
		}
		var upFiles []string
		for _, e := range entries {
			if !e.IsDir() && strings.HasSuffix(e.Name(), ".up.sql") {
				upFiles = append(upFiles, e.Name())
			}
		}
		sort.Strings(upFiles)
		for _, name := range upFiles {
			sqlBytes, err := os.ReadFile(filepath.Join(dir, name))
			if err != nil {
				return fmt.Errorf("read %s: %w", name, err)
			}
			if _, err := pool.Exec(ctx, string(sqlBytes)); err != nil {
				return fmt.Errorf("exec %s: %w", name, err)
			}
		}
	}
	return nil
}

func resetOutboxAndConsumerTables(b *testing.B, ctx context.Context) {
	b.Helper()
	if _, err := benchPool.Exec(ctx, "TRUNCATE TABLE outbox_events, idempotency_keys"); err != nil {
		b.Fatalf("truncate benchmark tables: %v", err)
	}
}

func ensureBenchTopic(b *testing.B, ctx context.Context, topic string, partitions int) {
	b.Helper()
	if len(benchBrokers) == 0 {
		b.Fatal("no benchmark Kafka brokers configured")
	}
	conn, err := kafka.DialContext(ctx, "tcp", benchBrokers[0])
	if err != nil {
		b.Fatalf("dial kafka %s: %v", benchBrokers[0], err)
	}
	defer conn.Close()

	ctrl, err := conn.Controller()
	if err != nil {
		b.Fatalf("query kafka controller: %v", err)
	}
	ctrlConn, err := kafka.DialContext(ctx, "tcp", net.JoinHostPort(ctrl.Host, fmt.Sprintf("%d", ctrl.Port)))
	if err != nil {
		b.Fatalf("dial kafka controller: %v", err)
	}
	defer ctrlConn.Close()

	_ = ctrlConn.CreateTopics(kafka.TopicConfig{
		Topic:             topic,
		NumPartitions:     partitions,
		ReplicationFactor: 1,
	})

	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		parts, err := conn.ReadPartitions(topic)
		if err == nil && len(parts) > 0 {
			ready := true
			for _, p := range parts {
				if p.Leader.ID < 0 {
					ready = false
					break
				}
			}
			if ready {
				return
			}
		}
		time.Sleep(150 * time.Millisecond)
	}
	b.Fatalf("kafka topic %q partitions did not become ready in time", topic)
}
