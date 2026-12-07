package main

import (
	"context"
	"flag"
	"log/slog"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"dualguard/internal/relay"
)

func main() {
	var (
		dbURL          = flag.String("db", envOr("DATABASE_URL", "postgres://postgres:postgres@localhost:5432/dualguard?sslmode=disable"), "PostgreSQL connection URL")
		brokersFlag    = flag.String("brokers", envOr("KAFKA_BROKERS", "localhost:9092"), "Comma-separated Kafka bootstrap servers")
		topic          = flag.String("topic", envOr("KAFKA_TOPIC", relay.DefaultTopic), "Default Kafka destination topic")
		workers        = flag.Int("workers", envIntOr("WORKER_COUNT", relay.DefaultWorkerCount), "Number of concurrent polling workers")
		batchSize      = flag.Int("batch-size", envIntOr("BATCH_SIZE", relay.DefaultBatchSize), "Max events claimed per poll batch")
		pollInterval   = flag.Duration("poll-interval", envDurationOr("POLL_INTERVAL", relay.DefaultPollInterval), "Idle sleep interval between empty polls")
		claimTimeout   = flag.Duration("claim-timeout", envDurationOr("CLAIM_TIMEOUT", relay.DefaultClaimTimeout), "Lease duration after which PROCESSING rows are reclaimed")
		publishTimeout = flag.Duration("publish-timeout", envDurationOr("RELAY_PUBLISH_TIMEOUT", relay.DefaultPublishTimeout), "Kafka batch write timeout")
		maxRetries     = flag.Int("max-retries", envIntOr("RELAY_MAX_RETRIES", relay.DefaultMaxRetries), "Max publish attempts before marking FAILED")
		baseBackoff    = flag.Duration("base-backoff", envDurationOr("RELAY_BASE_BACKOFF", relay.DefaultBaseBackoff), "Exponential retry base backoff")
		maxBackoff     = flag.Duration("max-backoff", envDurationOr("RELAY_MAX_BACKOFF", relay.DefaultMaxBackoff), "Exponential retry max backoff cap")
		retentionTime  = flag.Duration("retention", envDurationOr("RETENTION_TIME", relay.DefaultRetentionTime), "Retention duration for PUBLISHED rows before compaction")
	)
	flag.Parse()

	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	pool, err := pgxpool.New(ctx, *dbURL)
	if err != nil {
		logger.Error("failed to connect to PostgreSQL", "error", err)
		os.Exit(1)
	}
	defer pool.Close()

	if err := pool.Ping(ctx); err != nil {
		logger.Error("PostgreSQL ping failed", "error", err)
		os.Exit(1)
	}

	brokers := splitCSV(*brokersFlag)
	r, err := relay.New(
		pool,
		brokers,
		relay.WithDefaultTopic(*topic),
		relay.WithWorkerCount(*workers),
		relay.WithBatchSize(*batchSize),
		relay.WithPollInterval(*pollInterval),
		relay.WithClaimTimeout(*claimTimeout),
		relay.WithPublishTimeout(*publishTimeout),
		relay.WithMaxRetries(*maxRetries),
		relay.WithBackoff(*baseBackoff, *maxBackoff),
		relay.WithRetention(*retentionTime, relay.DefaultCleanInterval, relay.DefaultCleanBatchSize),
		relay.WithLogger(logger),
	)
	if err != nil {
		logger.Error("failed to initialize relay", "error", err)
		os.Exit(1)
	}

	logger.Info("starting DualGuard outbox relay",
		"brokers", brokers,
		"topic", *topic,
		"workers", *workers,
		"batch_size", *batchSize,
		"poll_interval", *pollInterval,
	)

	if err := r.Start(ctx); err != nil {
		logger.Error("relay exited with error", "error", err)
		os.Exit(1)
	}

	logger.Info("DualGuard outbox relay stopped cleanly")
}

func splitCSV(s string) []string {
	parts := strings.Split(s, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		if trimmed := strings.TrimSpace(p); trimmed != "" {
			out = append(out, trimmed)
		}
	}
	return out
}

func envOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func envIntOr(key string, fallback int) int {
	if v := os.Getenv(key); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			return n
		}
	}
	return fallback
}

func envDurationOr(key string, fallback time.Duration) time.Duration {
	if v := os.Getenv(key); v != "" {
		if d, err := time.ParseDuration(v); err == nil {
			return d
		}
	}
	return fallback
}
