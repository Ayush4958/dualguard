package main

import (
	"context"
	"errors"
	"flag"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Ayush4958/dualguard/pkg/relay"
	"github.com/Ayush4958/dualguard/internal/telemetry"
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
		retentionTime   = flag.Duration("retention", envDurationOr("RETENTION_TIME", relay.DefaultRetentionTime), "Retention duration for PUBLISHED rows before compaction")
		autoCreateTopic = flag.Bool("auto-create-topic", envOr("KAFKA_AUTO_CREATE_TOPIC", "false") == "true", "Allow Kafka writer to auto-create missing topics")
		metricsAddr     = flag.String("metrics-addr", envOr("METRICS_ADDR", ":9091"), "HTTP address exposing /metrics and /healthz (empty disables)")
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

	metrics := telemetry.MustNewMetrics()
	shutdownTracing, err := telemetry.InitTracing(ctx, "outbox-relay")
	if err != nil {
		logger.Error("failed to initialize OpenTelemetry tracing", "error", err)
		os.Exit(1)
	}
	defer func() {
		flushCtx, flushCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer flushCancel()
		if err := shutdownTracing(flushCtx); err != nil {
			logger.Warn("tracing shutdown warning", "error", err)
		}
	}()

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
		relay.WithAllowAutoTopicCreation(*autoCreateTopic),
		relay.WithLogger(logger),
		relay.WithObserver(telemetry.NewRelayObserver(metrics)),
	)
	if err != nil {
		logger.Error("failed to initialize relay", "error", err)
		os.Exit(1)
	}

	var (
		wg  sync.WaitGroup
		srv *http.Server
	)

	wg.Add(1)
	go func() {
		defer wg.Done()
		telemetry.StartOutboxLagCollector(ctx, pool, metrics, relay.DefaultTableName, 2*time.Second, logger)
	}()

	if strings.TrimSpace(*metricsAddr) != "" {
		srv = &http.Server{
			Addr:              *metricsAddr,
			Handler:           newMetricsHandler(metrics, pool.Ping),
			ReadHeaderTimeout: 5 * time.Second,
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			logger.Info("relay metrics HTTP listening", "metrics_addr", *metricsAddr)
			if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
				logger.Warn("relay metrics server stopped with error", "error", err)
			}
		}()
	}

	logger.Info("starting DualGuard outbox relay",
		"brokers", brokers,
		"topic", *topic,
		"workers", *workers,
		"batch_size", *batchSize,
		"poll_interval", *pollInterval,
		"metrics_addr", *metricsAddr,
	)

	if err := r.Start(ctx); err != nil {
		logger.Error("relay exited with error", "error", err)
		stop()
	}

	if srv != nil {
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutdownCtx)
	}
	wg.Wait()

	logger.Info("DualGuard outbox relay stopped cleanly")
}

func newMetricsHandler(metrics *telemetry.Metrics, pingFn func(context.Context) error) http.Handler {
	mux := http.NewServeMux()
	if metrics != nil {
		mux.Handle("GET /metrics", metrics.Handler())
	}
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, req *http.Request) {
		if pingFn != nil {
			if err := pingFn(req.Context()); err != nil {
				http.Error(w, "postgres unavailable", http.StatusServiceUnavailable)
				return
			}
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	})
	return mux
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
