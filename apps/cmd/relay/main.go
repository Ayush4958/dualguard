package main

import (
	"context"
	"crypto/tls"
	"errors"
	"flag"
	"fmt"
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
	"github.com/segmentio/kafka-go"
	"github.com/segmentio/kafka-go/sasl"
	"github.com/segmentio/kafka-go/sasl/plain"
	"github.com/segmentio/kafka-go/sasl/scram"

	"github.com/Ayush4958/dualguard/apps/internal/telemetry"
	"github.com/Ayush4958/dualguard/pkg/outbox"
	"github.com/Ayush4958/dualguard/pkg/relay"
)

var version = "dev"

func main() {
	var (
		dbURL           = flag.String("db", envOr("DATABASE_URL", "postgres://postgres:postgres@localhost:5432/dualguard?sslmode=disable"), "PostgreSQL connection URL")
		brokersFlag     = flag.String("brokers", envOr("KAFKA_BROKERS", "localhost:9092"), "Comma-separated Kafka bootstrap servers")
		topic           = flag.String("topic", envOr("KAFKA_TOPIC", relay.DefaultTopic), "Default Kafka destination topic")
		tableName       = flag.String("table", envOr("OUTBOX_TABLE", relay.DefaultTableName), "PostgreSQL outbox table name (optionally schema-qualified)")
		workers         = flag.Int("workers", envIntOr("WORKER_COUNT", relay.DefaultWorkerCount), "Number of concurrent polling workers")
		batchSize       = flag.Int("batch-size", envIntOr("BATCH_SIZE", relay.DefaultBatchSize), "Max events claimed per poll batch")
		pollInterval    = flag.Duration("poll-interval", envDurationOr("POLL_INTERVAL", relay.DefaultPollInterval), "Idle sleep interval between empty polls")
		claimTimeout    = flag.Duration("claim-timeout", envDurationOr("CLAIM_TIMEOUT", relay.DefaultClaimTimeout), "Lease duration after which IN_FLIGHT rows are reclaimed")
		publishTimeout  = flag.Duration("publish-timeout", envDurationOr("RELAY_PUBLISH_TIMEOUT", relay.DefaultPublishTimeout), "Kafka batch write timeout")
		maxRetries      = flag.Int("max-retries", envIntOr("RELAY_MAX_RETRIES", relay.DefaultMaxRetries), "Max publish attempts before marking FAILED")
		baseBackoff     = flag.Duration("base-backoff", envDurationOr("RELAY_BASE_BACKOFF", relay.DefaultBaseBackoff), "Exponential retry base backoff")
		maxBackoff      = flag.Duration("max-backoff", envDurationOr("RELAY_MAX_BACKOFF", relay.DefaultMaxBackoff), "Exponential retry max backoff cap")
		retentionTime   = flag.Duration("retention", envDurationOr("RETENTION_TIME", relay.DefaultRetentionTime), "Retention duration for PUBLISHED rows before compaction")
		strictOrdering  = flag.Bool("strict-ordering", envBoolOr("STRICT_ORDERING", false), "Enforce strict per-aggregate ordering across workers and retries")
		ensureSchema    = flag.Bool("ensure-schema", envBoolOr("ENSURE_SCHEMA", false), "Idempotently create/upgrade the outbox table and indexes on startup")
		autoCreateTopic = flag.Bool("auto-create-topic", envBoolOr("KAFKA_AUTO_CREATE_TOPIC", false), "Allow Kafka writer to auto-create missing topics")
		kafkaTLS        = flag.Bool("kafka-tls", envBoolOr("KAFKA_TLS", false), "Enable TLS (minimum TLS 1.2) for Kafka connections")
		kafkaSASLMech   = flag.String("kafka-sasl-mechanism", envOr("KAFKA_SASL_MECHANISM", ""), "Kafka SASL mechanism (PLAIN, SCRAM-SHA-256, SCRAM-SHA-512)")
		kafkaSASLUser   = flag.String("kafka-sasl-user", envOr("KAFKA_SASL_USER", ""), "Kafka SASL username")
		kafkaSASLPass   = flag.String("kafka-sasl-pass", envOr("KAFKA_SASL_PASS", ""), "Kafka SASL password")
		metricsAddr     = flag.String("metrics-addr", envOr("METRICS_ADDR", ":9091"), "HTTP address exposing /metrics and /healthz (empty disables)")
		showVersion     = flag.Bool("version", false, "Print relay binary version and exit")
	)
	flag.Parse()

	if *showVersion {
		fmt.Println(version)
		return
	}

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

	if *ensureSchema {
		if err := outbox.EnsureSchema(ctx, pool, outbox.WithTableName(*tableName)); err != nil {
			logger.Error("failed to ensure outbox schema", "table", *tableName, "error", err)
			os.Exit(1)
		}
		logger.Info("ensured outbox database schema", "table", *tableName)
	}

	transport, err := buildKafkaTransport(*kafkaTLS, *kafkaSASLMech, *kafkaSASLUser, *kafkaSASLPass)
	if err != nil {
		logger.Error("invalid Kafka transport configuration", "error", err)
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
	relayOpts := []relay.Option{
		relay.WithTableName(*tableName),
		relay.WithDefaultTopic(*topic),
		relay.WithWorkerCount(*workers),
		relay.WithBatchSize(*batchSize),
		relay.WithPollInterval(*pollInterval),
		relay.WithClaimTimeout(*claimTimeout),
		relay.WithPublishTimeout(*publishTimeout),
		relay.WithMaxRetries(*maxRetries),
		relay.WithBackoff(*baseBackoff, *maxBackoff),
		relay.WithRetention(*retentionTime, relay.DefaultCleanInterval, relay.DefaultCleanBatchSize),
		relay.WithStrictAggregateOrdering(*strictOrdering),
		relay.WithAllowAutoTopicCreation(*autoCreateTopic),
		relay.WithLogger(logger),
		relay.WithObserver(telemetry.NewRelayObserver(metrics)),
	}
	if transport != nil {
		relayOpts = append(relayOpts, relay.WithKafkaTransport(transport))
	}

	r, err := relay.New(pool, brokers, relayOpts...)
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
		telemetry.StartOutboxLagCollector(ctx, pool, metrics, *tableName, 2*time.Second, logger)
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
		"version", version,
		"table", *tableName,
		"brokers", brokers,
		"topic", *topic,
		"workers", *workers,
		"batch_size", *batchSize,
		"poll_interval", *pollInterval,
		"strict_ordering", *strictOrdering,
		"auto_create_topic", *autoCreateTopic,
		"kafka_tls", *kafkaTLS,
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

func buildKafkaTransport(tlsEnabled bool, saslMech, saslUser, saslPass string) (*kafka.Transport, error) {
	mechName := strings.ToUpper(strings.TrimSpace(saslMech))
	if mechName == "" && (saslUser != "" || saslPass != "") {
		return nil, fmt.Errorf("kafka SASL credentials supplied without --kafka-sasl-mechanism")
	}
	if !tlsEnabled && mechName == "" {
		return nil, nil
	}

	tr := &kafka.Transport{}
	if tlsEnabled {
		tr.TLS = &tls.Config{MinVersion: tls.VersionTLS12}
	}

	if mechName != "" {
		if strings.TrimSpace(saslUser) == "" || saslPass == "" {
			return nil, fmt.Errorf("kafka SASL mechanism %q requires non-empty username and password", mechName)
		}
		var (
			mech sasl.Mechanism
			err  error
		)
		switch mechName {
		case "PLAIN":
			mech = plain.Mechanism{Username: saslUser, Password: saslPass}
		case "SCRAM-SHA-256":
			mech, err = scram.Mechanism(scram.SHA256, saslUser, saslPass)
		case "SCRAM-SHA-512":
			mech, err = scram.Mechanism(scram.SHA512, saslUser, saslPass)
		default:
			return nil, fmt.Errorf("unsupported kafka SASL mechanism %q (supported: PLAIN, SCRAM-SHA-256, SCRAM-SHA-512)", mechName)
		}
		if err != nil {
			return nil, fmt.Errorf("init kafka SASL mechanism %s: %w", mechName, err)
		}
		tr.SASL = mech
	}

	return tr, nil
}

func envDurationOr(key string, fallback time.Duration) time.Duration {
	if v := os.Getenv(key); v != "" {
		if d, err := time.ParseDuration(v); err == nil {
			return d
		}
	}
	return fallback
}

func envBoolOr(key string, fallback bool) bool {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		if b, err := strconv.ParseBool(v); err == nil {
			return b
		}
	}
	return fallback
}
