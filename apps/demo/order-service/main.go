package main

import (
	"context"
	"errors"
	"flag"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/Ayush4958/dualguard/apps/demo/internal/demokit"
	"github.com/Ayush4958/dualguard/pkg/relay"
	"github.com/Ayush4958/dualguard/apps/internal/telemetry"
	"github.com/Ayush4958/dualguard/pkg/outbox"
)

func main() {
	var (
		httpAddr     = flag.String("http", demokit.EnvOr("HTTP_ADDR", ":8081"), "HTTP listen address")
		dbURL        = flag.String("db", demokit.EnvOr("DATABASE_URL", "postgres://postgres:postgres@localhost:5432/dualguard?sslmode=disable"), "PostgreSQL connection URL")
		brokersFlag  = flag.String("brokers", demokit.EnvOr("KAFKA_BROKERS", "localhost:9092"), "Comma-separated Kafka bootstrap servers")
		topic        = flag.String("topic", demokit.EnvOr("KAFKA_TOPIC", "orders.placed"), "Kafka destination topic")
		workers        = flag.Int("workers", demokit.EnvIntOr("RELAY_WORKERS", 2), "Embedded relay worker count")
		pollInterval   = flag.Duration("poll-interval", demokit.EnvDurationOr("POLL_INTERVAL", 50*time.Millisecond), "Relay idle poll interval")
		claimTimeout   = flag.Duration("claim-timeout", demokit.EnvDurationOr("CLAIM_TIMEOUT", relay.DefaultClaimTimeout), "Relay lease reclaim timeout")
		publishTimeout = flag.Duration("publish-timeout", demokit.EnvDurationOr("RELAY_PUBLISH_TIMEOUT", relay.DefaultPublishTimeout), "Relay Kafka publish timeout")
		maxRetries     = flag.Int("max-retries", demokit.EnvIntOr("RELAY_MAX_RETRIES", relay.DefaultMaxRetries), "Relay max publish retries before FAILED")
		baseBackoff    = flag.Duration("base-backoff", demokit.EnvDurationOr("RELAY_BASE_BACKOFF", relay.DefaultBaseBackoff), "Relay retry base backoff")
		maxBackoff     = flag.Duration("max-backoff", demokit.EnvDurationOr("RELAY_MAX_BACKOFF", relay.DefaultMaxBackoff), "Relay retry max backoff cap")
		enableRelay    = flag.Bool("enable-relay", demokit.EnvBoolOr("ENABLE_RELAY", true), "Run embedded outbox relay alongside HTTP API")
	)
	flag.Parse()

	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	pool, err := demokit.ConnectPool(ctx, *dbURL)
	if err != nil {
		logger.Error("failed to connect PostgreSQL", "error", err)
		os.Exit(1)
	}
	defer pool.Close()

	metrics := telemetry.MustNewMetrics()
	shutdownTracing, err := telemetry.InitTracing(ctx, "order-service")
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

	if err := demokit.EnsureOrdersTable(ctx, pool); err != nil {
		logger.Error("failed to ensure orders table", "error", err)
		os.Exit(1)
	}
	if err := demokit.EnsureOutboxSchema(ctx, pool); err != nil {
		logger.Error("failed to ensure outbox schema", "error", err)
		os.Exit(1)
	}

	writer, err := outbox.NewWriter(pool)
	if err != nil {
		logger.Error("failed to initialize outbox writer", "error", err)
		os.Exit(1)
	}
	handler := NewOrderHandler(pool, writer, logger)
	handler.SetMetrics(metrics)

	srv := &http.Server{
		Addr:              *httpAddr,
		Handler:           handler.Routes(),
		ReadHeaderTimeout: 5 * time.Second,
	}

	var wg sync.WaitGroup
	errCh := make(chan error, 2)

	if *enableRelay {
		brokers := demokit.SplitCSV(*brokersFlag)
		wg.Add(1)
		go func() {
			defer wg.Done()
			_ = demokit.EnsureKafkaTopic(ctx, brokers, *topic, 3, logger)
		}()
		r, err := relay.New(
			pool,
			brokers,
			relay.WithDefaultTopic(*topic),
			relay.WithWorkerCount(*workers),
			relay.WithPollInterval(*pollInterval),
			relay.WithClaimTimeout(*claimTimeout),
			relay.WithPublishTimeout(*publishTimeout),
			relay.WithMaxRetries(*maxRetries),
			relay.WithBackoff(*baseBackoff, *maxBackoff),
			relay.WithLogger(logger),
			relay.WithObserver(telemetry.NewRelayObserver(metrics)),
		)
		if err != nil {
			logger.Error("failed to initialize embedded relay", "error", err)
			os.Exit(1)
		}

		wg.Add(1)
		go func() {
			defer wg.Done()
			telemetry.StartOutboxLagCollector(ctx, pool, metrics, relay.DefaultTableName, 2*time.Second, logger)
		}()

		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := r.Start(ctx); err != nil {
				errCh <- err
			}
		}()
	}

	wg.Add(1)
	go func() {
		defer wg.Done()
		logger.Info("order-service listening",
			"http_addr", *httpAddr,
			"topic", *topic,
			"embedded_relay", *enableRelay,
		)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
	}()

	select {
	case <-ctx.Done():
	case err := <-errCh:
		logger.Error("service component failed", "error", err)
		stop()
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := srv.Shutdown(shutdownCtx); err != nil {
		logger.Warn("http server shutdown warning", "error", err)
	}

	wg.Wait()
	logger.Info("order-service stopped cleanly")
}
