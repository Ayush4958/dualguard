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
	"github.com/Ayush4958/dualguard/apps/internal/telemetry"
	"github.com/Ayush4958/dualguard/pkg/consumer"
)

func main() {
	var (
		httpAddr    = flag.String("http", demokit.EnvOr("HTTP_ADDR", ":8083"), "HTTP listen address for health and inspection")
		dbURL       = flag.String("db", demokit.EnvOr("DATABASE_URL", "postgres://postgres:postgres@localhost:5432/dualguard?sslmode=disable"), "PostgreSQL connection URL")
		brokersFlag = flag.String("brokers", demokit.EnvOr("KAFKA_BROKERS", "localhost:9092"), "Comma-separated Kafka bootstrap servers")
		topic       = flag.String("topic", demokit.EnvOr("KAFKA_TOPIC", "orders.placed"), "Kafka topic to consume")
		groupID     = flag.String("group", demokit.EnvOr("KAFKA_GROUP", "shipping-service"), "Kafka consumer group ID")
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
	shutdownTracing, err := telemetry.InitTracing(ctx, "shipping-service")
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

	if err := demokit.EnsureShipmentsTable(ctx, pool); err != nil {
		logger.Error("failed to ensure shipments table", "error", err)
		os.Exit(1)
	}
	if err := demokit.EnsureIdempotencySchema(ctx, pool); err != nil {
		logger.Error("failed to ensure idempotency schema", "error", err)
		os.Exit(1)
	}

	handler := NewShipmentHandler(pool, logger)
	handler.SetMetrics(metrics)
	brokers := demokit.SplitCSV(*brokersFlag)

	c, err := consumer.New(pool, brokers, *groupID, *topic,
		consumer.WithLogger(logger),
		consumer.WithIgnoreUnknownEvents(true),
		consumer.WithObserver(telemetry.NewConsumerObserver(metrics)),
	)
	if err != nil {
		logger.Error("failed to initialize idempotent consumer", "error", err)
		os.Exit(1)
	}
	if err := c.Register("OrderPlaced", handler.HandleOrderPlaced); err != nil {
		logger.Error("failed to register event handler", "error", err)
		os.Exit(1)
	}

	srv := &http.Server{
		Addr:              *httpAddr,
		Handler:           handler.Routes(),
		ReadHeaderTimeout: 5 * time.Second,
	}

	var wg sync.WaitGroup
	errCh := make(chan error, 2)

	wg.Add(1)
	go func() {
		defer wg.Done()
		logger.Info("shipping-service consumer starting",
			"topic", *topic,
			"group", *groupID,
		)
		if err := c.Start(ctx); err != nil {
			errCh <- err
		}
	}()

	wg.Add(1)
	go func() {
		defer wg.Done()
		logger.Info("shipping-service HTTP listening", "http_addr", *httpAddr)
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
	logger.Info("shipping-service stopped cleanly")
}
