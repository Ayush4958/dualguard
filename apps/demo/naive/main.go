// Package main implements the intentionally broken Naive Dual-Write baseline
// service. It executes a PostgreSQL commit followed by an unguarded Kafka
// publish, exposing data loss and duplicate side-effects under chaos faults.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"io"
	"log/slog"
	"math"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/segmentio/kafka-go"

	"github.com/Ayush4958/dualguard/apps/demo/internal/demokit"
	"github.com/Ayush4958/dualguard/apps/internal/telemetry"
	"github.com/Ayush4958/dualguard/pkg/event"
)

// ChaosConfig controls deterministic fault injection between DB commit and Kafka publish.
type ChaosConfig struct {
	DelayMs     int
	CrashEveryN int
	DropRate    float64
}

type kafkaMessageWriter interface {
	WriteMessages(ctx context.Context, msgs ...kafka.Message) error
	Close() error
}

// NaiveHandler executes sequential DB-commit -> Kafka-publish without an outbox.
type NaiveHandler struct {
	pool    *pgxpool.Pool
	writer  kafkaMessageWriter
	topic   string
	chaos   ChaosConfig
	seq     atomic.Int64
	logger  *slog.Logger
	metrics *telemetry.Metrics
	exitFn  func(int)
	sleepFn func(time.Duration)
}

// NewNaiveHandler constructs a NaiveHandler with optional chaos hooks.
func NewNaiveHandler(pool *pgxpool.Pool, writer kafkaMessageWriter, topic string, chaos ChaosConfig, logger *slog.Logger) *NaiveHandler {
	if logger == nil {
		logger = slog.Default()
	}
	return &NaiveHandler{
		pool:    pool,
		writer:  writer,
		topic:   topic,
		chaos:   chaos,
		logger:  logger,
		exitFn:  os.Exit,
		sleepFn: time.Sleep,
	}
}

// SetMetrics attaches Prometheus collectors to the naive handler.
func (h *NaiveHandler) SetMetrics(m *telemetry.Metrics) {
	h.metrics = m
}

// Routes registers HTTP handlers.
func (h *NaiveHandler) Routes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /orders", h.CreateOrder)
	mux.HandleFunc("GET /orders/{id}", h.GetOrder)
	mux.HandleFunc("GET /shipments", h.ListShipments)
	mux.HandleFunc("GET /healthz", demokit.HealthHandler(h.pool))
	if h.metrics != nil {
		mux.Handle("GET /metrics", h.metrics.Handler())
	}
	return telemetry.HTTPMiddleware("naive-service", h.metrics, mux)
}

// CreateOrder intentionally commits to PostgreSQL FIRST and publishes to Kafka
// SECOND as a separate network operation.
func (h *NaiveHandler) CreateOrder(w http.ResponseWriter, r *http.Request) {
	order, err := demokit.ParseCreateOrderRequest(r)
	if err != nil {
		demokit.WriteError(w, http.StatusBadRequest, err.Error())
		return
	}

	itemsJSON, err := json.Marshal(order.Items)
	if err != nil {
		demokit.WriteError(w, http.StatusInternalServerError, "failed to encode items")
		return
	}

	// Step 1: Commit order locally in PostgreSQL.
	tx, err := h.pool.Begin(r.Context())
	if err != nil {
		demokit.WriteError(w, http.StatusInternalServerError, "failed to begin db tx")
		return
	}
	defer func() { _ = tx.Rollback(context.WithoutCancel(r.Context())) }()

	if _, err := tx.Exec(r.Context(), `
		INSERT INTO orders (id, customer_id, amount, items, status, created_at)
		VALUES ($1, $2, $3, $4, $5, $6)
	`, order.ID, order.CustomerID, order.Amount, itemsJSON, order.Status, order.CreatedAt); err != nil {
		h.metrics.IncNaiveOrder("db_error")
		demokit.WriteError(w, http.StatusInternalServerError, "failed to insert order")
		return
	}

	if err := tx.Commit(r.Context()); err != nil {
		h.metrics.IncNaiveOrder("db_error")
		demokit.WriteError(w, http.StatusInternalServerError, "failed to commit order")
		return
	}

	// --- DUAL-WRITE VULNERABILITY WINDOW ---
	// The order is permanently committed in PostgreSQL, but Kafka has not been notified yet.
	seq := h.seq.Add(1)

	if h.chaos.DelayMs > 0 {
		h.sleepFn(time.Duration(h.chaos.DelayMs) * time.Millisecond)
	}

	if h.chaos.CrashEveryN > 0 && seq%int64(h.chaos.CrashEveryN) == 0 {
		h.logger.Error("CHAOS CRASH: terminating process after DB commit and before Kafka publish",
			"order_id", order.ID,
			"seq", seq,
		)
		h.exitFn(1)
		return
	}

	if shouldDrop(seq, h.chaos.DropRate) {
		h.logger.Error("CHAOS DROP: skipping Kafka publish after DB commit (silent data drift)",
			"order_id", order.ID,
			"seq", seq,
			"drop_rate", h.chaos.DropRate,
		)
		h.metrics.IncNaiveOrder("dropped")
		demokit.WriteError(w, http.StatusInternalServerError, "order committed to DB, but event publish dropped")
		return
	}

	// Step 2: Unsafe direct Kafka publish.
	evtPayload, _ := json.Marshal(order.ToEvent())
	env := event.New("Order", order.ID, "OrderPlaced", evtPayload).
		WithHeader("source", "naive-service")
	rawEnv, _ := json.Marshal(env)

	pubCtx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()

	if err := h.writer.WriteMessages(pubCtx, kafka.Message{
		Topic: h.topic,
		Key:   []byte(order.ID),
		Value: rawEnv,
	}); err != nil {
		h.metrics.IncNaiveOrder("publish_failed")
		h.logger.Error("dual-write failure: order committed in DB but Kafka publish failed",
			"order_id", order.ID,
			"error", err,
		)
		demokit.WriteError(w, http.StatusInternalServerError, "order committed to DB, but Kafka publish failed")
		return
	}

	h.metrics.IncNaiveOrder("committed")
	h.logger.Info("naive order committed and published sequentially",
		"order_id", order.ID,
		"event_id", env.ID.String(),
	)
	demokit.WriteJSON(w, http.StatusCreated, order)
}

// GetOrder fetches an order by ID from PostgreSQL.
func (h *NaiveHandler) GetOrder(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if id == "" {
		demokit.WriteError(w, http.StatusBadRequest, "order id is required")
		return
	}

	var (
		order     demokit.Order
		itemsJSON []byte
	)
	err := h.pool.QueryRow(r.Context(), `
		SELECT id, customer_id, amount::float8, items, status, created_at
		FROM orders WHERE id = $1
	`, id).Scan(&order.ID, &order.CustomerID, &order.Amount, &itemsJSON, &order.Status, &order.CreatedAt)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			demokit.WriteError(w, http.StatusNotFound, "order not found")
			return
		}
		demokit.WriteError(w, http.StatusInternalServerError, "failed to fetch order")
		return
	}
	_ = json.Unmarshal(itemsJSON, &order.Items)
	demokit.WriteJSON(w, http.StatusOK, order)
}

// ListShipments returns naive shipments, optionally filtered by ?order_id=.
func (h *NaiveHandler) ListShipments(w http.ResponseWriter, r *http.Request) {
	orderID := r.URL.Query().Get("order_id")

	var (
		rows pgx.Rows
		err  error
	)
	if orderID != "" {
		rows, err = h.pool.Query(r.Context(), `
			SELECT id, order_id, customer_id, status, created_at
			FROM shipments WHERE order_id = $1 ORDER BY created_at DESC
		`, orderID)
	} else {
		rows, err = h.pool.Query(r.Context(), `
			SELECT id, order_id, customer_id, status, created_at
			FROM shipments ORDER BY created_at DESC LIMIT 100
		`)
	}
	if err != nil {
		demokit.WriteError(w, http.StatusInternalServerError, "failed to query shipments")
		return
	}
	defer rows.Close()

	shipments := make([]demokit.Shipment, 0)
	for rows.Next() {
		var s demokit.Shipment
		if err := rows.Scan(&s.ID, &s.OrderID, &s.CustomerID, &s.Status, &s.CreatedAt); err != nil {
			demokit.WriteError(w, http.StatusInternalServerError, "failed to scan shipment")
			return
		}
		shipments = append(shipments, s)
	}
	demokit.WriteJSON(w, http.StatusOK, shipments)
}

func shouldDrop(seq int64, rate float64) bool {
	if rate <= 0 {
		return false
	}
	if rate >= 1 {
		return true
	}
	// Golden-ratio quasi-random sequence keeps fault injection deterministic across runs.
	frac := math.Mod(float64(seq)*0.6180339887498949, 1.0)
	return frac < rate
}

func runNaiveConsumer(ctx context.Context, pool *pgxpool.Pool, brokers []string, topic, groupID string, metrics *telemetry.Metrics, logger *slog.Logger) {
	if err := demokit.EnsureKafkaTopic(ctx, brokers, topic, 3, logger); err != nil {
		return
	}

	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers:                brokers,
		GroupID:                groupID,
		Topic:                  topic,
		StartOffset:            kafka.FirstOffset,
		MinBytes:               1,
		MaxBytes:               10e6,
		MaxWait:                500 * time.Millisecond,
		WatchPartitionChanges:  true,
		PartitionWatchInterval: 2 * time.Second,
	})
	defer reader.Close()

	for {
		if ctx.Err() != nil {
			return
		}
		msg, err := reader.ReadMessage(ctx)
		if err != nil {
			if ctx.Err() != nil || errors.Is(err, context.Canceled) || errors.Is(err, io.EOF) {
				return
			}
			logger.Warn("naive consumer read failed", "error", err)
			time.Sleep(250 * time.Millisecond)
			continue
		}

		var env event.Envelope
		if err := json.Unmarshal(msg.Value, &env); err != nil {
			logger.Warn("naive consumer unmarshal envelope failed", "error", err)
			continue
		}
		var payload demokit.OrderPlacedEvent
		if err := json.Unmarshal(env.Payload, &payload); err != nil {
			logger.Warn("naive consumer unmarshal payload failed", "error", err)
			continue
		}

		// Intentionally non-idempotent insert: duplicates create duplicate shipments.
		if _, err := pool.Exec(ctx, `
			INSERT INTO shipments (id, order_id, customer_id, status, created_at)
			VALUES ($1, $2, $3, 'CREATED', $4)
		`, uuid.Must(uuid.NewV7()).String(), payload.OrderID, payload.CustomerID, time.Now().UTC()); err != nil {
			logger.Warn("naive consumer insert shipment failed", "order_id", payload.OrderID, "error", err)
		} else {
			metrics.IncNaiveOrder("shipment_created")
		}
	}
}

func main() {
	var (
		httpAddr     = flag.String("http", demokit.EnvOr("HTTP_ADDR", ":8082"), "HTTP listen address")
		dbURL        = flag.String("db", demokit.EnvOr("DATABASE_URL", "postgres://postgres:postgres@localhost:5432/dualguard_naive?sslmode=disable"), "PostgreSQL connection URL")
		brokersFlag  = flag.String("brokers", demokit.EnvOr("KAFKA_BROKERS", "localhost:9092"), "Comma-separated Kafka bootstrap servers")
		topic        = flag.String("topic", demokit.EnvOr("KAFKA_TOPIC", "orders.naive.placed"), "Kafka destination topic")
		groupID      = flag.String("group", demokit.EnvOr("KAFKA_GROUP", "naive-shipping-service"), "Kafka consumer group ID")
		withConsumer = flag.Bool("with-consumer", demokit.EnvBoolOr("WITH_CONSUMER", true), "Run embedded naive consumer alongside producer")
		delayMs      = flag.Int("chaos-delay-ms", demokit.EnvIntOr("CHAOS_DELAY_MS", 0), "Artificial delay (ms) between DB commit and Kafka publish")
		crashEveryN  = flag.Int("chaos-crash-every-n", demokit.EnvIntOr("CHAOS_CRASH_EVERY_N", 0), "Exit process immediately after DB commit on every Nth order")
		dropRate     = flag.Float64("chaos-drop-rate", demokit.EnvFloatOr("CHAOS_DROP_RATE", 0), "Fraction [0.0-1.0] of Kafka publishes to drop after DB commit")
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
	shutdownTracing, err := telemetry.InitTracing(ctx, "naive-service")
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
	if err := demokit.EnsureShipmentsTable(ctx, pool); err != nil {
		logger.Error("failed to ensure shipments table", "error", err)
		os.Exit(1)
	}

	brokers := demokit.SplitCSV(*brokersFlag)
	writer := &kafka.Writer{
		Addr:                   kafka.TCP(brokers...),
		Balancer:               &kafka.Hash{},
		RequiredAcks:           kafka.RequireAll,
		AllowAutoTopicCreation: true,
		BatchTimeout:           10 * time.Millisecond,
	}
	defer writer.Close()

	chaos := ChaosConfig{
		DelayMs:     *delayMs,
		CrashEveryN: *crashEveryN,
		DropRate:    *dropRate,
	}
	handler := NewNaiveHandler(pool, writer, *topic, chaos, logger)
	handler.SetMetrics(metrics)

	srv := &http.Server{
		Addr:              *httpAddr,
		Handler:           handler.Routes(),
		ReadHeaderTimeout: 5 * time.Second,
	}

	var wg sync.WaitGroup
	errCh := make(chan error, 1)

	if *withConsumer {
		wg.Add(1)
		go func() {
			defer wg.Done()
			runNaiveConsumer(ctx, pool, brokers, *topic, *groupID, metrics, logger)
		}()
	}

	wg.Add(1)
	go func() {
		defer wg.Done()
		logger.Info("naive-service listening",
			"http_addr", *httpAddr,
			"topic", *topic,
			"with_consumer", *withConsumer,
			"chaos_delay_ms", chaos.DelayMs,
			"chaos_crash_every_n", chaos.CrashEveryN,
			"chaos_drop_rate", chaos.DropRate,
		)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
	}()

	select {
	case <-ctx.Done():
	case err := <-errCh:
		logger.Error("naive-service failed", "error", err)
		stop()
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = srv.Shutdown(shutdownCtx)
	wg.Wait()
	logger.Info("naive-service stopped cleanly")
}
