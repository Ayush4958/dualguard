package main

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Ayush4958/dualguard/apps/demo/internal/demokit"
	"github.com/Ayush4958/dualguard/apps/internal/telemetry"
	"github.com/Ayush4958/dualguard/pkg/event"
	"github.com/Ayush4958/dualguard/pkg/outbox"
)

// OrderHandler serves the resilient order placement HTTP endpoints using
// DualGuard's Transactional Outbox writer.
type OrderHandler struct {
	pool    *pgxpool.Pool
	writer  outbox.Writer
	logger  *slog.Logger
	metrics *telemetry.Metrics
}

// NewOrderHandler constructs an OrderHandler.
func NewOrderHandler(pool *pgxpool.Pool, writer outbox.Writer, logger *slog.Logger) *OrderHandler {
	if logger == nil {
		logger = slog.Default()
	}
	return &OrderHandler{
		pool:   pool,
		writer: writer,
		logger: logger,
	}
}

// SetMetrics attaches Prometheus collectors to the handler.
func (h *OrderHandler) SetMetrics(m *telemetry.Metrics) {
	h.metrics = m
}

// Routes registers HTTP handlers on an http.ServeMux wrapped with OpenTelemetry middleware.
func (h *OrderHandler) Routes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /orders", h.CreateOrder)
	mux.HandleFunc("GET /orders/{id}", h.GetOrder)
	mux.HandleFunc("GET /healthz", demokit.HealthHandler(h.pool))
	if h.metrics != nil {
		mux.Handle("GET /metrics", h.metrics.Handler())
	}
	return telemetry.HTTPMiddleware("order-service", h.metrics, mux)
}

// CreateOrder atomically inserts the order into PostgreSQL and stages an
// OrderPlaced outbox event inside the same ACID transaction.
func (h *OrderHandler) CreateOrder(w http.ResponseWriter, r *http.Request) {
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

	evtPayload, err := json.Marshal(order.ToEvent())
	if err != nil {
		demokit.WriteError(w, http.StatusInternalServerError, "failed to encode order event")
		return
	}

	evt := event.New("Order", order.ID, "OrderPlaced", evtPayload).
		WithHeader("source", "order-service")

	err = h.writer.WithTransaction(r.Context(), func(tx pgx.Tx) error {
		if _, err := tx.Exec(r.Context(), `
			INSERT INTO orders (id, customer_id, amount, items, status, created_at)
			VALUES ($1, $2, $3, $4, $5, $6)
		`, order.ID, order.CustomerID, order.Amount, itemsJSON, order.Status, order.CreatedAt); err != nil {
			return err
		}

		return h.writer.Enqueue(r.Context(), tx, evt)
	})
	if err != nil {
		h.logger.Error("failed to place order atomically", "order_id", order.ID, "error", err)
		demokit.WriteError(w, http.StatusInternalServerError, "failed to place order")
		return
	}
	h.metrics.IncOutboxEnqueued(evt.EventType)

	h.logger.Info("order placed atomically with outbox event",
		"order_id", order.ID,
		"event_id", evt.ID.String(),
		"customer_id", order.CustomerID,
		"amount", order.Amount,
	)
	demokit.WriteJSON(w, http.StatusCreated, order)
}

// GetOrder fetches an order by ID from PostgreSQL.
func (h *OrderHandler) GetOrder(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if id == "" {
		demokit.WriteError(w, http.StatusBadRequest, "order id is required")
		return
	}

	var (
		order     Order
		itemsJSON []byte
	)
	err := h.pool.QueryRow(context.WithoutCancel(r.Context()), `
		SELECT id, customer_id, amount::float8, items, status, created_at
		FROM orders
		WHERE id = $1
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
