package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Ayush4958/dualguard/apps/demo/internal/demokit"
	"github.com/Ayush4958/dualguard/apps/internal/telemetry"
	"github.com/Ayush4958/dualguard/pkg/event"
)

// ShipmentHandler processes OrderPlaced events idempotently inside the
// consumer's deduplicated transaction and exposes shipment inspection endpoints.
type ShipmentHandler struct {
	pool    *pgxpool.Pool
	logger  *slog.Logger
	metrics *telemetry.Metrics
}

// NewShipmentHandler constructs a ShipmentHandler.
func NewShipmentHandler(pool *pgxpool.Pool, logger *slog.Logger) *ShipmentHandler {
	if logger == nil {
		logger = slog.Default()
	}
	return &ShipmentHandler{
		pool:   pool,
		logger: logger,
	}
}

// SetMetrics attaches Prometheus collectors to the handler.
func (h *ShipmentHandler) SetMetrics(m *telemetry.Metrics) {
	h.metrics = m
}

// Routes registers HTTP health, metrics, and inspection routes.
func (h *ShipmentHandler) Routes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /shipments", h.ListShipments)
	mux.HandleFunc("GET /healthz", demokit.HealthHandler(h.pool))
	if h.metrics != nil {
		mux.Handle("GET /metrics", h.metrics.Handler())
	}
	return telemetry.HTTPMiddleware("shipping-service", h.metrics, mux)
}

// HandleOrderPlaced runs inside pkg/consumer's deduplication transaction,
// guaranteeing at most one shipment is created per OrderPlaced event ID.
func (h *ShipmentHandler) HandleOrderPlaced(ctx context.Context, tx pgx.Tx, evt event.Envelope) error {
	var payload OrderPlacedEvent
	if err := json.Unmarshal(evt.Payload, &payload); err != nil {
		return fmt.Errorf("unmarshal OrderPlacedEvent: %w", err)
	}
	if payload.OrderID == "" {
		payload.OrderID = evt.AggregateID
	}

	shipment := Shipment{
		ID:         uuid.Must(uuid.NewV7()).String(),
		OrderID:    payload.OrderID,
		CustomerID: payload.CustomerID,
		Status:     "CREATED",
		CreatedAt:  time.Now().UTC(),
	}

	if _, err := tx.Exec(ctx, `
		INSERT INTO shipments (id, order_id, customer_id, status, created_at)
		VALUES ($1, $2, $3, $4, $5)
	`, shipment.ID, shipment.OrderID, shipment.CustomerID, shipment.Status, shipment.CreatedAt); err != nil {
		return fmt.Errorf("insert shipment for order %s: %w", shipment.OrderID, err)
	}

	h.logger.Info("shipment created idempotently",
		"shipment_id", shipment.ID,
		"order_id", shipment.OrderID,
		"event_id", evt.ID.String(),
	)
	return nil
}

// ListShipments returns shipments, optionally filtered by ?order_id=.
func (h *ShipmentHandler) ListShipments(w http.ResponseWriter, r *http.Request) {
	orderID := r.URL.Query().Get("order_id")

	var (
		rows pgx.Rows
		err  error
	)
	if orderID != "" {
		rows, err = h.pool.Query(r.Context(), `
			SELECT id, order_id, customer_id, status, created_at
			FROM shipments
			WHERE order_id = $1
			ORDER BY created_at DESC
		`, orderID)
	} else {
		rows, err = h.pool.Query(r.Context(), `
			SELECT id, order_id, customer_id, status, created_at
			FROM shipments
			ORDER BY created_at DESC
			LIMIT 100
		`)
	}
	if err != nil {
		demokit.WriteError(w, http.StatusInternalServerError, "failed to query shipments")
		return
	}
	defer rows.Close()

	shipments := make([]Shipment, 0)
	for rows.Next() {
		var s Shipment
		if err := rows.Scan(&s.ID, &s.OrderID, &s.CustomerID, &s.Status, &s.CreatedAt); err != nil {
			demokit.WriteError(w, http.StatusInternalServerError, "failed to scan shipment")
			return
		}
		shipments = append(shipments, s)
	}
	if err := rows.Err(); err != nil {
		demokit.WriteError(w, http.StatusInternalServerError, "failed to iterate shipments")
		return
	}

	demokit.WriteJSON(w, http.StatusOK, shipments)
}
