// Package demokit provides shared domain DTOs, HTTP JSON helpers, and idempotent
// PostgreSQL schema bootstrap utilities used by the Phase 4 reference services.
package demokit

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/google/uuid"
)

// CreateOrderRequest supports both "amount" and "total_amount" field names so
// callers and curl demos work interchangeably.
type CreateOrderRequest struct {
	CustomerID  string   `json:"customer_id"`
	Amount      float64  `json:"amount"`
	TotalAmount float64  `json:"total_amount"`
	Items       []string `json:"items"`
}

// Order represents a persisted order record.
type Order struct {
	ID         string    `json:"id"`
	CustomerID string    `json:"customer_id"`
	Amount     float64   `json:"amount"`
	Items      []string  `json:"items,omitempty"`
	Status     string    `json:"status"`
	CreatedAt  time.Time `json:"created_at"`
}

// OrderPlacedEvent is the domain event payload emitted when an order is created.
type OrderPlacedEvent struct {
	OrderID    string    `json:"order_id"`
	CustomerID string    `json:"customer_id"`
	Amount     float64   `json:"amount"`
	Items      []string  `json:"items,omitempty"`
	Timestamp  time.Time `json:"timestamp"`
}

// Shipment represents a fulfillment record created when OrderPlaced is processed.
type Shipment struct {
	ID         string    `json:"id"`
	OrderID    string    `json:"order_id"`
	CustomerID string    `json:"customer_id"`
	Status     string    `json:"status"`
	CreatedAt  time.Time `json:"created_at"`
}

// ParseCreateOrderRequest decodes and validates an incoming POST /orders payload.
func ParseCreateOrderRequest(r *http.Request) (Order, error) {
	var req CreateOrderRequest
	dec := json.NewDecoder(http.MaxBytesReader(nil, r.Body, 1<<20))
	if err := dec.Decode(&req); err != nil {
		return Order{}, fmt.Errorf("invalid JSON payload: %w", err)
	}

	req.CustomerID = strings.TrimSpace(req.CustomerID)
	if req.CustomerID == "" {
		return Order{}, fmt.Errorf("customer_id is required")
	}

	amount := req.Amount
	if amount <= 0 {
		amount = req.TotalAmount
	}
	if amount <= 0 {
		return Order{}, fmt.Errorf("amount must be positive")
	}

	items := req.Items
	if items == nil {
		items = []string{}
	}

	return Order{
		ID:         uuid.Must(uuid.NewV7()).String(),
		CustomerID: req.CustomerID,
		Amount:     amount,
		Items:      items,
		Status:     "PLACED",
		CreatedAt:  time.Now().UTC(),
	}, nil
}

// ToEvent converts an Order into its domain OrderPlacedEvent payload.
func (o Order) ToEvent() OrderPlacedEvent {
	return OrderPlacedEvent{
		OrderID:    o.ID,
		CustomerID: o.CustomerID,
		Amount:     o.Amount,
		Items:      o.Items,
		Timestamp:  o.CreatedAt,
	}
}
