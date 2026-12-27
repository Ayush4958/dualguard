package main

import (
	"context"
	"testing"

	"github.com/Ayush4958/dualguard/pkg/event"
)

func TestShipmentHandler_HandleOrderPlacedRejectsMalformedJSON(t *testing.T) {
	h := NewShipmentHandler(nil, nil)
	err := h.HandleOrderPlaced(context.Background(), nil, event.Envelope{
		AggregateType: "order",
		AggregateID:   "ord-1",
		EventType:     "OrderPlaced",
		Payload:       []byte("{not-json"),
	})
	if err == nil {
		t.Fatal("expected error for malformed OrderPlaced JSON payload, got nil")
	}
}
