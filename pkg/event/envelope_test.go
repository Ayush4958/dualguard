package event_test

import (
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/Ayush4958/dualguard/pkg/event"
)

func TestNew_GeneratesValidUUIDv7(t *testing.T) {
	payload := []byte(`{"order_id":"123"}`)
	env := event.New("Order", "order-123", "OrderPlaced", payload)

	if env.ID == uuid.Nil {
		t.Fatal("expected non-nil UUID, got Nil")
	}

	// UUIDv7 version bits must be 0b0111
	if env.ID.Version() != 7 {
		t.Fatalf("expected UUID version 7, got %d", env.ID.Version())
	}
}

func TestNew_SetsTimeSortableUUIDs(t *testing.T) {
	payload := []byte(`{"data":"test"}`)

	first := event.New("Order", "o-1", "Created", payload)
	time.Sleep(2 * time.Millisecond) // UUIDv7 has ms precision
	second := event.New("Order", "o-2", "Created", payload)

	// UUIDv7 string representation is lexicographically sortable by time
	if first.ID.String() >= second.ID.String() {
		t.Fatalf("expected first UUID (%s) < second UUID (%s) for time ordering",
			first.ID.String(), second.ID.String())
	}
}

func TestNew_SetsCreatedAtToUTC(t *testing.T) {
	before := time.Now().UTC()
	env := event.New("Order", "o-1", "Created", []byte(`{}`))
	after := time.Now().UTC()

	if env.CreatedAt.Before(before) || env.CreatedAt.After(after) {
		t.Fatalf("CreatedAt %v is not between %v and %v", env.CreatedAt, before, after)
	}
	if env.CreatedAt.Location() != time.UTC {
		t.Fatalf("expected UTC timezone, got %v", env.CreatedAt.Location())
	}
}

func TestNew_InitializesEmptyHeaders(t *testing.T) {
	env := event.New("Order", "o-1", "Created", []byte(`{}`))

	if env.Headers == nil {
		t.Fatal("expected non-nil headers map")
	}
	if len(env.Headers) != 0 {
		t.Fatalf("expected empty headers, got %d entries", len(env.Headers))
	}
}

func TestWithHeader_AddsHeaderWithoutMutation(t *testing.T) {
	original := event.New("Order", "o-1", "Created", []byte(`{}`))
	original = original.WithHeader("traceparent", "00-abc123-def456-01")

	modified := original.WithHeader("custom-key", "custom-value")

	// Original should still have exactly 1 header
	if len(original.Headers) != 1 {
		t.Fatalf("expected original to have 1 header, got %d", len(original.Headers))
	}
	if _, ok := original.Headers["custom-key"]; ok {
		t.Fatal("original was mutated — custom-key should not exist")
	}

	// Modified should have both headers
	if len(modified.Headers) != 2 {
		t.Fatalf("expected modified to have 2 headers, got %d", len(modified.Headers))
	}
	if modified.Headers["traceparent"] != "00-abc123-def456-01" {
		t.Fatalf("expected traceparent header preserved, got %q", modified.Headers["traceparent"])
	}
	if modified.Headers["custom-key"] != "custom-value" {
		t.Fatalf("expected custom-key header, got %q", modified.Headers["custom-key"])
	}
}

func TestJSONSerializer_RoundTrip(t *testing.T) {
	type OrderPayload struct {
		OrderID    string  `json:"order_id"`
		Amount     float64 `json:"amount"`
		CustomerID string  `json:"customer_id"`
	}

	serializer := event.JSONSerializer{}

	original := OrderPayload{
		OrderID:    "ord-456",
		Amount:     149.99,
		CustomerID: "cust-789",
	}

	data, err := serializer.Marshal(original)
	if err != nil {
		t.Fatalf("marshal failed: %v", err)
	}

	var decoded OrderPayload
	if err := serializer.Unmarshal(data, &decoded); err != nil {
		t.Fatalf("unmarshal failed: %v", err)
	}

	if decoded != original {
		t.Fatalf("round-trip mismatch: got %+v, want %+v", decoded, original)
	}
}

func TestEnvelope_JSONRoundTrip(t *testing.T) {
	serializer := event.JSONSerializer{}

	env := event.New("Order", "ord-123", "OrderPlaced", []byte(`{"amount":99.50}`))
	env = env.WithHeader("traceparent", "00-tid-sid-01")

	data, err := serializer.Marshal(env)
	if err != nil {
		t.Fatalf("marshal envelope failed: %v", err)
	}
	if !strings.Contains(string(data), `"payload":{"amount":99.50}`) {
		t.Fatalf("expected raw human-readable JSON payload (no base64), got: %s", string(data))
	}

	var decoded event.Envelope
	if err := serializer.Unmarshal(data, &decoded); err != nil {
		t.Fatalf("unmarshal envelope failed: %v", err)
	}

	if decoded.ID != env.ID {
		t.Fatalf("ID mismatch: got %s, want %s", decoded.ID, env.ID)
	}
	if decoded.AggregateType != env.AggregateType {
		t.Fatalf("AggregateType mismatch: got %s, want %s", decoded.AggregateType, env.AggregateType)
	}
	if decoded.AggregateID != env.AggregateID {
		t.Fatalf("AggregateID mismatch: got %s, want %s", decoded.AggregateID, env.AggregateID)
	}
	if decoded.EventType != env.EventType {
		t.Fatalf("EventType mismatch: got %s, want %s", decoded.EventType, env.EventType)
	}
	if string(decoded.Payload) != string(env.Payload) {
		t.Fatalf("Payload mismatch: got %s, want %s", decoded.Payload, env.Payload)
	}
	if decoded.Headers["traceparent"] != "00-tid-sid-01" {
		t.Fatalf("Headers mismatch: got %v, want traceparent=00-tid-sid-01", decoded.Headers)
	}
}

func TestValidate_RejectsEmptyFields(t *testing.T) {
	tests := []struct {
		name    string
		env     event.Envelope
		wantErr string
	}{
		{
			name:    "nil UUID",
			env:     event.Envelope{},
			wantErr: "envelope ID is nil",
		},
		{
			name: "empty aggregate_type",
			env: event.Envelope{
				ID: uuid.Must(uuid.NewV7()),
			},
			wantErr: "aggregate_type is empty",
		},
		{
			name: "empty aggregate_id",
			env: event.Envelope{
				ID:            uuid.Must(uuid.NewV7()),
				AggregateType: "Order",
			},
			wantErr: "aggregate_id is empty",
		},
		{
			name: "empty event_type",
			env: event.Envelope{
				ID:            uuid.Must(uuid.NewV7()),
				AggregateType: "Order",
				AggregateID:   "o-1",
			},
			wantErr: "event_type is empty",
		},
		{
			name: "empty payload",
			env: event.Envelope{
				ID:            uuid.Must(uuid.NewV7()),
				AggregateType: "Order",
				AggregateID:   "o-1",
				EventType:     "Created",
			},
			wantErr: "payload is empty",
		},
		{
			name: "whitespace aggregate_type",
			env: event.Envelope{
				ID:            uuid.Must(uuid.NewV7()),
				AggregateType: "   ",
				AggregateID:   "o-1",
				EventType:     "Created",
				Payload:       []byte(`{}`),
			},
			wantErr: "aggregate_type is empty",
		},
		{
			name: "whitespace aggregate_id",
			env: event.Envelope{
				ID:            uuid.Must(uuid.NewV7()),
				AggregateType: "Order",
				AggregateID:   "\t ",
				EventType:     "Created",
				Payload:       []byte(`{}`),
			},
			wantErr: "aggregate_id is empty",
		},
		{
			name: "whitespace event_type",
			env: event.Envelope{
				ID:            uuid.Must(uuid.NewV7()),
				AggregateType: "Order",
				AggregateID:   "o-1",
				EventType:     " \n ",
				Payload:       []byte(`{}`),
			},
			wantErr: "event_type is empty",
		},
		{
			name: "invalid json payload",
			env: event.Envelope{
				ID:            uuid.Must(uuid.NewV7()),
				AggregateType: "Order",
				AggregateID:   "o-1",
				EventType:     "Created",
				Payload:       []byte(`not-json`),
			},
			wantErr: "payload must be valid JSON",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			err := tc.env.Validate()
			if err == nil {
				t.Fatal("expected validation error, got nil")
			}
			if !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("expected error containing %q, got %q", tc.wantErr, err.Error())
			}
		})
	}
}

func TestValidate_AcceptsValidEnvelope(t *testing.T) {
	env := event.New("Order", "o-1", "Created", []byte(`{"ok":true}`))
	if err := env.Validate(); err != nil {
		t.Fatalf("expected nil error for valid envelope, got: %v", err)
	}
}
