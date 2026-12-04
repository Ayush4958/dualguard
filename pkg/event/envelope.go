// Package event defines the canonical event envelope used throughout DualGuard.
// Every domain event passes through this envelope before being persisted to the
// outbox table, dispatched to Kafka, and consumed by downstream services.
package event

import (
	"fmt"
	"time"

	"github.com/google/uuid"
)

// Envelope is the wire-format wrapper for a domain event.
//
// Key design decisions:
//   - ID uses UUIDv7 (RFC 9562): the first 48 bits encode a millisecond-precision
//     Unix timestamp, making primary key index inserts append-only and naturally
//     chronologically sorted. This eliminates B-tree page splits under high write loads.
//   - Payload is []byte, not interface{}. Callers serialize their domain types before
//     constructing the envelope. This avoids runtime reflection inside the library,
//     keeps the wire format explicit, and allows callers to use any codec (JSON,
//     Protobuf, Avro) without library changes.
//   - Headers carry trace context (W3C traceparent) and arbitrary metadata. They are
//     propagated through the outbox table into Kafka record headers.
type Envelope struct {
	ID            uuid.UUID         `json:"id"`
	AggregateType string            `json:"aggregate_type"`
	AggregateID   string            `json:"aggregate_id"`
	EventType     string            `json:"event_type"`
	Payload       []byte            `json:"payload"`
	Headers       map[string]string `json:"headers"`
	CreatedAt     time.Time         `json:"created_at"`
}

// New constructs an Envelope with a freshly generated UUIDv7 and the current
// UTC timestamp. The payload must be pre-serialized by the caller.
func New(aggregateType, aggregateID, eventType string, payload []byte) Envelope {
	return Envelope{
		ID:            uuid.Must(uuid.NewV7()),
		AggregateType: aggregateType,
		AggregateID:   aggregateID,
		EventType:     eventType,
		Payload:       payload,
		Headers:       make(map[string]string),
		CreatedAt:     time.Now().UTC(),
	}
}

// WithHeader returns a copy of the envelope with the given header key-value pair
// added. It does not mutate the original envelope's header map.
func (e Envelope) WithHeader(key, value string) Envelope {
	headers := make(map[string]string, len(e.Headers)+1)
	for k, v := range e.Headers {
		headers[k] = v
	}
	headers[key] = value
	e.Headers = headers
	return e
}

// Validate checks that all required fields are non-empty.
// Returns an error describing the first missing field.
func (e Envelope) Validate() error {
	if e.ID == uuid.Nil {
		return fmt.Errorf("event: envelope ID is nil")
	}
	if e.AggregateType == "" {
		return fmt.Errorf("event: aggregate_type is empty")
	}
	if e.AggregateID == "" {
		return fmt.Errorf("event: aggregate_id is empty")
	}
	if e.EventType == "" {
		return fmt.Errorf("event: event_type is empty")
	}
	if len(e.Payload) == 0 {
		return fmt.Errorf("event: payload is empty")
	}
	return nil
}
