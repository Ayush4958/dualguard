package consumer

import (
	"context"

	"github.com/jackc/pgx/v5"
	"github.com/segmentio/kafka-go"

	"github.com/Ayush4958/dualguard/pkg/event"
)

// HandlerFunc processes a deduplicated domain event inside the exact same
// PostgreSQL transaction used to record the event's idempotency key.
//
// If HandlerFunc returns an error, the consumer rolls back the entire
// transaction (including the idempotency key) and does NOT commit the Kafka
// offset so the message can be safely retried.
type HandlerFunc func(ctx context.Context, tx pgx.Tx, evt event.Envelope) error

// DeadLetterHandler handles poison-pill messages (e.g. malformed JSON) or
// events that exhausted MaxRetries. Returning nil permits the consumer to
// commit the Kafka offset and advance past the failing record.
type DeadLetterHandler func(ctx context.Context, msg kafka.Message, cause error) error
