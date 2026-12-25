package relay

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/segmentio/kafka-go"

	"github.com/Ayush4958/dualguard/pkg/event"
)

// PublishResult reports the outcome of dispatching one outbox event to Kafka.
type PublishResult struct {
	EventID uuid.UUID
	Err     error
}

// Publisher dispatches claimed outbox batches to a message broker.
type Publisher interface {
	PublishBatch(ctx context.Context, records []OutboxRecord) ([]PublishResult, error)
	Close() error
}

type kafkaBatchWriter interface {
	WriteMessages(ctx context.Context, msgs ...kafka.Message) error
	Close() error
}

type kafkaPublisher struct {
	writer        kafkaBatchWriter
	serializer    event.Serializer
	topicResolver TopicResolver
	timeout       time.Duration
}

// NewKafkaPublisher creates a Kafka-backed Publisher routing records by
// AggregateID (&kafka.Hash{}) with full-ISR durability (RequireAll).
// Combine with WithStrictAggregateOrdering(true) when strict per-aggregate
// ordering is required across multiple workers and retries.
func NewKafkaPublisher(brokers []string, cfg Config) (Publisher, error) {
	if len(brokers) == 0 {
		return nil, fmt.Errorf("relay: kafka brokers list is empty")
	}
	if err := cfg.Validate(); err != nil {
		return nil, err
	}

	writer := &kafka.Writer{
		Addr:                   kafka.TCP(brokers...),
		Balancer:               &kafka.Hash{},
		RequiredAcks:           kafka.RequireAll,
		AllowAutoTopicCreation: cfg.AllowAutoTopicCreation,
		BatchTimeout:           10 * time.Millisecond,
		Transport:              cfg.Transport,
	}

	return newKafkaPublisherWithDeps(writer, cfg.ResolveTopic, cfg.Serializer, cfg.PublishTimeout), nil
}

func newKafkaPublisherWithWriter(writer kafkaBatchWriter, resolver TopicResolver, timeout time.Duration) *kafkaPublisher {
	return newKafkaPublisherWithDeps(writer, resolver, event.JSONSerializer{}, timeout)
}

func newKafkaPublisherWithDeps(writer kafkaBatchWriter, resolver TopicResolver, serializer event.Serializer, timeout time.Duration) *kafkaPublisher {
	if timeout <= 0 {
		timeout = DefaultPublishTimeout
	}
	if serializer == nil {
		serializer = event.JSONSerializer{}
	}
	return &kafkaPublisher{
		writer:        writer,
		serializer:    serializer,
		topicResolver: resolver,
		timeout:       timeout,
	}
}

// PublishBatch serializes each Envelope, partitions by AggregateID, and
// publishes to Kafka. Partial batch failures (kafka.WriteErrors) are mapped 1:1
// to each event's PublishResult so already-ACKed events are still marked PUBLISHED.
func (p *kafkaPublisher) PublishBatch(ctx context.Context, records []OutboxRecord) ([]PublishResult, error) {
	if len(records) == 0 {
		return nil, nil
	}

	msgs := make([]kafka.Message, 0, len(records))
	results := make([]PublishResult, len(records))
	msgIndices := make([]int, 0, len(records))

	for i, rec := range records {
		results[i] = PublishResult{EventID: rec.Envelope.ID}

		topic := strings.TrimSpace(p.topicResolver(rec.Envelope))
		if topic == "" {
			results[i].Err = fmt.Errorf("resolved kafka topic is empty for event %s", rec.Envelope.ID)
			continue
		}

		value, err := p.serializer.Marshal(rec.Envelope)
		if err != nil {
			results[i].Err = fmt.Errorf("serialize envelope: %w", err)
			continue
		}

		msgs = append(msgs, kafka.Message{
			Topic:   topic,
			Key:     []byte(rec.Envelope.AggregateID),
			Value:   value,
			Headers: buildKafkaHeaders(rec.Envelope),
			Time:    rec.Envelope.CreatedAt,
		})
		msgIndices = append(msgIndices, i)
	}

	if len(msgs) == 0 {
		return results, fmt.Errorf("relay: all %d events failed serialization or topic resolution", len(records))
	}

	pubCtx, cancel := context.WithTimeout(ctx, p.timeout)
	defer cancel()

	err := p.writer.WriteMessages(pubCtx, msgs...)
	if err == nil {
		return results, nil
	}

	var writeErrs kafka.WriteErrors
	if errors.As(err, &writeErrs) && len(writeErrs) == len(msgs) {
		for msgPos, origIdx := range msgIndices {
			if writeErrs[msgPos] != nil {
				results[origIdx].Err = writeErrs[msgPos]
			}
		}
		return results, err
	}

	for _, origIdx := range msgIndices {
		results[origIdx].Err = err
	}
	return results, err
}

// Close flushes and closes the underlying Kafka writer.
func (p *kafkaPublisher) Close() error {
	if p.writer == nil {
		return nil
	}
	return p.writer.Close()
}

func isReservedHeader(key string) bool {
	switch strings.ToLower(key) {
	case "x-event-id", "x-event-type", "x-aggregate-type", "x-aggregate-id":
		return true
	default:
		return false
	}
}

func buildKafkaHeaders(env event.Envelope) []kafka.Header {
	headers := make([]kafka.Header, 0, len(env.Headers)+4)

	if len(env.Headers) > 0 {
		keys := make([]string, 0, len(env.Headers))
		for k := range env.Headers {
			if isReservedHeader(k) {
				continue
			}
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			headers = append(headers, kafka.Header{Key: k, Value: []byte(env.Headers[k])})
		}
	}

	headers = append(headers,
		kafka.Header{Key: "x-event-id", Value: []byte(env.ID.String())},
		kafka.Header{Key: "x-event-type", Value: []byte(env.EventType)},
		kafka.Header{Key: "x-aggregate-type", Value: []byte(env.AggregateType)},
		kafka.Header{Key: "x-aggregate-id", Value: []byte(env.AggregateID)},
	)
	return headers
}
