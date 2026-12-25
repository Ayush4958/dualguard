package main

import (
	"context"
	"encoding/json"
	"flag"
	"log"
	"log/slog"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/segmentio/kafka-go"

	"github.com/Ayush4958/dualguard/pkg/consumer"
	"github.com/Ayush4958/dualguard/pkg/event"
)

func main() {
	var (
		dbURL     = flag.String("db", envOr("DATABASE_URL", "postgres://postgres:postgres@localhost:5432/dualguard?sslmode=disable"), "PostgreSQL connection URL")
		brokers   = flag.String("brokers", envOr("KAFKA_BROKERS", "localhost:9092"), "Comma-separated Kafka bootstrap servers")
		topic     = flag.String("topic", envOr("KAFKA_TOPIC", "order-events"), "Kafka topic to consume")
		groupID   = flag.String("group", envOr("KAFKA_GROUP", "dualguard-test-consumer"), "Kafka consumer group ID")
		eventID   = flag.String("produce-duplicate", "", "If set to a UUID, produce two duplicate OrderPlaced messages to Kafka and exit")
	)
	flag.Parse()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	brokerList := splitCSV(*brokers)

	if *eventID != "" {
		id, err := uuid.Parse(*eventID)
		if err != nil {
			log.Fatalf("invalid --produce-duplicate UUID %q: %v", *eventID, err)
		}
		produceDuplicatePair(ctx, brokerList, *topic, id)
		return
	}

	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))

	pool, err := pgxpool.New(ctx, *dbURL)
	if err != nil {
		log.Fatalf("connect PostgreSQL: %v", err)
	}
	defer pool.Close()

	// Ensure demo destination table exists for manual verification.
	if _, err := pool.Exec(ctx, `
		CREATE TABLE IF NOT EXISTS processed_orders (
			id         SERIAL PRIMARY KEY,
			event_id   UUID NOT NULL,
			order_id   VARCHAR(255) NOT NULL,
			created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
		);
	`); err != nil {
		log.Fatalf("ensure processed_orders table: %v", err)
	}

	c, err := consumer.New(pool, brokerList, *groupID, *topic,
		consumer.WithLogger(logger),
		consumer.WithIgnoreUnknownEvents(true),
	)
	if err != nil {
		log.Fatalf("create idempotent consumer: %v", err)
	}

	if err := c.Register("OrderPlaced", func(ctx context.Context, tx pgx.Tx, evt event.Envelope) error {
		_, err := tx.Exec(ctx, `
			INSERT INTO processed_orders (event_id, order_id) VALUES ($1, $2)
		`, evt.ID, evt.AggregateID)
		return err
	}); err != nil {
		log.Fatalf("register handler: %v", err)
	}

	logger.Info("starting DualGuard test consumer",
		"brokers", brokerList,
		"topic", *topic,
		"group", *groupID,
	)

	if err := c.Start(ctx); err != nil {
		log.Fatalf("consumer exited with error: %v", err)
	}
	logger.Info("DualGuard test consumer stopped cleanly")
}

func produceDuplicatePair(ctx context.Context, brokers []string, topic string, id uuid.UUID) {
	w := &kafka.Writer{
		Addr:                   kafka.TCP(brokers...),
		Topic:                  topic,
		Balancer:               &kafka.Hash{},
		RequiredAcks:           kafka.RequireAll,
		AllowAutoTopicCreation: true,
	}
	defer w.Close()

	env := event.New("Order", "ord-dup-demo", "OrderPlaced", []byte(`{"order_id":"ord-dup-demo","amount":99.50}`))
	env.ID = id
	env.CreatedAt = time.Now().UTC()

	raw, err := json.Marshal(env)
	if err != nil {
		log.Fatalf("marshal envelope: %v", err)
	}

	msg := kafka.Message{Key: []byte(env.AggregateID), Value: raw}
	var writeErr error
	for attempt := 0; attempt < 15; attempt++ {
		if writeErr = w.WriteMessages(ctx, msg, msg); writeErr == nil {
			log.Printf("Produced 2 identical OrderPlaced messages (event_id=%s) to topic %q", id, topic)
			return
		}
		time.Sleep(250 * time.Millisecond)
	}
	log.Fatalf("write duplicate messages: %v", writeErr)
}

func splitCSV(s string) []string {
	parts := strings.Split(s, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		if trimmed := strings.TrimSpace(p); trimmed != "" {
			out = append(out, trimmed)
		}
	}
	return out
}

func envOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
