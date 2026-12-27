package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"os"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Ayush4958/dualguard/pkg/event"
	"github.com/Ayush4958/dualguard/pkg/outbox"
)

func main() {
	dbURL := flag.String("db", envOr("DATABASE_URL", "postgres://postgres:postgres@localhost:5432/dualguard?sslmode=disable"), "PostgreSQL connection URL")
	count := flag.Int("count", 50, "Number of synthetic OrderPlaced events to enqueue")
	aggregates := flag.Int("aggregates", 5, "Number of distinct aggregate IDs across seeded events")
	flag.Parse()

	if *count <= 0 {
		log.Fatalf("--count must be positive, got %d", *count)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	pool, err := pgxpool.New(ctx, *dbURL)
	if err != nil {
		log.Fatalf("connect PostgreSQL: %v", err)
	}
	defer pool.Close()

	writer, err := outbox.NewWriter(pool)
	if err != nil {
		log.Fatalf("init outbox writer: %v", err)
	}

	for i := 1; i <= *count; i++ {
		aggNum := ((i - 1) % *aggregates) + 1
		orderID := fmt.Sprintf("ord-%03d-%d", aggNum, i)
		aggID := fmt.Sprintf("cust-%03d", aggNum)

		payload, err := json.Marshal(map[string]any{
			"order_id":    orderID,
			"customer_id": aggID,
			"amount":      float64(i) * 12.50,
			"sequence":    i,
		})
		if err != nil {
			log.Fatalf("marshal payload %d: %v", i, err)
		}

		env := event.New("Order", aggID, "OrderPlaced", payload).
			WithHeader("source", "seed_outbox")

		if err := writer.WithTransaction(ctx, func(tx pgx.Tx) error {
			return writer.Enqueue(ctx, tx, env)
		}); err != nil {
			log.Fatalf("enqueue event %d: %v", i, err)
		}
	}

	log.Printf("Seeded %d PENDING outbox events across %d aggregate keys", *count, *aggregates)
}

func envOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
