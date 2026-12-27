package outbox_test

import (
	"context"
	"encoding/json"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Ayush4958/dualguard/pkg/event"
	"github.com/Ayush4958/dualguard/pkg/outbox"
)

func ExampleEnsureSchema() {
	ctx := context.Background()
	var pool *pgxpool.Pool

	// Idempotently creates/upgrades outbox_events and partial relay indexes.
	_ = outbox.EnsureSchema(ctx, pool)
}

func ExampleWriter_WithTransaction() {
	ctx := context.Background()
	var pool *pgxpool.Pool

	writer, err := outbox.NewWriter(pool)
	if err != nil {
		return
	}

	payload, err := json.Marshal(map[string]any{"order_id": "ord-123", "amount": 49.99})
	if err != nil {
		return
	}
	evt := event.New("Order", "ord-123", "OrderPlaced", payload)

	_ = writer.WithTransaction(ctx, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, "INSERT INTO orders (id, amount) VALUES ($1, $2)", "ord-123", 49.99); err != nil {
			return err
		}
		return writer.Enqueue(ctx, tx, evt)
	})
}
