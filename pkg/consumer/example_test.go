package consumer_test

import (
	"context"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Ayush4958/dualguard/pkg/consumer"
	"github.com/Ayush4958/dualguard/pkg/event"
)

func ExampleNew() {
	ctx := context.Background()
	var pool *pgxpool.Pool

	if err := consumer.EnsureSchema(ctx, pool); err != nil {
		return
	}

	c, err := consumer.New(pool, []string{"localhost:9092"}, "shipping-service", "orders.placed",
		consumer.WithIgnoreUnknownEvents(true),
	)
	if err != nil {
		return
	}
	defer func() { _ = c.Close() }()

	if err := c.Register("OrderPlaced", func(ctx context.Context, tx pgx.Tx, evt event.Envelope) error {
		_, err := tx.Exec(ctx, "INSERT INTO shipments (order_id) VALUES ($1)", evt.AggregateID)
		return err
	}); err != nil {
		return
	}

	_ = c.Start(ctx)
}
