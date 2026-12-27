package relay_test

import (
	"context"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Ayush4958/dualguard/pkg/relay"
)

func ExampleNew() {
	ctx := context.Background()
	var pool *pgxpool.Pool

	r, err := relay.New(pool, []string{"localhost:9092"},
		relay.WithDefaultTopic("orders.placed"),
		relay.WithWorkerCount(4),
	)
	if err != nil {
		return
	}

	_ = r.Start(ctx)
}

func ExampleNew_strictOrdering() {
	ctx := context.Background()
	var pool *pgxpool.Pool

	// Strict aggregate ordering guarantees an aggregate's earlier events finish
	// publishing before newer events for the same aggregate are claimed.
	r, err := relay.New(pool, []string{"localhost:9092"},
		relay.WithDefaultTopic("orders.placed"),
		relay.WithStrictAggregateOrdering(true),
	)
	if err != nil {
		return
	}

	_ = r.Start(ctx)
}
