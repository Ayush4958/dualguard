//go:build integration

package benchmarks_test

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/Ayush4958/dualguard/pkg/relay"
)

func BenchmarkOutboxThroughput_Batch50(b *testing.B) {
	benchOutboxThroughput(b, 50, 4)
}

func BenchmarkOutboxThroughput_Batch100(b *testing.B) {
	benchOutboxThroughput(b, 100, 4)
}

func BenchmarkOutboxThroughput_Batch500(b *testing.B) {
	benchOutboxThroughput(b, 500, 4)
}

func benchOutboxThroughput(b *testing.B, batchSize int, workers int) {
	if testing.Short() {
		b.Skip("skipping containerized outbox throughput benchmark in -short mode")
	}

	b.StopTimer()
	ctx := context.Background()
	topic := fmt.Sprintf("bench.throughput.b%d", batchSize)
	ensureBenchTopic(b, ctx, topic, 3)
	resetOutboxAndConsumerTables(b, ctx)

	seedOutboxCopy(b, ctx, b.N)

	silentLogger := slog.New(slog.NewTextHandler(io.Discard, nil))
	r, err := relay.New(
		benchPool,
		benchBrokers,
		relay.WithDefaultTopic(topic),
		relay.WithBatchSize(batchSize),
		relay.WithWorkerCount(workers),
		relay.WithPollInterval(2*time.Millisecond),
		relay.WithLogger(silentLogger),
	)
	if err != nil {
		b.Fatalf("relay.New: %v", err)
	}

	relayCtx, cancelRelay := context.WithCancel(ctx)
	relayErrCh := make(chan error, 1)

	b.ResetTimer()
	b.StartTimer()
	start := time.Now()

	go func() {
		relayErrCh <- r.Start(relayCtx)
	}()

	waitForOutboxDrained(b, ctx, b.N)

	elapsed := time.Since(start)
	b.StopTimer()

	cancelRelay()
	if err := <-relayErrCh; err != nil {
		b.Fatalf("relay.Start exited with error: %v", err)
	}

	if elapsed > 0 {
		b.ReportMetric(float64(b.N)/elapsed.Seconds(), "events/sec")
	}
}

func seedOutboxCopy(b *testing.B, ctx context.Context, count int) {
	b.Helper()
	if count <= 0 {
		return
	}

	now := time.Now().UTC()
	payload := `{"order_id":"bench-ord","customer_id":"cust-bench","amount":49.99}`
	headers := `{"source":"bench"}`

	idx := 0
	src := pgx.CopyFromFunc(func() ([]any, error) {
		if idx >= count {
			return nil, nil
		}
		i := idx
		idx++
		return []any{
			uuid.Must(uuid.NewV7()),
			"Order",
			fmt.Sprintf("ord-bench-%d", i%64),
			"OrderPlaced",
			payload,
			headers,
			"PENDING",
			now,
		}, nil
	})

	_, err := benchPool.CopyFrom(
		ctx,
		pgx.Identifier{"outbox_events"},
		[]string{"id", "aggregate_type", "aggregate_id", "event_type", "payload", "headers", "status", "created_at"},
		src,
	)
	if err != nil {
		b.Fatalf("CopyFrom outbox_events (%d rows): %v", count, err)
	}
}

func waitForOutboxDrained(b *testing.B, ctx context.Context, expected int) {
	b.Helper()
	deadline := time.Now().Add(2 * time.Minute)
	for time.Now().Before(deadline) {
		var drained bool
		err := benchPool.QueryRow(ctx, `
			SELECT NOT EXISTS (SELECT 1 FROM outbox_events WHERE status = 'PENDING')
			   AND NOT EXISTS (SELECT 1 FROM outbox_events WHERE status = 'IN_FLIGHT')
		`).Scan(&drained)
		if err == nil && drained {
			var published int
			if cErr := benchPool.QueryRow(ctx, `SELECT COUNT(*)::int FROM outbox_events WHERE status = 'PUBLISHED'`).Scan(&published); cErr == nil && published >= expected {
				return
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	b.Fatalf("timed out waiting for %d outbox events to transition to PUBLISHED", expected)
}
