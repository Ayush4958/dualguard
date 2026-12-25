//go:build integration

package benchmarks_test

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"sort"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/Ayush4958/dualguard/pkg/relay"
	"github.com/Ayush4958/dualguard/pkg/consumer"
	"github.com/Ayush4958/dualguard/pkg/event"
	"github.com/Ayush4958/dualguard/pkg/outbox"
)

func BenchmarkEndToEndLatency_P99(b *testing.B) {
	if testing.Short() {
		b.Skip("skipping containerized end-to-end latency benchmark in -short mode")
	}

	b.StopTimer()
	ctx := context.Background()
	topic := fmt.Sprintf("bench.latency.%d", time.Now().UnixNano())
	groupID := fmt.Sprintf("bench-latency-group-%d", time.Now().UnixNano())
	ensureBenchTopic(b, ctx, topic, 3)
	resetOutboxAndConsumerTables(b, ctx)

	silentLogger := slog.New(slog.NewTextHandler(io.Discard, nil))
	writer, err := outbox.NewWriter(benchPool)
	if err != nil {
		b.Fatalf("outbox.NewWriter: %v", err)
	}

	r, err := relay.New(
		benchPool,
		benchBrokers,
		relay.WithDefaultTopic(topic),
		relay.WithBatchSize(50),
		relay.WithWorkerCount(2),
		relay.WithPollInterval(2*time.Millisecond),
		relay.WithLogger(silentLogger),
	)
	if err != nil {
		b.Fatalf("relay.New: %v", err)
	}

	c, err := consumer.New(
		benchPool,
		benchBrokers,
		groupID,
		topic,
		consumer.WithLogger(silentLogger),
		consumer.WithIgnoreUnknownEvents(true),
	)
	if err != nil {
		b.Fatalf("consumer.New: %v", err)
	}

	var waiters sync.Map
	if err := c.Register("OrderPlaced", func(_ context.Context, _ pgx.Tx, evt event.Envelope) error {
		if chVal, ok := waiters.LoadAndDelete(evt.ID.String()); ok {
			close(chVal.(chan struct{}))
		}
		return nil
	}); err != nil {
		b.Fatalf("consumer.Register: %v", err)
	}

	runCtx, cancelRun := context.WithCancel(ctx)
	relayErrCh := make(chan error, 1)
	consumerErrCh := make(chan error, 1)
	go func() { relayErrCh <- r.Start(runCtx) }()
	go func() { consumerErrCh <- c.Start(runCtx) }()

	cleanupWorkers := func() {
		cancelRun()
		_ = c.Close()
		<-relayErrCh
		<-consumerErrCh
	}

	// Warm up 1 sentinel event so Kafka consumer group rebalance finishes before timing samples.
	if _, err := measureSingleEvent(ctx, writer, &waiters, 20*time.Second); err != nil {
		cleanupWorkers()
		b.Fatalf("warmup event failed: %v", err)
	}

	latencies := make([]time.Duration, 0, b.N)

	b.ResetTimer()
	b.StartTimer()
	benchStart := time.Now()

	for i := 0; i < b.N; i++ {
		d, err := measureSingleEvent(ctx, writer, &waiters, 15*time.Second)
		if err != nil {
			b.StopTimer()
			cleanupWorkers()
			b.Fatalf("sample %d failed: %v", i, err)
		}
		latencies = append(latencies, d)
	}

	totalElapsed := time.Since(benchStart)
	b.StopTimer()
	cleanupWorkers()

	if len(latencies) > 0 {
		sort.Slice(latencies, func(i, j int) bool { return latencies[i] < latencies[j] })
		p50 := percentileMs(latencies, 0.50)
		p95 := percentileMs(latencies, 0.95)
		p99 := percentileMs(latencies, 0.99)

		b.ReportMetric(p50, "p50_ms")
		b.ReportMetric(p95, "p95_ms")
		b.ReportMetric(p99, "p99_ms")
		if totalElapsed > 0 {
			b.ReportMetric(float64(len(latencies))/totalElapsed.Seconds(), "events/sec")
		}
	}
}

func measureSingleEvent(ctx context.Context, writer outbox.Writer, waiters *sync.Map, timeout time.Duration) (time.Duration, error) {
	evt := event.New("Order", uuid.NewString(), "OrderPlaced", []byte(`{"order_id":"bench-lat","amount":19.99}`))
	doneCh := make(chan struct{})
	waiters.Store(evt.ID.String(), doneCh)

	start := time.Now()
	if err := writer.WithTransaction(ctx, func(tx pgx.Tx) error {
		return writer.Enqueue(ctx, tx, evt)
	}); err != nil {
		waiters.Delete(evt.ID.String())
		return 0, fmt.Errorf("enqueue: %w", err)
	}

	timer := time.NewTimer(timeout)
	defer timer.Stop()

	select {
	case <-doneCh:
		return time.Since(start), nil
	case <-timer.C:
		waiters.Delete(evt.ID.String())
		return 0, fmt.Errorf("timed out waiting for consumer notification on event %s", evt.ID)
	case <-ctx.Done():
		waiters.Delete(evt.ID.String())
		return 0, ctx.Err()
	}
}

func percentileMs(sorted []time.Duration, q float64) float64 {
	if len(sorted) == 0 {
		return 0
	}
	idx := int(float64(len(sorted)-1) * q)
	if idx < 0 {
		idx = 0
	}
	if idx >= len(sorted) {
		idx = len(sorted) - 1
	}
	return float64(sorted[idx]) / float64(time.Millisecond)
}
