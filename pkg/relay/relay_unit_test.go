package relay

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/segmentio/kafka-go"

	"github.com/Ayush4958/dualguard/pkg/event"
)

func quietLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

func TestConfigAndOptions_Validation(t *testing.T) {
	cfg := DefaultConfig()
	if err := cfg.Validate(); err != nil {
		t.Fatalf("expected valid default config, got: %v", err)
	}

	// Custom overrides
	WithTableName("custom.outbox")(&cfg)
	WithDefaultTopic("payments")(&cfg)
	WithBatchSize(25)(&cfg)
	WithWorkerCount(8)(&cfg)
	WithPollInterval(50 * time.Millisecond)(&cfg)
	WithQueryTimeout(2 * time.Second)(&cfg)
	WithPublishTimeout(4 * time.Second)(&cfg)
	WithClaimTimeout(15 * time.Second)(&cfg)
	WithMaxRetries(5)(&cfg)
	WithBackoff(100*time.Millisecond, 5*time.Second)(&cfg)
	WithRetention(12*time.Hour, 30*time.Second, 500)(&cfg)
	if err := cfg.Validate(); err != nil {
		t.Fatalf("expected valid customized config, got: %v", err)
	}
	if got := cfg.ResolveTopic(event.Envelope{}); got != "payments" {
		t.Fatalf("expected topic 'payments', got %q", got)
	}

	// Invalid cases via options (must NOT be silently ignored).
	optionInvalidCases := []struct {
		name string
		opt  Option
	}{
		{"empty table opt", WithTableName("")},
		{"empty default topic opt", WithDefaultTopic("")},
		{"zero clean batch opt", WithRetention(time.Hour, time.Minute, 0)},
	}
	for _, tc := range optionInvalidCases {
		t.Run(tc.name, func(t *testing.T) {
			c := DefaultConfig()
			tc.opt(&c)
			if err := c.Validate(); err == nil {
				t.Fatalf("expected validation error for %s", tc.name)
			}
		})
	}

	// Nil overrides clear/revert rather than silently retaining old values.
	WithTopicResolver(func(event.Envelope) string { return "custom" })(&cfg)
	WithTopicResolver(nil)(&cfg)
	if cfg.TopicResolver != nil {
		t.Fatal("expected WithTopicResolver(nil) to clear resolver")
	}
	WithObserver(&recordingObserver{})(&cfg)
	WithObserver(nil)(&cfg)
	if cfg.Observer != nil {
		t.Fatal("expected WithObserver(nil) to clear observer")
	}
	WithLogger(quietLogger())(&cfg)
	WithLogger(nil)(&cfg)
	if cfg.Logger != nil {
		t.Fatal("expected WithLogger(nil) to clear logger before Validate")
	}
	if err := cfg.Validate(); err != nil {
		t.Fatalf("expected Validate to refill default logger: %v", err)
	}
	if cfg.Logger == nil {
		t.Fatal("expected Validate to set default logger")
	}

	// Invalid cases
	invalidCases := []struct {
		name string
		edit func(*Config)
	}{
		{"empty table", func(c *Config) { c.TableName = " " }},
		{"triple-part table", func(c *Config) { c.TableName = "a.b.c" }},
		{"empty topic", func(c *Config) { c.DefaultTopic = "" }},
		{"zero batch size", func(c *Config) { c.BatchSize = 0 }},
		{"zero workers", func(c *Config) { c.WorkerCount = 0 }},
		{"invalid backoff bounds", func(c *Config) { c.BaseBackoff = 10 * time.Second; c.MaxBackoff = 5 * time.Second }},
		{"zero max retries", func(c *Config) { c.MaxRetries = 0 }},
	}

	for _, tc := range invalidCases {
		t.Run(tc.name, func(t *testing.T) {
			c := DefaultConfig()
			tc.edit(&c)
			if err := c.Validate(); err == nil {
				t.Fatalf("expected validation error for %s", tc.name)
			}
		})
	}
}

func TestComputeBackoff(t *testing.T) {
	base := 500 * time.Millisecond
	max := 4 * time.Second

	noJitter := func(time.Duration) time.Duration { return 0 }
	want := []time.Duration{
		500 * time.Millisecond,
		1000 * time.Millisecond,
		2000 * time.Millisecond,
		4000 * time.Millisecond,
		4000 * time.Millisecond,
	}
	for attempt, expected := range want {
		if got := ComputeBackoff(attempt, base, max, noJitter); got != expected {
			t.Fatalf("attempt %d: got %v, want %v", attempt, got, expected)
		}
	}

	// Huge retryCount should never overflow and must stay capped at max.
	if got := ComputeBackoff(100, base, max, defaultJitter); got < base || got > max {
		t.Fatalf("overflowed backoff out of bounds [%v, %v]: %v", base, max, got)
	}
}

type fakeKafkaWriter struct {
	mu       sync.Mutex
	messages []kafka.Message
	err      error
	closed   bool
}

func (f *fakeKafkaWriter) WriteMessages(_ context.Context, msgs ...kafka.Message) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.messages = append(f.messages, msgs...)
	return f.err
}

func (f *fakeKafkaWriter) Close() error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.closed = true
	return nil
}

func TestKafkaPublisher_PartialBatchErrorsAndMessageMapping(t *testing.T) {
	r1 := OutboxRecord{Envelope: event.New("Order", "agg-1", "OrderPlaced", []byte(`{"n":1}`)).WithHeader("traceparent", "00-aaa-bbb-01")}
	r2 := OutboxRecord{Envelope: event.New("Order", "agg-2", "OrderPlaced", []byte(`{"n":2}`))}
	r3 := OutboxRecord{Envelope: event.New("Order", "agg-3", "OrderPlaced", []byte(`{"n":3}`))}

	partialErr := errors.New("partition leader not available")
	fk := &fakeKafkaWriter{
		err: kafka.WriteErrors{nil, partialErr, nil},
	}

	pub := newKafkaPublisherWithWriter(fk, func(env event.Envelope) string {
		return "custom-" + env.AggregateType
	}, 2*time.Second)

	results, err := pub.PublishBatch(context.Background(), []OutboxRecord{r1, r2, r3})
	if err == nil {
		t.Fatal("expected partial WriteErrors error, got nil")
	}
	if len(results) != 3 {
		t.Fatalf("expected 3 results, got %d", len(results))
	}
	if results[0].Err != nil || results[2].Err != nil {
		t.Fatalf("expected r1 and r3 to succeed, got errs: %v, %v", results[0].Err, results[2].Err)
	}
	if !errors.Is(results[1].Err, partialErr) {
		t.Fatalf("expected r2 to fail with partialErr, got: %v", results[1].Err)
	}

	// Verify message serialization, topic resolution, partition key, and headers.
	if len(fk.messages) != 3 {
		t.Fatalf("expected 3 kafka messages, got %d", len(fk.messages))
	}
	msg := fk.messages[0]
	if msg.Topic != "custom-Order" {
		t.Fatalf("unexpected topic: %q", msg.Topic)
	}
	if string(msg.Key) != "agg-1" {
		t.Fatalf("expected partition key agg-1, got %q", msg.Key)
	}
	if !strings.Contains(string(msg.Value), `"payload":{"n":1}`) {
		t.Fatalf("expected human-readable raw JSON payload in Kafka message, got: %s", string(msg.Value))
	}
	var decoded event.Envelope
	if err := json.Unmarshal(msg.Value, &decoded); err != nil {
		t.Fatalf("failed to unmarshal kafka message value: %v", err)
	}
	if decoded.ID != r1.Envelope.ID {
		t.Fatalf("envelope ID mismatch: got %s, want %s", decoded.ID, r1.Envelope.ID)
	}

	headerMap := make(map[string]string)
	for _, h := range msg.Headers {
		headerMap[h.Key] = string(h.Value)
	}
	if headerMap["traceparent"] != "00-aaa-bbb-01" || headerMap["x-event-id"] != r1.Envelope.ID.String() {
		t.Fatalf("unexpected kafka headers: %v", headerMap)
	}

	if err := pub.Close(); err != nil {
		t.Fatalf("close failed: %v", err)
	}
	if !fk.closed {
		t.Fatal("expected underlying writer Close() to be called")
	}
}

func TestKafkaPublisher_HeaderDedupAndEmptyTopic(t *testing.T) {
	r1 := OutboxRecord{
		Envelope: event.New("Order", "agg-1", "OrderPlaced", []byte(`{"n":1}`)).
			WithHeader("x-event-id", "spoofed").
			WithHeader("X-Event-Type", "SpoofedType").
			WithHeader("custom", "ok"),
	}
	r2 := OutboxRecord{Envelope: event.New("Order", "agg-2", "OrderPlaced", []byte(`{"n":2}`))}

	fk := &fakeKafkaWriter{}
	pub := newKafkaPublisherWithWriter(fk, func(env event.Envelope) string {
		if env.AggregateID == "agg-2" {
			return "   "
		}
		return "orders"
	}, 2*time.Second)

	results, err := pub.PublishBatch(context.Background(), []OutboxRecord{r1, r2})
	if err != nil {
		t.Fatalf("expected r1 publish to succeed despite r2 empty topic, got: %v", err)
	}
	if results[0].Err != nil {
		t.Fatalf("expected r1 nil err, got: %v", results[0].Err)
	}
	if results[1].Err == nil {
		t.Fatal("expected r2 error for empty resolved topic")
	}
	if len(fk.messages) != 1 {
		t.Fatalf("expected 1 kafka message, got %d", len(fk.messages))
	}
	var idCount, typeCount int
	for _, h := range fk.messages[0].Headers {
		if h.Key == "x-event-id" {
			idCount++
			if string(h.Value) != r1.Envelope.ID.String() {
				t.Fatalf("spoofed x-event-id leaked: %q", h.Value)
			}
		}
		if h.Key == "x-event-type" || h.Key == "X-Event-Type" {
			typeCount++
		}
	}
	if idCount != 1 || typeCount != 1 {
		t.Fatalf("expected deduplicated reserved headers (id=%d type=%d): %+v", idCount, typeCount, fk.messages[0].Headers)
	}
}

func TestIntervalMicros(t *testing.T) {
	if got := intervalMicros(0); got != 0 {
		t.Fatalf("expected 0, got %d", got)
	}
	if got := intervalMicros(500 * time.Microsecond); got != 500 {
		t.Fatalf("expected 500us, got %d", got)
	}
	if got := intervalMicros(100 * time.Nanosecond); got != 1 {
		t.Fatalf("expected positive sub-us rounded up to 1us, got %d", got)
	}
}

type recordingObserver struct {
	mu            sync.Mutex
	published     int
	failed        int
	batchCalls    int
	lastBatchPub  int
	lastBatchFail int
	reclaimed     int64
}

func (o *recordingObserver) OnPublishBatch(_ time.Duration, pub, fail int) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.batchCalls++
	o.lastBatchPub = pub
	o.lastBatchFail = fail
}

func (o *recordingObserver) OnEventPublished(string) {
	o.mu.Lock()
	o.published++
	o.mu.Unlock()
}

func (o *recordingObserver) OnEventFailed(string) {
	o.mu.Lock()
	o.failed++
	o.mu.Unlock()
}

func (o *recordingObserver) OnStaleReclaim(n int64) {
	o.mu.Lock()
	o.reclaimed += n
	o.mu.Unlock()
}

type mockPoller struct {
	mu        sync.Mutex
	batches   [][]OutboxRecord
	reclaims  []int64
	reclaimAt int
}

func (m *mockPoller) ClaimBatch(_ context.Context, _ int) ([]OutboxRecord, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if len(m.batches) == 0 {
		return nil, nil
	}
	next := m.batches[0]
	m.batches = m.batches[1:]
	return next, nil
}

func (m *mockPoller) ReclaimStale(_ context.Context, _ time.Duration, _ int) (int64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.reclaimAt >= len(m.reclaims) {
		return 0, nil
	}
	n := m.reclaims[m.reclaimAt]
	m.reclaimAt++
	return n, nil
}

type mockPublisher struct {
	fn     func(ctx context.Context, records []OutboxRecord) ([]PublishResult, error)
	closed atomic.Bool
}

func (m *mockPublisher) PublishBatch(ctx context.Context, records []OutboxRecord) ([]PublishResult, error) {
	return m.fn(ctx, records)
}

func (m *mockPublisher) Close() error {
	m.closed.Store(true)
	return nil
}

type mockMarker struct {
	mu          sync.Mutex
	published   []ClaimRef
	released    []ClaimRef
	failed      []FailureUpdate
	publishErr  error
	failErr     error
	releaseErr  error
	markCh      chan struct{}
}

func (m *mockMarker) MarkPublished(_ context.Context, claims []ClaimRef) error {
	m.mu.Lock()
	err := m.publishErr
	if err == nil {
		m.published = append(m.published, claims...)
	}
	m.mu.Unlock()
	if m.markCh != nil {
		select {
		case m.markCh <- struct{}{}:
		default:
		}
	}
	return err
}

func (m *mockMarker) ReleaseClaims(_ context.Context, claims []ClaimRef) error {
	m.mu.Lock()
	err := m.releaseErr
	if err == nil {
		m.released = append(m.released, claims...)
	}
	m.mu.Unlock()
	if m.markCh != nil {
		select {
		case m.markCh <- struct{}{}:
		default:
		}
	}
	return err
}

func (m *mockMarker) MarkFailed(_ context.Context, failures []FailureUpdate) error {
	m.mu.Lock()
	err := m.failErr
	if err == nil {
		m.failed = append(m.failed, failures...)
	}
	m.mu.Unlock()
	if m.markCh != nil {
		select {
		case m.markCh <- struct{}{}:
		default:
		}
	}
	return err
}

func TestRelay_PartialFailureAndGracefulShutdown(t *testing.T) {
	tok := uuid.Must(uuid.NewV7())
	e1 := OutboxRecord{Envelope: event.New("Order", "o-1", "OrderPlaced", []byte(`{"id":1}`)), RetryCount: 0, ClaimToken: tok}
	e2 := OutboxRecord{Envelope: event.New("Order", "o-2", "OrderPlaced", []byte(`{"id":2}`)), RetryCount: 2, ClaimToken: tok}
	e3 := OutboxRecord{Envelope: event.New("Order", "o-3", "OrderPlaced", []byte(`{"id":3}`)), RetryCount: 0, ClaimToken: tok}

	poller := &mockPoller{batches: [][]OutboxRecord{{e1, e2, e3}}}
	marker := &mockMarker{markCh: make(chan struct{}, 4)}

	pubErr := errors.New("temporary broker glitch")
	pub := &mockPublisher{
		fn: func(_ context.Context, records []OutboxRecord) ([]PublishResult, error) {
			return []PublishResult{
				{EventID: records[0].Envelope.ID, Err: nil},
				{EventID: records[1].Envelope.ID, Err: pubErr},
				{EventID: records[2].Envelope.ID, Err: nil},
			}, pubErr
		},
	}

	cfg := DefaultConfig()
	cfg.WorkerCount = 1
	cfg.BatchSize = 10
	cfg.PollInterval = 10 * time.Millisecond
	cfg.ClaimTimeout = 50 * time.Millisecond
	cfg.Logger = quietLogger()

	r, err := NewWithDeps(poller, pub, marker, nil, cfg)
	if err != nil {
		t.Fatalf("NewWithDeps failed: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- r.Start(ctx)
	}()

	// Wait until both MarkPublished and MarkFailed complete, then cancel.
	for i := 0; i < 2; i++ {
		select {
		case <-marker.markCh:
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for marker updates")
		}
	}
	cancel()

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Relay.Start returned error: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for graceful shutdown")
	}

	if !pub.closed.Load() {
		t.Fatal("expected publisher.Close() on shutdown")
	}

	marker.mu.Lock()
	defer marker.mu.Unlock()
	if len(marker.published) != 2 || marker.published[0].EventID != e1.Envelope.ID || marker.published[1].EventID != e3.Envelope.ID {
		t.Fatalf("unexpected published claims: %+v", marker.published)
	}
	if len(marker.failed) != 1 || marker.failed[0].EventID != e2.Envelope.ID || marker.failed[0].RetryCount != 2 || marker.failed[0].ClaimToken != tok {
		t.Fatalf("unexpected failed updates: %+v", marker.failed)
	}
	if len(marker.released) != 0 {
		t.Fatalf("unexpected released claims: %+v", marker.released)
	}
}

func TestRelay_ShutdownCancelReleasesWithoutBurningRetries(t *testing.T) {
	tok := uuid.Must(uuid.NewV7())
	e1 := OutboxRecord{Envelope: event.New("Order", "o-1", "OrderPlaced", []byte(`{"id":1}`)), RetryCount: 9, ClaimToken: tok}
	e2 := OutboxRecord{Envelope: event.New("Order", "o-2", "OrderPlaced", []byte(`{"id":2}`)), RetryCount: 9, ClaimToken: tok}

	poller := &mockPoller{batches: [][]OutboxRecord{{e1, e2}}}
	marker := &mockMarker{markCh: make(chan struct{}, 4)}
	inPublish := make(chan struct{})

	ctx, cancel := context.WithCancel(context.Background())
	pub := &mockPublisher{
		fn: func(pubCtx context.Context, records []OutboxRecord) ([]PublishResult, error) {
			close(inPublish)
			<-pubCtx.Done()
			return []PublishResult{
				{EventID: records[0].Envelope.ID, Err: nil},
				{EventID: records[1].Envelope.ID, Err: pubCtx.Err()},
			}, pubCtx.Err()
		},
	}

	cfg := DefaultConfig()
	cfg.WorkerCount = 1
	cfg.BatchSize = 10
	cfg.MaxRetries = 10
	cfg.PollInterval = 10 * time.Millisecond
	cfg.ClaimTimeout = 50 * time.Millisecond
	cfg.Logger = quietLogger()

	r, err := NewWithDeps(poller, pub, marker, nil, cfg)
	if err != nil {
		t.Fatalf("NewWithDeps failed: %v", err)
	}

	done := make(chan error, 1)
	go func() { done <- r.Start(ctx) }()

	<-inPublish
	cancel()

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Start failed: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for shutdown")
	}

	marker.mu.Lock()
	defer marker.mu.Unlock()
	if len(marker.published) != 1 || marker.published[0].EventID != e1.Envelope.ID {
		t.Fatalf("expected e1 marked published, got %+v", marker.published)
	}
	if len(marker.released) != 1 || marker.released[0].EventID != e2.Envelope.ID || marker.released[0].ClaimToken != tok {
		t.Fatalf("expected e2 released without penalty, got %+v", marker.released)
	}
	if len(marker.failed) != 0 {
		t.Fatalf("expected 0 MarkFailed calls on graceful shutdown cancel, got %+v", marker.failed)
	}
}

func TestRelay_ObserverWaitsForMarkerAndSignalsBackoffOnMarkError(t *testing.T) {
	tok := uuid.Must(uuid.NewV7())
	e1 := OutboxRecord{Envelope: event.New("Order", "o-1", "OrderPlaced", []byte(`{"id":1}`)), ClaimToken: tok}
	poller := &mockPoller{batches: [][]OutboxRecord{{e1}}}
	marker := &mockMarker{publishErr: errors.New("db write failed")}
	obs := &recordingObserver{}

	pub := &mockPublisher{
		fn: func(_ context.Context, records []OutboxRecord) ([]PublishResult, error) {
			return []PublishResult{{EventID: records[0].Envelope.ID, Err: nil}}, nil
		},
	}

	cfg := DefaultConfig()
	cfg.BatchSize = 1
	cfg.WorkerCount = 1
	cfg.Observer = obs
	cfg.Logger = quietLogger()

	r, err := NewWithDeps(poller, pub, marker, nil, cfg)
	if err != nil {
		t.Fatalf("NewWithDeps: %v", err)
	}

	fullBatch, hadFailure := r.processOnce(context.Background(), 1)
	if !fullBatch || !hadFailure {
		t.Fatalf("expected fullBatch=true hadFailure=true on MarkPublished failure, got %v %v", fullBatch, hadFailure)
	}
	if obs.published != 0 || obs.lastBatchPub != 0 {
		t.Fatalf("expected observer published count 0 when MarkPublished failed, got %d (batch=%d)", obs.published, obs.lastBatchPub)
	}
}

func TestRelay_ReclaimAllStaleDrainsPastBatchSize(t *testing.T) {
	poller := &mockPoller{reclaims: []int64{10, 10, 3}}
	cfg := DefaultConfig()
	cfg.BatchSize = 10
	cfg.Logger = quietLogger()

	r := &Relay{poller: poller, cfg: cfg}
	if got := r.reclaimAllStale(context.Background()); got != 23 {
		t.Fatalf("expected 23 reclaimed rows across 3 batches, got %d", got)
	}
}
