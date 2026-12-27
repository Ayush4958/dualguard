package consumer

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"io/fs"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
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

	WithTableName("custom.idempotency_keys")(&cfg)
	WithDedupWindow(48 * time.Hour)(&cfg)
	WithCleanSchedule(2*time.Minute, 500)(&cfg)
	WithTimeouts(3*time.Second, 4*time.Second, 15*time.Second)(&cfg)
	WithRetry(3, 50*time.Millisecond)(&cfg)
	WithIgnoreUnknownEvents(true)(&cfg)
	if err := cfg.Validate(); err != nil {
		t.Fatalf("expected valid custom config, got: %v", err)
	}

	// Invalid option overrides must be rejected by Validate instead of silently ignored.
	for _, tc := range []struct {
		name string
		opt  Option
	}{
		{"empty table opt", WithTableName("")},
		{"zero clean batch opt", WithCleanSchedule(time.Minute, 0)},
		{"zero query timeout opt", WithTimeouts(0, time.Second, time.Second)},
		{"zero commit timeout opt", WithTimeouts(time.Second, 0, time.Second)},
		{"zero handler timeout opt", WithTimeouts(time.Second, time.Second, 0)},
		{"invalid start offset", WithStartOffset(42)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := DefaultConfig()
			tc.opt(&c)
			if err := c.Validate(); err == nil {
				t.Fatalf("expected validation error for %s", tc.name)
			}
		})
	}

	invalidCases := []struct {
		name string
		edit func(*Config)
	}{
		{"empty table", func(c *Config) { c.TableName = " " }},
		{"triple-part table", func(c *Config) { c.TableName = "a.b.c" }},
		{"zero dedup window", func(c *Config) { c.DedupWindow = 0 }},
		{"zero clean interval", func(c *Config) { c.CleanInterval = 0 }},
		{"zero clean batch", func(c *Config) { c.CleanBatchSize = 0 }},
		{"zero query timeout", func(c *Config) { c.QueryTimeout = 0 }},
		{"zero commit timeout", func(c *Config) { c.CommitTimeout = 0 }},
		{"zero handler timeout", func(c *Config) { c.HandlerTimeout = 0 }},
		{"zero max retries", func(c *Config) { c.MaxRetries = 0 }},
		{"negative retry backoff", func(c *Config) { c.RetryBackoff = -1 * time.Millisecond }},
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

func TestNew_GuardChecks(t *testing.T) {
	if _, err := New(nil, []string{"localhost:9092"}, "grp", "topic"); err == nil {
		t.Fatal("expected nil pool error")
	}
	if _, err := NewDedupStore(nil); err == nil {
		t.Fatal("expected nil pool error from NewDedupStore")
	}
	store := &pgxDedupStore{queryTimeout: time.Second}
	if _, err := store.Claim(context.Background(), nil, "k", "h", time.Now()); err == nil {
		t.Fatal("expected nil tx error from Claim")
	}
}

type fakeTx struct {
	pgx.Tx
	committed   bool
	rolledBack  bool
	commitErr   error
	onCommit    []func()
	onRollback  []func()
}

func (f *fakeTx) Commit(_ context.Context) error {
	if f.commitErr != nil {
		return f.commitErr
	}
	f.committed = true
	for _, fn := range f.onCommit {
		fn()
	}
	return nil
}

func (f *fakeTx) Rollback(_ context.Context) error {
	if f.committed {
		return nil
	}
	f.rolledBack = true
	for _, fn := range f.onRollback {
		fn()
	}
	return nil
}

type fakeTxRunner struct {
	mu  sync.Mutex
	txs []*fakeTx
	err error
}

func (r *fakeTxRunner) Begin(_ context.Context) (pgx.Tx, error) {
	if r.err != nil {
		return nil, r.err
	}
	tx := &fakeTx{}
	r.mu.Lock()
	r.txs = append(r.txs, tx)
	r.mu.Unlock()
	return tx, nil
}

type fakeReader struct {
	mu           sync.Mutex
	msgs         []kafka.Message
	committed    []kafka.Message
	commitErr    error
	onCommitHook func()
	closed       bool
}

func (r *fakeReader) FetchMessage(ctx context.Context) (kafka.Message, error) {
	r.mu.Lock()
	if len(r.msgs) > 0 {
		msg := r.msgs[0]
		r.msgs = r.msgs[1:]
		r.mu.Unlock()
		return msg, nil
	}
	r.mu.Unlock()
	<-ctx.Done()
	return kafka.Message{}, ctx.Err()
}

func (r *fakeReader) CommitMessages(_ context.Context, msgs ...kafka.Message) error {
	if r.onCommitHook != nil {
		r.onCommitHook()
	}
	if r.commitErr != nil {
		return r.commitErr
	}
	r.mu.Lock()
	r.committed = append(r.committed, msgs...)
	r.mu.Unlock()
	return nil
}

func (r *fakeReader) Close() error {
	r.mu.Lock()
	r.closed = true
	r.mu.Unlock()
	return nil
}

type fakeDedupStore struct {
	mu      sync.Mutex
	seen    map[string]bool
	pending map[string]bool
	calls   int
	err     error
}

func (s *fakeDedupStore) Claim(_ context.Context, tx pgx.Tx, key, handlerName string, _ time.Time) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls++
	if s.err != nil {
		return false, s.err
	}
	if s.seen == nil {
		s.seen = make(map[string]bool)
	}
	if s.pending == nil {
		s.pending = make(map[string]bool)
	}
	composite := key + "|" + handlerName
	if s.seen[composite] || s.pending[composite] {
		return false, nil
	}
	s.pending[composite] = true

	if ftx, ok := tx.(*fakeTx); ok {
		ftx.onCommit = append(ftx.onCommit, func() {
			s.mu.Lock()
			delete(s.pending, composite)
			s.seen[composite] = true
			s.mu.Unlock()
		})
		ftx.onRollback = append(ftx.onRollback, func() {
			s.mu.Lock()
			delete(s.pending, composite)
			s.mu.Unlock()
		})
	} else {
		s.seen[composite] = true
	}
	return true, nil
}

func (s *fakeDedupStore) PruneExpired(_ context.Context, _ int) (int64, error) {
	return 0, nil
}

func marshalEnvelopeMsg(t *testing.T, env event.Envelope, offset int64) kafka.Message {
	t.Helper()
	b, err := json.Marshal(env)
	if err != nil {
		t.Fatalf("marshal envelope: %v", err)
	}
	return kafka.Message{
		Topic:     "order-events",
		Partition: 0,
		Offset:    offset,
		Key:       []byte(env.AggregateID),
		Value:     b,
	}
}

func TestProcessMessage_FirstDeliveryAndDuplicate(t *testing.T) {
	runner := &fakeTxRunner{}
	reader := &fakeReader{}
	store := &fakeDedupStore{}

	cfg := DefaultConfig()
	cfg.Logger = quietLogger()
	cfg.MaxRetries = 2
	cfg.RetryBackoff = 0

	c, err := newWithDeps(runner, reader, store, "shipping-svc", cfg)
	if err != nil {
		t.Fatalf("newWithDeps: %v", err)
	}

	var executions int
	if err := c.Register("OrderPlaced", func(_ context.Context, tx pgx.Tx, evt event.Envelope) error {
		if tx == nil {
			t.Fatal("expected non-nil tx passed to handler")
		}
		executions++
		return nil
	}); err != nil {
		t.Fatalf("Register: %v", err)
	}

	env := event.New("Order", "ord-1", "OrderPlaced", []byte(`{"id":"ord-1"}`))
	msg1 := marshalEnvelopeMsg(t, env, 1)
	msg2 := marshalEnvelopeMsg(t, env, 2) // Duplicate event ID

	if err := c.processMessage(context.Background(), msg1); err != nil {
		t.Fatalf("processMessage 1 failed: %v", err)
	}
	if err := c.processMessage(context.Background(), msg2); err != nil {
		t.Fatalf("processMessage 2 failed: %v", err)
	}

	if executions != 1 {
		t.Fatalf("expected handler execution count 1, got %d", executions)
	}
	if len(runner.txs) != 2 {
		t.Fatalf("expected 2 tx attempts, got %d", len(runner.txs))
	}
	if !runner.txs[0].committed || runner.txs[0].rolledBack {
		t.Fatalf("expected tx 0 committed and not rolled back: %+v", runner.txs[0])
	}
	if runner.txs[1].committed || !runner.txs[1].rolledBack {
		t.Fatalf("expected duplicate tx 1 rolled back and not committed: %+v", runner.txs[1])
	}
	if len(reader.committed) != 2 {
		t.Fatalf("expected both Kafka offsets committed (1 & 2), got %d", len(reader.committed))
	}
}

func TestProcessMessage_HandlerFailureRollsBackAndSkipsOffsetCommit(t *testing.T) {
	runner := &fakeTxRunner{}
	reader := &fakeReader{}
	store := &fakeDedupStore{}

	cfg := DefaultConfig()
	cfg.Logger = quietLogger()
	cfg.MaxRetries = 3
	cfg.RetryBackoff = 0

	c, err := newWithDeps(runner, reader, store, "shipping-svc", cfg)
	if err != nil {
		t.Fatalf("newWithDeps: %v", err)
	}

	handlerErr := errors.New("db constraint failure")
	var attempts int
	if err := c.Register("OrderPlaced", func(_ context.Context, _ pgx.Tx, _ event.Envelope) error {
		attempts++
		return handlerErr
	}); err != nil {
		t.Fatalf("Register: %v", err)
	}

	env := event.New("Order", "ord-fail", "OrderPlaced", []byte(`{"id":"ord-fail"}`))
	msg := marshalEnvelopeMsg(t, env, 10)

	err = c.processMessage(context.Background(), msg)
	if err == nil || !strings.Contains(err.Error(), "db constraint failure") {
		t.Fatalf("expected handler error after retries, got: %v", err)
	}
	if attempts != 3 {
		t.Fatalf("expected 3 retry attempts, got %d", attempts)
	}
	if len(reader.committed) != 0 {
		t.Fatalf("expected 0 committed Kafka offsets on failure, got %d", len(reader.committed))
	}
	for i, tx := range runner.txs {
		if tx.committed || !tx.rolledBack {
			t.Fatalf("tx %d should be rolled back and uncommitted: %+v", i, tx)
		}
	}
}

func TestProcessMessage_UnknownEventAndPoisonPill(t *testing.T) {
	t.Run("ignore unknown events commits offset", func(t *testing.T) {
		runner := &fakeTxRunner{}
		reader := &fakeReader{}
		store := &fakeDedupStore{}
		cfg := DefaultConfig()
		cfg.Logger = quietLogger()
		cfg.IgnoreUnknownEvents = true

		c, _ := newWithDeps(runner, reader, store, "grp", cfg)
		if err := c.Register("OrderPlaced", func(_ context.Context, _ pgx.Tx, _ event.Envelope) error { return nil }); err != nil {
		t.Fatalf("Register: %v", err)
	}

		msg := marshalEnvelopeMsg(t, event.New("Order", "o-1", "OrderCancelled", []byte(`{}`)), 1)
		if err := c.processMessage(context.Background(), msg); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if len(reader.committed) != 1 {
			t.Fatalf("expected ignored unknown event offset to commit, got %d", len(reader.committed))
		}
	})

	t.Run("poison pill sent to DeadLetterHandler commits offset", func(t *testing.T) {
		runner := &fakeTxRunner{}
		reader := &fakeReader{}
		store := &fakeDedupStore{}
		var dlqCalls int

		cfg := DefaultConfig()
		cfg.Logger = quietLogger()
		cfg.DeadLetterHandler = func(_ context.Context, _ kafka.Message, cause error) error {
			dlqCalls++
			if !strings.Contains(cause.Error(), "unmarshal envelope") {
				t.Fatalf("expected unmarshal cause, got: %v", cause)
			}
			return nil
		}

		c, _ := newWithDeps(runner, reader, store, "grp", cfg)
		if err := c.Register("OrderPlaced", func(_ context.Context, _ pgx.Tx, _ event.Envelope) error { return nil }); err != nil {
		t.Fatalf("Register: %v", err)
	}

		poison := kafka.Message{Topic: "order-events", Offset: 42, Value: []byte("{invalid-json")}
		if err := c.processMessage(context.Background(), poison); err != nil {
			t.Fatalf("expected DLQ to handle poison pill cleanly, got: %v", err)
		}
		if dlqCalls != 1 || len(reader.committed) != 1 {
			t.Fatalf("expected 1 DLQ call and 1 committed offset, got dlq=%d committed=%d", dlqCalls, len(reader.committed))
		}
	})

	t.Run("Start fails when no handlers registered", func(t *testing.T) {
		runner := &fakeTxRunner{}
		reader := &fakeReader{}
		store := &fakeDedupStore{}
		cfg := DefaultConfig()
		cfg.Logger = quietLogger()
		c, _ := newWithDeps(runner, reader, store, "grp", cfg)

		if err := c.Start(context.Background()); err == nil {
			t.Fatal("expected Start error with zero registered handlers")
		}
		if !reader.closed {
			t.Fatal("expected reader to close when Start aborts")
		}
	})
}

func TestStart_ProcessesQueueAndClosesCleanly(t *testing.T) {
	e1 := event.New("Order", "o-1", "OrderPlaced", []byte(`{"seq":1}`))
	e2 := event.New("Order", "o-2", "OrderPlaced", []byte(`{"seq":2}`))

	runner := &fakeTxRunner{}
	reader := &fakeReader{
		msgs: []kafka.Message{
			marshalEnvelopeMsg(t, e1, 0),
			marshalEnvelopeMsg(t, e1, 1), // duplicate
			marshalEnvelopeMsg(t, e2, 2),
		},
	}
	store := &fakeDedupStore{}

	cfg := DefaultConfig()
	cfg.Logger = quietLogger()
	cfg.CleanInterval = 50 * time.Millisecond

	c, err := newWithDeps(runner, reader, store, "grp-start", cfg)
	if err != nil {
		t.Fatalf("newWithDeps: %v", err)
	}

	var mu sync.Mutex
	var processed []uuid.UUID
	doneCh := make(chan struct{})

	if err := c.Register("OrderPlaced", func(_ context.Context, _ pgx.Tx, evt event.Envelope) error {
		mu.Lock()
		processed = append(processed, evt.ID)
		if len(processed) == 2 {
			close(doneCh)
		}
		mu.Unlock()
		return nil
	}); err != nil {
		t.Fatalf("Register: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	startErr := make(chan error, 1)
	go func() {
		startErr <- c.Start(ctx)
	}()

	select {
	case <-doneCh:
		// Give duplicate message #2 a moment to finish before canceling.
		time.Sleep(25 * time.Millisecond)
	case <-time.After(2 * time.Second):
		cancel()
		t.Fatal("timed out waiting for consumer to process messages")
	}
	cancel()

	if err := <-startErr; err != nil {
		t.Fatalf("Start returned error: %v", err)
	}
	if !reader.closed {
		t.Fatal("expected Kafka reader closed on shutdown")
	}
	if len(processed) != 2 {
		t.Fatalf("expected exactly 2 unique processed events, got %d", len(processed))
	}
}

func TestCloseBeforeStart_ReturnsCleanly(t *testing.T) {
	cfg := DefaultConfig()
	cfg.Logger = quietLogger()
	c, err := newBaseConsumer(&fakeTxRunner{}, &fakeDedupStore{}, "grp-lazy", cfg)
	if err != nil {
		t.Fatalf("newBaseConsumer: %v", err)
	}
	c.readerCfg = &kafka.ReaderConfig{
		Brokers: []string{"127.0.0.1:9092"},
		GroupID: "grp-lazy",
		Topic:   "orders.placed",
	}
	if err := c.Register("OrderPlaced", func(_ context.Context, _ pgx.Tx, _ event.Envelope) error {
		return nil
	}); err != nil {
		t.Fatalf("Register: %v", err)
	}

	if err := c.Close(); err != nil {
		t.Fatalf("Close before Start returned error: %v", err)
	}
	if err := c.Start(context.Background()); err != nil {
		t.Fatalf("Start after Close returned error: %v", err)
	}
}

type recordingConsumerObserver struct {
	mu        sync.Mutex
	processed int
	dedupHits int
	errTypes  []string
}

func (o *recordingConsumerObserver) OnProcessed(string, time.Duration) {
	o.mu.Lock()
	o.processed++
	o.mu.Unlock()
}

func (o *recordingConsumerObserver) OnDedupHit(string) {
	o.mu.Lock()
	o.dedupHits++
	o.mu.Unlock()
}

func (o *recordingConsumerObserver) OnError(eventType string) {
	o.mu.Lock()
	o.errTypes = append(o.errTypes, eventType)
	o.mu.Unlock()
}

func TestDuplicateRollsBackBeforeCommitOffset(t *testing.T) {
	runner := &fakeTxRunner{}
	reader := &fakeReader{}
	store := &fakeDedupStore{}
	cfg := DefaultConfig()
	cfg.Logger = quietLogger()

	c, err := newWithDeps(runner, reader, store, "grp-dup-rb", cfg)
	if err != nil {
		t.Fatalf("newWithDeps: %v", err)
	}
	if err := c.Register("OrderPlaced", func(_ context.Context, _ pgx.Tx, _ event.Envelope) error { return nil }); err != nil {
		t.Fatalf("Register: %v", err)
	}

	env := event.New("Order", "ord-1", "OrderPlaced", []byte(`{"id":"ord-1"}`))
	if err := c.processMessage(context.Background(), marshalEnvelopeMsg(t, env, 1)); err != nil {
		t.Fatalf("first delivery failed: %v", err)
	}

	var rolledBackBeforeCommit bool
	reader.onCommitHook = func() {
		runner.mu.Lock()
		defer runner.mu.Unlock()
		if len(runner.txs) == 2 && runner.txs[1].rolledBack {
			rolledBackBeforeCommit = true
		}
	}
	if err := c.processMessage(context.Background(), marshalEnvelopeMsg(t, env, 2)); err != nil {
		t.Fatalf("duplicate delivery failed: %v", err)
	}
	if !rolledBackBeforeCommit {
		t.Fatal("expected duplicate tx to roll back BEFORE CommitMessages RPC")
	}
}

func TestObserver_ReportsDecodeInvalidAndUnknownErrors(t *testing.T) {
	obs := &recordingConsumerObserver{}
	cfg := DefaultConfig()
	cfg.Logger = quietLogger()
	cfg.Observer = obs
	cfg.DeadLetterHandler = func(_ context.Context, _ kafka.Message, _ error) error { return nil }

	c, _ := newWithDeps(&fakeTxRunner{}, &fakeReader{}, &fakeDedupStore{}, "grp-obs", cfg)
	if err := c.Register("OrderPlaced", func(_ context.Context, _ pgx.Tx, _ event.Envelope) error { return nil }); err != nil {
		t.Fatalf("Register: %v", err)
	}

	_ = c.processMessage(context.Background(), kafka.Message{Value: []byte("{bad")})
	_ = c.processMessage(context.Background(), kafka.Message{Value: []byte(`{"id":"00000000-0000-0000-0000-000000000000","event_type":""}`)})
	_ = c.processMessage(context.Background(), marshalEnvelopeMsg(t, event.New("Order", "o-1", "OrderCancelled", []byte(`{}`)), 3))

	if len(obs.errTypes) != 3 || obs.errTypes[0] != "decode_error" || obs.errTypes[1] != "invalid_envelope" || obs.errTypes[2] != "OrderCancelled" {
		t.Fatalf("unexpected observer errors: %v", obs.errTypes)
	}
}

func TestRetryBackoffDelay_ExponentialAndCapped(t *testing.T) {
	base := 250 * time.Millisecond
	if got := retryBackoffDelay(0, base); got != 250*time.Millisecond {
		t.Fatalf("retry 0: got %v", got)
	}
	if got := retryBackoffDelay(1, base); got != 500*time.Millisecond {
		t.Fatalf("retry 1: got %v", got)
	}
	if got := retryBackoffDelay(2, base); got != 1000*time.Millisecond {
		t.Fatalf("retry 2: got %v", got)
	}
	if got := retryBackoffDelay(10, base); got != 5*time.Second {
		t.Fatalf("retry 10 cap: got %v", got)
	}
}

func TestStart_ReturnsNilOnDeadlineExceededDuringProcess(t *testing.T) {
	ctx, cancel := context.WithDeadline(context.Background(), time.Now().Add(40*time.Millisecond))
	defer cancel()

	env := event.New("Order", "o-dl", "OrderPlaced", []byte(`{}`))
	reader := &fakeReader{msgs: []kafka.Message{marshalEnvelopeMsg(t, env, 0)}}
	cfg := DefaultConfig()
	cfg.Logger = quietLogger()
	c, _ := newWithDeps(&fakeTxRunner{}, reader, &fakeDedupStore{}, "grp-dl", cfg)
	if err := c.Register("OrderPlaced", func(hCtx context.Context, _ pgx.Tx, _ event.Envelope) error {
		<-hCtx.Done()
		return hCtx.Err()
	}); err != nil {
		t.Fatalf("Register: %v", err)
	}

	if err := c.Start(ctx); err != nil {
		t.Fatalf("expected nil on DeadlineExceeded shutdown, got: %v", err)
	}
}

func TestRegister_RejectsInvalidInputs(t *testing.T) {
	c, err := newBaseConsumer(&fakeTxRunner{}, &fakeDedupStore{}, "grp-reg", DefaultConfig())
	if err != nil {
		t.Fatalf("newBaseConsumer: %v", err)
	}
	if err := c.Register("   ", func(_ context.Context, _ pgx.Tx, _ event.Envelope) error { return nil }); err == nil {
		t.Fatal("expected error for blank eventType")
	}
	if err := c.Register("OrderPlaced", nil); err == nil {
		t.Fatal("expected error for nil handler")
	}
}

func TestMigrations_AndEnsureSchemaGuards(t *testing.T) {
	entries, err := fs.ReadDir(Migrations, "migrations")
	if err != nil {
		t.Fatalf("read embedded consumer migrations dir: %v", err)
	}
	want := map[string]bool{
		"000001_create_idempotency_keys.up.sql":   false,
		"000001_create_idempotency_keys.down.sql": false,
	}
	for _, e := range entries {
		if _, ok := want[e.Name()]; ok {
			want[e.Name()] = true
		}
	}
	for name, found := range want {
		if !found {
			t.Fatalf("missing embedded consumer migration file %q", name)
		}
	}

	ctx := context.Background()
	if err := EnsureSchema(ctx, nil); err == nil || !strings.Contains(err.Error(), "pool is nil") {
		t.Fatalf("expected nil pool error, got: %v", err)
	}
	nonNilPool := &pgxpool.Pool{}
	if err := EnsureSchema(ctx, nonNilPool, WithTableName("a.b.c")); err == nil || !strings.Contains(err.Error(), "invalid table name") {
		t.Fatalf("expected invalid table name error, got: %v", err)
	}
	if err := EnsureSchema(ctx, nonNilPool, WithDedupWindow(0)); err == nil || !strings.Contains(err.Error(), "dedup window") {
		t.Fatalf("expected validation error, got: %v", err)
	}

	longIdx := consumerIndexName("custom_very_long_service_specific_idempotency_keys_table_exceeding_limit")
	if len(longIdx) > 63 {
		t.Fatalf("expected bounded Postgres index <= 63 bytes, got %d (%q)", len(longIdx), longIdx)
	}
}
