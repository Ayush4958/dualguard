package consumer

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/segmentio/kafka-go"

	"github.com/Ayush4958/dualguard/pkg/event"
)

// Consumer runs a Kafka consumer group loop with PostgreSQL-backed transactional
// deduplication, ensuring each registered handler runs at most once per event ID.
type Consumer struct {
	runner     txRunner
	readerCfg  *kafka.ReaderConfig
	brokers    []string
	topic      string
	reader     messageReader
	store      DedupStore
	serializer event.Serializer
	groupID    string
	cfg        Config

	mu       sync.RWMutex
	handlers map[string]HandlerFunc
	closed   bool

	consecutiveCommitErrs atomic.Int64

	closeOnce sync.Once
	closeErr  error
}

type txRunner interface {
	Begin(ctx context.Context) (pgx.Tx, error)
}

type messageReader interface {
	FetchMessage(ctx context.Context) (kafka.Message, error)
	CommitMessages(ctx context.Context, msgs ...kafka.Message) error
	Close() error
}

// New constructs a production Idempotent Consumer backed by PostgreSQL and Kafka.
// CommitInterval is explicitly disabled (0) so Kafka offsets are never auto-committed
// before the local database transaction commits.
func New(pool *pgxpool.Pool, brokers []string, groupID, topic string, opts ...Option) (*Consumer, error) {
	if pool == nil {
		return nil, fmt.Errorf("consumer: connection pool is nil")
	}
	if len(brokers) == 0 {
		return nil, fmt.Errorf("consumer: kafka brokers list is empty")
	}
	if strings.TrimSpace(groupID) == "" {
		return nil, fmt.Errorf("consumer: group ID is empty")
	}
	if strings.TrimSpace(topic) == "" {
		return nil, fmt.Errorf("consumer: topic is empty")
	}

	cfg := DefaultConfig()
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	if err := cfg.Validate(); err != nil {
		return nil, err
	}

	store, err := newPGXDedupStore(pool, cfg)
	if err != nil {
		return nil, err
	}

	readerCfg := kafka.ReaderConfig{
		Brokers:                append([]string(nil), brokers...),
		GroupID:                groupID,
		Topic:                  topic,
		StartOffset:            cfg.StartOffset,
		CommitInterval:         0, // Synchronous post-DB-commit offset tracking only.
		Dialer:                 cfg.Dialer,
		MinBytes:               1,
		MaxBytes:               10e6,
		MaxWait:                500 * time.Millisecond,
		WatchPartitionChanges:  true,
		PartitionWatchInterval: 2 * time.Second,
	}

	c, err := newBaseConsumer(pool, store, groupID, cfg)
	if err != nil {
		return nil, err
	}
	c.readerCfg = &readerCfg
	c.brokers = readerCfg.Brokers
	c.topic = topic
	return c, nil
}

func newWithDeps(runner txRunner, reader messageReader, store DedupStore, groupID string, cfg Config) (*Consumer, error) {
	if reader == nil {
		return nil, fmt.Errorf("consumer: message reader is nil")
	}
	c, err := newBaseConsumer(runner, store, groupID, cfg)
	if err != nil {
		return nil, err
	}
	c.reader = reader
	return c, nil
}

func newBaseConsumer(runner txRunner, store DedupStore, groupID string, cfg Config) (*Consumer, error) {
	if runner == nil {
		return nil, fmt.Errorf("consumer: tx runner is nil")
	}
	if store == nil {
		return nil, fmt.Errorf("consumer: dedup store is nil")
	}
	if strings.TrimSpace(groupID) == "" {
		return nil, fmt.Errorf("consumer: group ID is empty")
	}
	if err := cfg.Validate(); err != nil {
		return nil, err
	}

	serializer := cfg.Serializer
	if serializer == nil {
		serializer = event.JSONSerializer{}
	}
	return &Consumer{
		runner:     runner,
		store:      store,
		serializer: serializer,
		groupID:    groupID,
		cfg:        cfg,
		handlers:   make(map[string]HandlerFunc),
	}, nil
}

// Register binds eventType to handler. Call before Start.
// Returns an error if eventType is blank or handler is nil.
func (c *Consumer) Register(eventType string, handler HandlerFunc) error {
	if strings.TrimSpace(eventType) == "" {
		return fmt.Errorf("consumer: eventType must not be empty")
	}
	if handler == nil {
		return fmt.Errorf("consumer: handler must not be nil")
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	c.handlers[eventType] = handler
	return nil
}

// Start runs the consumer loop and background TTL pruning worker until ctx is
// canceled or a fatal non-recoverable error occurs. Always closes the reader on exit.
func (c *Consumer) Start(ctx context.Context) error {
	c.mu.RLock()
	handlerCount := len(c.handlers)
	c.mu.RUnlock()
	if handlerCount == 0 {
		_ = c.Close()
		return fmt.Errorf("consumer: no event handlers registered")
	}

	reader, err := c.acquireReader(ctx)
	if err != nil {
		_ = c.Close()
		return err
	}
	if reader == nil {
		return nil
	}

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		c.runPruner(ctx)
	}()

	defer func() {
		_ = c.Close()
		wg.Wait()
	}()

	for {
		if ctx.Err() != nil {
			return nil
		}

		msg, err := reader.FetchMessage(ctx)
		if err != nil {
			if ctx.Err() != nil || errors.Is(err, context.Canceled) {
				return nil
			}
			// Unit tests inject fake readers directly (readerCfg == nil) and expect io.EOF to end the loop.
			// Real Kafka readers (readerCfg != nil) must survive transient broker restarts or TCP resets.
			if c.readerCfg == nil {
				if errors.Is(err, io.EOF) {
					return nil
				}
				return fmt.Errorf("consumer: fetch kafka message: %w", err)
			}

			c.cfg.Logger.Warn("kafka fetch failed, reconnecting consumer reader", "error", err)
			backoff := c.cfg.RetryBackoff
			if backoff <= 0 {
				backoff = 250 * time.Millisecond
			}
			if !sleepWithContext(ctx, backoff) {
				return nil
			}
			recreated, recErr := c.resetReader(ctx)
			if recErr != nil {
				return recErr
			}
			if recreated == nil {
				return nil
			}
			reader = recreated
			continue
		}

		if err := c.processMessage(ctx, msg); err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return err
		}
	}
}

func (c *Consumer) acquireReader(ctx context.Context) (messageReader, error) {
	c.mu.RLock()
	existing := c.reader
	closed := c.closed
	cfg := c.readerCfg
	c.mu.RUnlock()
	if closed {
		return nil, nil
	}
	if existing != nil {
		return existing, nil
	}
	if cfg == nil {
		return nil, fmt.Errorf("consumer: message reader is nil")
	}

	waitForTopicPartitions(ctx, c.brokers, c.topic, cfg.Dialer, c.cfg.Logger)
	if ctx.Err() != nil {
		return nil, nil
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return nil, nil
	}
	if c.reader == nil {
		c.reader = kafka.NewReader(*cfg)
	}
	return c.reader, nil
}

func (c *Consumer) currentReader() messageReader {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.reader
}

func (c *Consumer) resetReader(ctx context.Context) (messageReader, error) {
	c.mu.Lock()
	if c.closed || ctx.Err() != nil {
		c.mu.Unlock()
		return nil, nil
	}
	old := c.reader
	c.reader = nil
	c.mu.Unlock()

	if old != nil {
		_ = old.Close()
	}
	return c.acquireReader(ctx)
}

// Close closes the underlying Kafka reader idempotently.
func (c *Consumer) Close() error {
	c.closeOnce.Do(func() {
		c.mu.Lock()
		c.closed = true
		r := c.reader
		c.mu.Unlock()
		if r != nil {
			c.closeErr = r.Close()
		}
	})
	return c.closeErr
}

func (c *Consumer) lookupHandler(eventType string) (HandlerFunc, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	h, ok := c.handlers[eventType]
	return h, ok
}

func (c *Consumer) processMessage(ctx context.Context, msg kafka.Message) error {
	var env event.Envelope
	if err := c.serializer.Unmarshal(msg.Value, &env); err != nil {
		c.observer().OnError("decode_error")
		return c.handleFailure(ctx, msg, fmt.Errorf("unmarshal envelope: %w", err))
	}
	if env.ID == uuid.Nil || strings.TrimSpace(env.EventType) == "" {
		c.observer().OnError("invalid_envelope")
		return c.handleFailure(ctx, msg, fmt.Errorf("invalid envelope metadata (id=%s, event_type=%q)", env.ID, env.EventType))
	}

	handler, ok := c.lookupHandler(env.EventType)
	if !ok {
		if c.cfg.IgnoreUnknownEvents {
			c.cfg.Logger.Debug("ignoring unregistered event type",
				"event_id", env.ID.String(),
				"event_type", env.EventType,
			)
			return c.commitOffset(ctx, msg)
		}
		c.observer().OnError(env.EventType)
		return c.handleFailure(ctx, msg, fmt.Errorf("no handler registered for event type %q", env.EventType))
	}

	ctx, span := startProcessSpan(ctx, msg, env, c.groupID)
	defer span.End()

	var lastErr error
	for attempt := 0; attempt < c.cfg.MaxRetries; attempt++ {
		if attempt > 0 && c.cfg.RetryBackoff > 0 {
			if !sleepWithContext(ctx, retryBackoffDelay(attempt-1, c.cfg.RetryBackoff)) {
				return ctx.Err()
			}
		}

		duplicate, err := c.executeInTransaction(ctx, env, handler)
		if err == nil {
			if duplicate {
				c.observer().OnDedupHit(env.EventType)
			} else {
				var latency time.Duration
				if !env.CreatedAt.IsZero() {
					// Uses producer/consumer wall clocks; clamped for cross-host skew.
					latency = time.Since(env.CreatedAt)
					if latency < 0 {
						latency = 0
					}
				}
				c.observer().OnProcessed(env.EventType, latency)
			}
			// Commit Kafka offset only AFTER the DB transaction has committed or rolled back
			// so pool connections are never held open during Kafka RPCs.
			return c.commitOffset(ctx, msg)
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}

		lastErr = err
		c.cfg.Logger.Warn("event processing failed, will retry",
			"event_id", env.ID.String(),
			"event_type", env.EventType,
			"attempt", attempt+1,
			"max_retries", c.cfg.MaxRetries,
			"error", err,
		)
	}

	c.observer().OnError(env.EventType)
	recordSpanError(span, lastErr)
	return c.handleFailure(ctx, msg, lastErr)
}

func retryBackoffDelay(retryIdx int, base time.Duration) time.Duration {
	if base <= 0 {
		return 0
	}
	maxDelay := 5 * time.Second
	if base > maxDelay {
		maxDelay = base
	}
	delay := base
	for i := 0; i < retryIdx; i++ {
		if delay >= maxDelay/2 {
			return maxDelay
		}
		delay *= 2
	}
	return delay
}

func (c *Consumer) executeInTransaction(ctx context.Context, env event.Envelope, handler HandlerFunc) (duplicate bool, err error) {
	beginCtx, beginCancel := context.WithTimeout(ctx, c.cfg.QueryTimeout)
	tx, err := c.runner.Begin(beginCtx)
	beginCancel()
	if err != nil {
		return false, fmt.Errorf("consumer: begin tx: %w", err)
	}

	committed := false
	defer func() {
		if committed {
			return
		}
		rollbackCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), c.cfg.QueryTimeout)
		defer cancel()
		_ = tx.Rollback(rollbackCtx)
	}()

	handlerName := c.groupID + ":" + env.EventType
	expiresAt := time.Now().UTC().Add(c.cfg.DedupWindow)

	claimed, err := c.store.Claim(ctx, tx, env.ID.String(), handlerName, expiresAt)
	if err != nil {
		return false, err
	}

	if !claimed {
		// Duplicate delivery: skip business handler; deferred Rollback releases the
		// DB connection immediately before the caller commits the Kafka offset.
		c.cfg.Logger.Info("duplicate event detected, skipping handler",
			"event_id", env.ID.String(),
			"event_type", env.EventType,
			"handler", handlerName,
		)
		return true, nil
	}

	handlerCtx, cancel := context.WithTimeout(ctx, c.cfg.HandlerTimeout)
	defer cancel()

	if err := handler(handlerCtx, tx, env); err != nil {
		return false, fmt.Errorf("consumer: handler %q for event %s: %w", handlerName, env.ID, err)
	}

	commitCtx, commitCancel := context.WithTimeout(ctx, c.cfg.QueryTimeout)
	defer commitCancel()
	if err := tx.Commit(commitCtx); err != nil {
		return false, fmt.Errorf("consumer: commit tx for event %s: %w", env.ID, err)
	}
	committed = true

	c.cfg.Logger.Info("processed event atomically",
		"event_id", env.ID.String(),
		"event_type", env.EventType,
		"handler", handlerName,
	)

	return false, nil
}

func (c *Consumer) commitOffset(ctx context.Context, msg kafka.Message) error {
	// Preserve offset acknowledgment on graceful shutdown so already-committed DB
	// transactions don't unnecessarily trigger redeliveries on restart.
	commitCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), c.cfg.CommitTimeout)
	defer cancel()

	r := c.currentReader()
	if r == nil {
		return fmt.Errorf("consumer: message reader is nil")
	}
	if err := r.CommitMessages(commitCtx, msg); err != nil {
		if c.readerCfg != nil && ctx.Err() == nil {
			// DB transaction + idempotency key already committed; a redelivery on transient
			// offset-commit failure is safely trapped by the deduplication store.
			streak := c.consecutiveCommitErrs.Add(1)
			c.observer().OnError("offset_commit")
			if streak >= 3 {
				c.cfg.Logger.Error("repeated kafka offset commit failures after DB commit; check broker ACLs or group coordinator",
					"partition", msg.Partition,
					"offset", msg.Offset,
					"consecutive_failures", streak,
					"error", err,
				)
			} else {
				c.cfg.Logger.Warn("kafka offset commit failed after DB commit; redelivery guarded by idempotency store",
					"partition", msg.Partition,
					"offset", msg.Offset,
					"consecutive_failures", streak,
					"error", err,
				)
			}
			return nil
		}
		return fmt.Errorf("consumer: commit kafka offset (partition=%d offset=%d): %w", msg.Partition, msg.Offset, err)
	}
	c.consecutiveCommitErrs.Store(0)
	return nil
}

func (c *Consumer) handleFailure(ctx context.Context, msg kafka.Message, cause error) error {
	if c.cfg.DeadLetterHandler != nil {
		if dlqErr := c.cfg.DeadLetterHandler(ctx, msg, cause); dlqErr != nil {
			return fmt.Errorf("consumer: dead-letter handler failed (original=%v): %w", cause, dlqErr)
		}
		return c.commitOffset(ctx, msg)
	}
	return fmt.Errorf("consumer: %w", cause)
}

func (c *Consumer) runPruner(ctx context.Context) {
	ticker := time.NewTicker(c.cfg.CleanInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			for {
				if ctx.Err() != nil {
					return
				}
				deleted, err := c.store.PruneExpired(ctx, c.cfg.CleanBatchSize)
				if err != nil {
					if ctx.Err() != nil {
						return
					}
					c.cfg.Logger.Warn("idempotency key pruning failed", "error", err)
					break
				}
				if deleted > 0 {
					c.cfg.Logger.Debug("pruned expired idempotency keys", "deleted", deleted)
				}
				if deleted < int64(c.cfg.CleanBatchSize) {
					break
				}
			}
		}
	}
}

func sleepWithContext(ctx context.Context, d time.Duration) bool {
	timer := time.NewTimer(d)
	defer timer.Stop()

	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

// waitForTopicPartitions blocks until the target Kafka topic reports at least one
// partition with an elected leader, preventing kafka-go ConsumerGroup from locking
// its initial generation onto an empty partition assignment when a topic is auto-created.
func waitForTopicPartitions(ctx context.Context, brokers []string, topic string, dialer *kafka.Dialer, logger *slog.Logger) {
	if len(brokers) == 0 || topic == "" {
		return
	}
	if dialer == nil {
		dialer = &kafka.Dialer{Timeout: 3 * time.Second}
	} else {
		copied := *dialer
		if copied.Timeout <= 0 {
			copied.Timeout = 3 * time.Second
		}
		dialer = &copied
	}
	warned := false
	for attempt := 0; ctx.Err() == nil; attempt++ {
		if topicHasElectedPartitions(ctx, dialer, brokers, topic) {
			return
		}
		if !warned && attempt >= 20 && logger != nil {
			logger.Warn("waiting for Kafka topic partitions before joining consumer group", "topic", topic)
			warned = true
		}
		if !sleepWithContext(ctx, 250*time.Millisecond) {
			return
		}
	}
}

func topicHasElectedPartitions(ctx context.Context, dialer *kafka.Dialer, brokers []string, topic string) bool {
	for _, broker := range brokers {
		conn, err := dialer.DialContext(ctx, "tcp", broker)
		if err != nil {
			continue
		}
		_ = conn.SetDeadline(time.Now().Add(3 * time.Second))
		parts, err := conn.ReadPartitions(topic)
		_ = conn.Close()
		if err != nil || len(parts) == 0 {
			continue
		}
		for _, p := range parts {
			if p.Leader.ID < 0 {
				return false
			}
		}
		return true
	}
	return false
}
