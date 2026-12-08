// Package consumer provides DualGuard's Idempotent Consumer SDK for Apache Kafka
// and PostgreSQL. It converts at-least-once broker delivery into exactly-once
// business processing semantics by claiming event IDs inside the same ACID
// transaction as the caller's domain handler.
package consumer

import (
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
)

const (
	DefaultTableName      = "idempotency_keys"
	DefaultDedupWindow    = 72 * time.Hour
	DefaultCleanInterval  = 5 * time.Minute
	DefaultCleanBatchSize = 1000
	DefaultQueryTimeout   = 5 * time.Second
	DefaultCommitTimeout  = 5 * time.Second
	DefaultHandlerTimeout = 30 * time.Second
	DefaultMaxRetries     = 5
	DefaultRetryBackoff   = 250 * time.Millisecond
)

// Config controls deduplication storage, TTL pruning, Kafka commit timeouts,
// retry behavior, and unknown/malformed message handling.
type Config struct {
	TableName           string
	DedupWindow         time.Duration
	CleanInterval       time.Duration
	CleanBatchSize      int
	QueryTimeout        time.Duration
	CommitTimeout       time.Duration
	HandlerTimeout      time.Duration
	MaxRetries          int
	RetryBackoff        time.Duration
	IgnoreUnknownEvents bool
	DeadLetterHandler   DeadLetterHandler
	Logger              *slog.Logger
	Observer            Observer
}

// DefaultConfig returns production-safe defaults for the Idempotent Consumer.
func DefaultConfig() Config {
	return Config{
		TableName:      DefaultTableName,
		DedupWindow:    DefaultDedupWindow,
		CleanInterval:  DefaultCleanInterval,
		CleanBatchSize: DefaultCleanBatchSize,
		QueryTimeout:   DefaultQueryTimeout,
		CommitTimeout:  DefaultCommitTimeout,
		HandlerTimeout: DefaultHandlerTimeout,
		MaxRetries:     DefaultMaxRetries,
		RetryBackoff:   DefaultRetryBackoff,
		Logger:         slog.Default(),
	}
}

// Validate checks configuration bounds and ensures defaults for optional fields.
func (c *Config) Validate() error {
	if _, err := sanitizeTableName(c.TableName); err != nil {
		return err
	}
	if c.DedupWindow <= 0 {
		return fmt.Errorf("consumer: dedup window must be positive")
	}
	if c.CleanInterval <= 0 {
		return fmt.Errorf("consumer: clean interval must be positive")
	}
	if c.CleanBatchSize <= 0 {
		return fmt.Errorf("consumer: clean batch size must be positive, got %d", c.CleanBatchSize)
	}
	if c.QueryTimeout <= 0 {
		return fmt.Errorf("consumer: query timeout must be positive")
	}
	if c.CommitTimeout <= 0 {
		return fmt.Errorf("consumer: commit timeout must be positive")
	}
	if c.HandlerTimeout <= 0 {
		return fmt.Errorf("consumer: handler timeout must be positive")
	}
	if c.MaxRetries <= 0 {
		return fmt.Errorf("consumer: max retries must be positive, got %d", c.MaxRetries)
	}
	if c.RetryBackoff < 0 {
		return fmt.Errorf("consumer: retry backoff must be non-negative")
	}
	if c.Logger == nil {
		c.Logger = slog.Default()
	}
	if c.Observer == nil {
		c.Observer = noopObserver{}
	}
	return nil
}

func sanitizeTableName(tableName string) (string, error) {
	if strings.TrimSpace(tableName) == "" {
		return "", fmt.Errorf("consumer: table name is empty")
	}
	parts := strings.Split(tableName, ".")
	if len(parts) > 2 {
		return "", fmt.Errorf("consumer: invalid table name %q", tableName)
	}
	for _, part := range parts {
		if strings.TrimSpace(part) == "" {
			return "", fmt.Errorf("consumer: invalid table name %q", tableName)
		}
	}
	return pgx.Identifier(parts).Sanitize(), nil
}

// Option mutates consumer Config.
type Option func(*Config)

// WithTableName overrides the deduplication table name.
func WithTableName(name string) Option {
	return func(c *Config) {
		if name != "" {
			c.TableName = name
		}
	}
}

// WithDedupWindow sets the TTL duration before processed keys become eligible for pruning.
func WithDedupWindow(d time.Duration) Option {
	return func(c *Config) {
		c.DedupWindow = d
	}
}

// WithCleanSchedule configures how often expired keys are pruned and the max batch size per run.
func WithCleanSchedule(interval time.Duration, batchSize int) Option {
	return func(c *Config) {
		c.CleanInterval = interval
		if batchSize > 0 {
			c.CleanBatchSize = batchSize
		}
	}
}

// WithTimeouts configures SQL query, Kafka commit, and business handler timeouts.
func WithTimeouts(query, commit, handler time.Duration) Option {
	return func(c *Config) {
		if query > 0 {
			c.QueryTimeout = query
		}
		if commit > 0 {
			c.CommitTimeout = commit
		}
		if handler > 0 {
			c.HandlerTimeout = handler
		}
	}
}

// WithRetry configures transient handler retry attempts and backoff delay.
func WithRetry(maxRetries int, backoff time.Duration) Option {
	return func(c *Config) {
		c.MaxRetries = maxRetries
		c.RetryBackoff = backoff
	}
}

// WithIgnoreUnknownEvents controls whether unregistered event types are acknowledged and skipped.
func WithIgnoreUnknownEvents(ignore bool) Option {
	return func(c *Config) {
		c.IgnoreUnknownEvents = ignore
	}
}

// WithDeadLetterHandler registers a hook invoked on decode errors or exhausted retries.
func WithDeadLetterHandler(fn DeadLetterHandler) Option {
	return func(c *Config) {
		c.DeadLetterHandler = fn
	}
}

// WithLogger injects a structured logger.
func WithLogger(logger *slog.Logger) Option {
	return func(c *Config) {
		if logger != nil {
			c.Logger = logger
		}
	}
}
