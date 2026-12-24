// Package relay implements DualGuard's asynchronous outbox polling dispatcher
// and table compaction engine.
package relay

import (
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/Ayush4958/dualguard/pkg/event"
)

const (
	DefaultTableName      = "outbox_events"
	DefaultTopic          = "order-events"
	DefaultBatchSize      = 100
	DefaultWorkerCount    = 4
	DefaultPollInterval   = 100 * time.Millisecond
	DefaultQueryTimeout   = 5 * time.Second
	DefaultPublishTimeout = 10 * time.Second
	DefaultClaimTimeout   = 30 * time.Second
	DefaultMaxRetries     = 10
	DefaultBaseBackoff    = 500 * time.Millisecond
	DefaultMaxBackoff     = 30 * time.Second
	DefaultRetentionTime  = 24 * time.Hour
	DefaultCleanInterval  = 1 * time.Minute
	DefaultCleanBatchSize = 1000
)

// TopicResolver maps an outbox event envelope to its target Kafka topic.
type TopicResolver func(evt event.Envelope) string

// Config controls polling, Kafka publishing, retry backoff, and compaction.
type Config struct {
	TableName      string
	DefaultTopic   string
	TopicResolver  TopicResolver
	BatchSize      int
	WorkerCount    int
	PollInterval   time.Duration
	QueryTimeout   time.Duration
	PublishTimeout time.Duration
	ClaimTimeout   time.Duration
	MaxRetries     int
	BaseBackoff    time.Duration
	MaxBackoff     time.Duration
	RetentionTime  time.Duration
	CleanInterval  time.Duration
	CleanBatchSize int
	Logger         *slog.Logger
	Observer       Observer
}

// DefaultConfig returns production-safe defaults for the relay engine.
func DefaultConfig() Config {
	return Config{
		TableName:      DefaultTableName,
		DefaultTopic:   DefaultTopic,
		BatchSize:      DefaultBatchSize,
		WorkerCount:    DefaultWorkerCount,
		PollInterval:   DefaultPollInterval,
		QueryTimeout:   DefaultQueryTimeout,
		PublishTimeout: DefaultPublishTimeout,
		ClaimTimeout:   DefaultClaimTimeout,
		MaxRetries:     DefaultMaxRetries,
		BaseBackoff:    DefaultBaseBackoff,
		MaxBackoff:     DefaultMaxBackoff,
		RetentionTime:  DefaultRetentionTime,
		CleanInterval:  DefaultCleanInterval,
		CleanBatchSize: DefaultCleanBatchSize,
		Logger:         slog.Default(),
	}
}

// ResolveTopic returns the destination Kafka topic for an event envelope.
func (c Config) ResolveTopic(evt event.Envelope) string {
	if c.TopicResolver != nil {
		return c.TopicResolver(evt)
	}
	return c.DefaultTopic
}

// Validate checks Config boundaries and fills derived defaults.
func (c *Config) Validate() error {
	if _, err := sanitizeTableName(c.TableName); err != nil {
		return err
	}
	if c.TopicResolver == nil && strings.TrimSpace(c.DefaultTopic) == "" {
		return fmt.Errorf("relay: default topic is empty")
	}
	if c.BatchSize <= 0 {
		return fmt.Errorf("relay: batch size must be positive, got %d", c.BatchSize)
	}
	if c.WorkerCount <= 0 {
		return fmt.Errorf("relay: worker count must be positive, got %d", c.WorkerCount)
	}
	if c.PollInterval <= 0 {
		return fmt.Errorf("relay: poll interval must be positive")
	}
	if c.QueryTimeout <= 0 {
		return fmt.Errorf("relay: query timeout must be positive")
	}
	if c.PublishTimeout <= 0 {
		return fmt.Errorf("relay: publish timeout must be positive")
	}
	if c.ClaimTimeout <= 0 {
		return fmt.Errorf("relay: claim timeout must be positive")
	}
	if c.MaxRetries <= 0 {
		return fmt.Errorf("relay: max retries must be positive, got %d", c.MaxRetries)
	}
	if c.BaseBackoff <= 0 || c.MaxBackoff < c.BaseBackoff {
		return fmt.Errorf("relay: invalid backoff bounds (base=%v, max=%v)", c.BaseBackoff, c.MaxBackoff)
	}
	if c.RetentionTime <= 0 {
		return fmt.Errorf("relay: retention time must be positive")
	}
	if c.CleanInterval <= 0 {
		return fmt.Errorf("relay: clean interval must be positive")
	}
	if c.CleanBatchSize <= 0 {
		return fmt.Errorf("relay: clean batch size must be positive")
	}
	if c.Logger == nil {
		c.Logger = slog.Default()
	}
	return nil
}

func sanitizeTableName(tableName string) (string, error) {
	if strings.TrimSpace(tableName) == "" {
		return "", fmt.Errorf("relay: table name is empty")
	}
	parts := strings.Split(tableName, ".")
	if len(parts) > 2 {
		return "", fmt.Errorf("relay: invalid table name %q", tableName)
	}
	for _, part := range parts {
		if strings.TrimSpace(part) == "" {
			return "", fmt.Errorf("relay: invalid table name %q", tableName)
		}
	}
	return pgx.Identifier(parts).Sanitize(), nil
}

// Option mutates relay Config.
type Option func(*Config)

// WithTableName overrides the outbox table name.
func WithTableName(name string) Option {
	return func(c *Config) {
		if name != "" {
			c.TableName = name
		}
	}
}

// WithDefaultTopic sets the target Kafka topic when no TopicResolver is provided.
func WithDefaultTopic(topic string) Option {
	return func(c *Config) {
		if topic != "" {
			c.DefaultTopic = topic
		}
	}
}

// WithTopicResolver supplies a custom per-event Kafka topic mapping function.
func WithTopicResolver(fn TopicResolver) Option {
	return func(c *Config) {
		if fn != nil {
			c.TopicResolver = fn
		}
	}
}

// WithBatchSize sets the maximum number of outbox rows claimed per poll cycle.
func WithBatchSize(size int) Option {
	return func(c *Config) {
		c.BatchSize = size
	}
}

// WithWorkerCount sets the number of concurrent polling worker goroutines.
func WithWorkerCount(n int) Option {
	return func(c *Config) {
		c.WorkerCount = n
	}
}

// WithPollInterval sets the idle sleep duration between empty polls.
func WithPollInterval(d time.Duration) Option {
	return func(c *Config) {
		c.PollInterval = d
	}
}

// WithQueryTimeout sets the per-query SQL deadline.
func WithQueryTimeout(d time.Duration) Option {
	return func(c *Config) {
		c.QueryTimeout = d
	}
}

// WithPublishTimeout sets the Kafka batch write timeout.
func WithPublishTimeout(d time.Duration) Option {
	return func(c *Config) {
		c.PublishTimeout = d
	}
}

// WithClaimTimeout sets the lease duration after which IN_FLIGHT rows are reclaimed.
func WithClaimTimeout(d time.Duration) Option {
	return func(c *Config) {
		c.ClaimTimeout = d
	}
}

// WithMaxRetries sets the attempt threshold before transitioning rows to FAILED.
func WithMaxRetries(n int) Option {
	return func(c *Config) {
		c.MaxRetries = n
	}
}

// WithBackoff sets the exponential retry base and maximum backoff cap.
func WithBackoff(base, max time.Duration) Option {
	return func(c *Config) {
		c.BaseBackoff = base
		c.MaxBackoff = max
	}
}

// WithRetention sets how long PUBLISHED rows are retained before compaction.
func WithRetention(retention, cleanInterval time.Duration, batchSize int) Option {
	return func(c *Config) {
		c.RetentionTime = retention
		c.CleanInterval = cleanInterval
		if batchSize > 0 {
			c.CleanBatchSize = batchSize
		}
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
