package outbox

import "time"

const (
	// DefaultTableName is the default outbox table name.
	DefaultTableName = "outbox_events"

	// DefaultQueryTimeout is the maximum time a single outbox SQL operation
	// (INSERT, SELECT, UPDATE) is allowed before context cancellation.
	DefaultQueryTimeout = 5 * time.Second
)

// Config holds the outbox writer's operational parameters.
type Config struct {
	// TableName is the PostgreSQL table used for outbox event staging.
	// Defaults to "outbox_events".
	TableName string

	// QueryTimeout is the per-query context deadline for outbox SQL operations.
	// Defaults to 5 seconds.
	QueryTimeout time.Duration
}

// DefaultConfig returns a Config populated with production-safe defaults.
func DefaultConfig() Config {
	return Config{
		TableName:    DefaultTableName,
		QueryTimeout: DefaultQueryTimeout,
	}
}

// Option is a functional option for configuring the outbox Writer.
type Option func(*Config)

// WithTableName overrides the default outbox table name.
func WithTableName(name string) Option {
	return func(c *Config) {
		if name != "" {
			c.TableName = name
		}
	}
}

// WithQueryTimeout overrides the default per-query context deadline.
func WithQueryTimeout(d time.Duration) Option {
	return func(c *Config) {
		if d > 0 {
			c.QueryTimeout = d
		}
	}
}
