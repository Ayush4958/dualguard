package outbox_test

import (
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Ayush4958/dualguard/pkg/outbox"
)

func TestDefaultConfig(t *testing.T) {
	cfg := outbox.DefaultConfig()
	if cfg.TableName != outbox.DefaultTableName {
		t.Fatalf("expected TableName %q, got %q", outbox.DefaultTableName, cfg.TableName)
	}
	if cfg.QueryTimeout != outbox.DefaultQueryTimeout {
		t.Fatalf("expected QueryTimeout %v, got %v", outbox.DefaultQueryTimeout, cfg.QueryTimeout)
	}
	if err := cfg.Validate(); err != nil {
		t.Fatalf("expected default config to be valid, got: %v", err)
	}
}

func TestOptions_OverrideAndRejectInvalidValues(t *testing.T) {
	cfg := outbox.DefaultConfig()

	outbox.WithTableName("custom_outbox")(&cfg)
	outbox.WithQueryTimeout(10 * time.Second)(&cfg)
	if cfg.TableName != "custom_outbox" {
		t.Fatalf("expected custom_outbox, got %q", cfg.TableName)
	}
	if cfg.QueryTimeout != 10*time.Second {
		t.Fatalf("expected 10s, got %v", cfg.QueryTimeout)
	}
	if err := cfg.Validate(); err != nil {
		t.Fatalf("expected valid config, got: %v", err)
	}

	// Empty / non-positive values must be stored so Validate fails fast.
	t.Run("empty table name rejected", func(t *testing.T) {
		c := outbox.DefaultConfig()
		outbox.WithTableName("")(&c)
		if err := c.Validate(); err == nil || !strings.Contains(err.Error(), "table name is empty") {
			t.Fatalf("expected table name error, got: %v", err)
		}
	})
	t.Run("zero query timeout rejected", func(t *testing.T) {
		c := outbox.DefaultConfig()
		outbox.WithQueryTimeout(0)(&c)
		if err := c.Validate(); err == nil || !strings.Contains(err.Error(), "query timeout") {
			t.Fatalf("expected query timeout error, got: %v", err)
		}
	})
	t.Run("negative query timeout rejected", func(t *testing.T) {
		c := outbox.DefaultConfig()
		outbox.WithQueryTimeout(-1 * time.Second)(&c)
		if err := c.Validate(); err == nil || !strings.Contains(err.Error(), "query timeout") {
			t.Fatalf("expected query timeout error, got: %v", err)
		}
	})
}

func TestNewWriter_GuardChecks(t *testing.T) {
	t.Run("nil pool", func(t *testing.T) {
		_, err := outbox.NewWriter(nil)
		if err == nil || !strings.Contains(err.Error(), "pool is nil") {
			t.Fatalf("expected nil pool error, got: %v", err)
		}
	})

	nonNilPool := &pgxpool.Pool{}
	t.Run("invalid table name", func(t *testing.T) {
		_, err := outbox.NewWriter(nonNilPool, outbox.WithTableName("a.b.c"))
		if err == nil || !strings.Contains(err.Error(), "invalid table name") {
			t.Fatalf("expected invalid table name error, got: %v", err)
		}
	})

	t.Run("empty segment table name", func(t *testing.T) {
		_, err := outbox.NewWriter(nonNilPool, outbox.WithTableName("public."))
		if err == nil || !strings.Contains(err.Error(), "invalid table name") {
			t.Fatalf("expected invalid table name error, got: %v", err)
		}
	})

	t.Run("zero query timeout", func(t *testing.T) {
		_, err := outbox.NewWriter(nonNilPool, outbox.WithQueryTimeout(0))
		if err == nil || !strings.Contains(err.Error(), "query timeout") {
			t.Fatalf("expected query timeout error, got: %v", err)
		}
	})
}
