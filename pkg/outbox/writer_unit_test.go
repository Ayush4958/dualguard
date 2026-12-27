package outbox_test

import (
	"context"
	"io/fs"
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

func TestMigrations_EmbeddedFiles(t *testing.T) {
	entries, err := fs.ReadDir(outbox.Migrations, "migrations")
	if err != nil {
		t.Fatalf("read embedded migrations dir: %v", err)
	}
	want := map[string]bool{
		"000001_create_outbox_table.up.sql":              false,
		"000001_create_outbox_table.down.sql":            false,
		"000002_add_relay_columns_and_indexes.up.sql":    false,
		"000002_add_relay_columns_and_indexes.down.sql":  false,
		"000003_add_claim_token_and_indexes.up.sql":      false,
		"000003_add_claim_token_and_indexes.down.sql":    false,
	}
	for _, e := range entries {
		if _, ok := want[e.Name()]; ok {
			want[e.Name()] = true
		}
	}
	for name, found := range want {
		if !found {
			t.Fatalf("missing embedded migration file %q", name)
		}
	}
}

func TestEnsureSchema_GuardChecks(t *testing.T) {
	ctx := context.Background()
	if err := outbox.EnsureSchema(ctx, nil); err == nil || !strings.Contains(err.Error(), "pool is nil") {
		t.Fatalf("expected nil pool error, got: %v", err)
	}

	nonNilPool := &pgxpool.Pool{}
	if err := outbox.EnsureSchema(ctx, nonNilPool, outbox.WithTableName("a.b.c")); err == nil || !strings.Contains(err.Error(), "invalid table name") {
		t.Fatalf("expected invalid table name error, got: %v", err)
	}
	if err := outbox.EnsureSchema(ctx, nonNilPool, outbox.WithQueryTimeout(0)); err == nil || !strings.Contains(err.Error(), "query timeout") {
		t.Fatalf("expected query timeout error, got: %v", err)
	}
}
