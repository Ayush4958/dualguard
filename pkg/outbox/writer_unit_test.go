package outbox_test

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/Ayush4958/dualguard/pkg/event"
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
}

func TestOptions_OverrideAndIgnoreZeroValues(t *testing.T) {
	cfg := outbox.DefaultConfig()

	outbox.WithTableName("custom_outbox")(&cfg)
	outbox.WithQueryTimeout(10 * time.Second)(&cfg)
	if cfg.TableName != "custom_outbox" {
		t.Fatalf("expected custom_outbox, got %q", cfg.TableName)
	}
	if cfg.QueryTimeout != 10*time.Second {
		t.Fatalf("expected 10s, got %v", cfg.QueryTimeout)
	}

	// Empty / non-positive values must not overwrite existing config
	outbox.WithTableName("")(&cfg)
	outbox.WithQueryTimeout(0)(&cfg)
	outbox.WithQueryTimeout(-1 * time.Second)(&cfg)
	if cfg.TableName != "custom_outbox" {
		t.Fatalf("empty table name overwrote config: %q", cfg.TableName)
	}
	if cfg.QueryTimeout != 10*time.Second {
		t.Fatalf("non-positive timeout overwrote config: %v", cfg.QueryTimeout)
	}
}

func TestWithTransaction_GuardChecks(t *testing.T) {
	ctx := context.Background()

	t.Run("nil pool", func(t *testing.T) {
		writer := outbox.NewWriter(nil)
		err := writer.WithTransaction(ctx, func(_ pgx.Tx) error { return nil })
		if err == nil || !strings.Contains(err.Error(), "pool is nil") {
			t.Fatalf("expected nil pool error, got: %v", err)
		}
	})

	t.Run("invalid table name", func(t *testing.T) {
		writer := outbox.NewWriter(nil, outbox.WithTableName("a.b.c"))
		err := writer.WithTransaction(ctx, nil)
		if err == nil || !strings.Contains(err.Error(), "invalid table name") {
			t.Fatalf("expected invalid table name error, got: %v", err)
		}
	})

	t.Run("empty segment table name", func(t *testing.T) {
		writer := outbox.NewWriter(nil, outbox.WithTableName("public."))
		err := writer.WithTransaction(ctx, nil)
		if err == nil || !strings.Contains(err.Error(), "invalid table name") {
			t.Fatalf("expected invalid table name error, got: %v", err)
		}
	})
}

func TestEnqueue_GuardChecks(t *testing.T) {
	ctx := context.Background()
	writer := outbox.NewWriter(nil)
	validEnv := event.New("Order", "ord-1", "OrderPlaced", []byte(`{"ok":true}`))

	if err := writer.Enqueue(ctx, nil, validEnv); err == nil || !strings.Contains(err.Error(), "transaction is nil") {
		t.Fatalf("expected nil transaction error, got: %v", err)
	}
}
