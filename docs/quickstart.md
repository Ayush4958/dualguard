# DualGuard Quickstart & Usage Guide

## Prerequisites

- **Go** `1.26.0+` for both the root Go SDK (`pkg/{event,outbox,relay,consumer}`) and `apps/` (sidecar, demos, chaos harness, benchmarks, and integration tests)
- **Docker** & **Docker Compose** (for the demo/observability stack, chaos harness, and Testcontainers suites)
- [`golang-migrate`](https://github.com/golang-migrate/migrate) CLI (only needed if running migrations manually outside the auto-migrating demo apps)

---

## 1. Run Unit Tests (No Docker Required)

```bash
make test
```

Runs `go test -v -race -count=1 ./...` in both the root SDK module (`pkg/event`, `pkg/outbox`, `pkg/relay`, `pkg/consumer`) and `apps/` (`internal/telemetry`, `cmd/relay`, `demo/`, `chaos/auditor`, `chaos/harness`).

---

## 2. Run the Full Observability Stack (`telemetry-up`)

Starts PostgreSQL, Apache Kafka KRaft, `order-service` (`:8081`), `naive-service` (`:8082`), `shipping-service` (`:8083`), **Jaeger** (`:16686`), **Prometheus** (`:9090`), and **Grafana** (`:3000`).

```bash
# Build images sequentially and start the full observability stack
make telemetry-up

# Send mirrored traffic to DualGuard (:8081) and Naive (:8082)
(cd apps && go run ./scripts/load_gen.go --url=http://localhost:8081 --naive-url=http://localhost:8082 --rate=50 --duration=15s)
```

Or send individual test orders with `curl`:

```bash
# Resilient order (Transactional Outbox + Relay + Idempotent Consumer)
curl -X POST http://localhost:8081/orders \
  -H "Content-Type: application/json" \
  -d '{"customer_id":"cust-01","total_amount":149.50,"items":["item-A","item-B"]}'

curl http://localhost:8083/shipments

# Naive dual-write baseline (configurable with CHAOS_DROP_RATE=0.2 or CHAOS_CRASH_EVERY_N=3)
curl -X POST http://localhost:8082/orders \
  -H "Content-Type: application/json" \
  -d '{"customer_id":"cust-02","total_amount":75.00,"items":["item-C"]}'
```

### Observability Endpoints

| Service / UI | URL | Notes |
|---|---|---|
| `order-service` | `http://localhost:8081` | `/orders`, `/orders/{id}`, `/metrics`, `/healthz` |
| `naive-service` | `http://localhost:8082` | `/orders`, `/orders/{id}`, `/shipments`, `/metrics`, `/healthz` |
| `shipping-service` | `http://localhost:8083` | `/shipments`, `/metrics`, `/healthz` |
| **Prometheus** | `http://localhost:9090` | Scrapes `/metrics` every `5s` |
| **Grafana** | `http://localhost:3000` | Login `admin` / `admin`; dashboards `DualGuard vs Naive Consistency & Latency` and `DualGuard Relay Health & Chaos Resilience` |
| **Jaeger** | `http://localhost:16686` | Distributed W3C traces (`order-service` → `shipping-service`) |

Tear down containers and ephemeral volumes when done:

```bash
make telemetry-down
```

*(To start only the 5 core app/infra containers without Prometheus/Grafana/Jaeger, use `make demo-up` and `make demo-down`.)*

---

## 3. Run Standalone Infrastructure, Relay & Consumer CLI

```bash
# 1. Start PostgreSQL + Kafka KRaft only
make up

# 2. Apply SQL schemas
make migrate-up
make migrate-consumer-up

# 3. Seed 50 synthetic OrderPlaced events, drain via relay (:9091 /metrics), and consume
make seed-outbox
make run-relay
make run-consumer

# 4. Tear down infrastructure and volumes
make down-clean
```

---

## 4. Run Chaos Tests, Integration Suites & Benchmarks

Requires Docker running locally (Testcontainers spins up isolated `postgres:16-alpine`, `apache/kafka:3.8.1`, and `toxiproxy:2.12.0` containers):

```bash
# Side-by-side chaos audits (Naive diverges; DualGuard passes with 0 discrepancy)
make chaos-naive
make chaos-outbox
make test-chaos

# Full integration suite across apps/integration/{outbox,relay,consumer} and apps/chaos/
make test-integration

# Containerized throughput (Batch50/100/500) and P50/P95/P99 latency benchmarks
make bench
```

---

## 5. Library Usage (`pkg/event`, `pkg/outbox`, `pkg/relay`, `pkg/consumer`)

Install the module in an external Go project (requires **Go `1.26.0+`**, **PostgreSQL + `pgx/v5`**, and **Apache Kafka + `segmentio/kafka-go`**):

```bash
# Once v0.1.0 is tagged (pre-release: use a commit SHA instead of v0.1.0)
go get github.com/Ayush4958/dualguard@v0.1.0
```

> **Required setup notes for external callers:**
> - **Database schemas (choose one):**
>   - **Zero-dependency Go bootstrap:** Call `outbox.EnsureSchema(ctx, pool)` (producer DB) and `consumer.EnsureSchema(ctx, pool)` (consumer DB) on startup. Both support custom table names via `WithTableName(...)` and serialize concurrent starts safely.
>   - **Migration tool (`golang-migrate`, Flyway, Liquibase):** Apply the SQL files from `pkg/outbox/migrations/*.sql` (`000001` → `000002` → `000003`) and `pkg/consumer/migrations/*.sql`, or pass the embedded filesystems directly via `outbox.Migrations` / `consumer.Migrations` (`"migrations"` subdir, e.g. `iofs.New(outbox.Migrations, "migrations")`).
> - **Non-Go services / standalone sidecar:** See the [Standalone Relay Sidecar Guide](sidecar.md) for the `outbox_events` insert contract, CLI flags, TLS/SASL env vars, and container setup.
> - **Topic creation (production default):** `pkg/relay` disables Kafka auto-topic creation by default (`AllowAutoTopicCreation: false`) so misspelled topic names fail loudly instead of silently creating under-replicated topics. Pre-create your topics, or explicitly opt in with `relay.WithAllowAutoTopicCreation(true)` / `--auto-create-topic=true` in local dev.
> - **Per-aggregate ordering:** Default multi-worker polling (`WorkerCount=4`) provides **best-effort** ordering per aggregate for higher throughput. Enable `relay.WithStrictAggregateOrdering(true)` when strict causal ordering per `(aggregate_type, aggregate_id)` matters more than single-aggregate burst throughput.
> - **Wire payload format (`json.RawMessage`):** `event.Envelope.Payload` uses `json.RawMessage` (not raw binary `[]byte`) so Kafka messages remain clean, human-readable JSON (e.g., `"payload":{"order_id":"123"}`) instead of base64 text. `Validate()` rejects non-JSON payloads; non-JSON binary codecs (Protobuf, Avro) must wrap bytes in valid JSON or use a custom envelope + `BYTEA` schema + custom `Serializer`.
> - **Strict config & error defaults:** `outbox.NewWriter`, `relay.New`, `consumer.New` (returning `(*Consumer, error)`), and `consumer.Register` all fail fast and return errors on invalid inputs (`""`, `0`, `-1`, `nil` handler/pool) instead of silently ignoring options or panicking. If a message exhausts consumer retries and no `DeadLetterHandler` is set, `consumer.Start` stops loudly so events are never silently dropped.
> - **W3C trace propagation:** `pkg/outbox`, `pkg/relay`, and `pkg/consumer` use the global OpenTelemetry propagator (`apps/internal/telemetry` is private to the `apps/` module). To enable trace propagation across Postgres and Kafka, configure it once at startup:
>   ```go
>   import (
>       "go.opentelemetry.io/otel"
>       "go.opentelemetry.io/otel/propagation"
>   )
>
>   otel.SetTextMapPropagator(propagation.NewCompositeTextMapPropagator(
>       propagation.TraceContext{},
>       propagation.Baggage{},
>   ))
>   ```
> - **Dependency isolation:** The root module (`go.mod`) ships only the Go SDK (`uuid`, `pgx/v5`, `kafka-go`, `otel`, `otel/trace`). Non-SDK tooling (`testcontainers-go`, `toxiproxy/v2`, `prometheus/client_golang`, `otlptracegrpc`, `grpc`) is isolated inside the separate `apps/go.mod` module and does not appear in root `go.mod` or `go.sum`. (`github.com/xdg-go/*` checksums remain in `go.sum` because `segmentio/kafka-go` requires them in its own `go.mod`.)

### Producer: Atomic Business Write + Outbox Enlistment

```go
package main

import (
	"context"
	"encoding/json"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Ayush4958/dualguard/pkg/event"
	"github.com/Ayush4958/dualguard/pkg/outbox"
)

func placeOrder(ctx context.Context, pool *pgxpool.Pool, orderID string, amount float64) error {
	if err := outbox.EnsureSchema(ctx, pool); err != nil {
		return err
	}

	writer, err := outbox.NewWriter(pool)
	if err != nil {
		return err
	}

	payload, err := json.Marshal(map[string]any{
		"order_id": orderID,
		"amount":   amount,
	})
	if err != nil {
		return err
	}

	evt := event.New("Order", orderID, "OrderPlaced", payload).
		WithHeader("source", "order-service")

	// Simplified example: match columns to your own orders schema.
	// Domain INSERT and outbox INSERT share one atomic PostgreSQL ACID transaction.
	return writer.WithTransaction(ctx, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx,
			"INSERT INTO orders (id, amount) VALUES ($1, $2)",
			orderID, amount,
		); err != nil {
			return err
		}

		return writer.Enqueue(ctx, tx, evt)
	})
}
```

### Relay: Embedded Outbox Dispatcher (`pkg/relay`)

```go
r, err := relay.New(pool, brokers,
	relay.WithDefaultTopic("orders.placed"),
)
if err != nil {
	return err
}

// Blocks until ctx is canceled, flushes in-flight status marks, and closes the Kafka writer.
return r.Start(ctx)
```

### Consumer: Deduplicated Event Handling

```go
if err := consumer.EnsureSchema(ctx, pool); err != nil {
	return err
}

c, err := consumer.New(pool, brokers, "shipping-service", "orders.placed",
	consumer.WithIgnoreUnknownEvents(true),
)
if err != nil {
	return err
}

if err := c.Register("OrderPlaced", func(ctx context.Context, tx pgx.Tx, evt event.Envelope) error {
	// Simplified example: match columns to your own shipments schema.
	// Executed inside the same transaction that claims evt.ID in idempotency_keys.
	_, err := tx.Exec(ctx,
		"INSERT INTO shipments (order_id) VALUES ($1)",
		evt.AggregateID,
	)
	return err
}); err != nil {
	return err
}

return c.Start(ctx)
```
