# DualGuard

A Go library and chaos-testing framework solving the **Distributed Dual-Write Problem** between PostgreSQL and Apache Kafka using the **Transactional Outbox** and **Idempotent Consumer** patterns.

---

## Why DualGuard?

When a backend service updates PostgreSQL and publishes a domain event to Kafka in two separate steps, a crash or network drop between them leaves the system permanently inconsistent:

- **Crash after DB commit, before publish:** The record exists in PostgreSQL, but downstream services never receive the event.
- **Publish before DB commit:** Downstream services act on an event whose database transaction later rolled back (ghost state).
- **Two-Phase Commit (2PC):** Solves atomicity by coupling database availability to broker uptime and holding distributed locks across network round-trips.

DualGuard eliminates dual-writes by staging events inside the **exact same PostgreSQL ACID transaction** as the business mutation, draining them asynchronously with non-blocking row locks (`FOR UPDATE SKIP LOCKED`), deduplicating redeliveries at the consumer, and verifying zero event loss with automated chaos tests.

---

## Project Status

| Phase | Component | Status |
|---|---|---|
| **Phase 1** | Canonical Event Envelope (`pkg/event`) & Outbox Writer (`pkg/outbox`) | **Complete & Verified** |
| **Phase 2** | Polling Relay Engine & Compaction Sweeper (`internal/relay`) | **Complete & Verified** |
| **Phase 3** | Idempotent Consumer SDK (`pkg/consumer`) | **Complete & Verified** |
| **Phase 4** | Reference Apps — Naive vs. Resilient (`demo/`) | **Complete & Verified** |
| **Phase 5** | Chaos Harness & Consistency Auditor (`chaos/`) | **Complete & Verified** |
| **Phase 6** | OpenTelemetry, Prometheus/Grafana & Benchmarks (`benchmarks/`) | **Complete & Verified** ([Spec](docs/phases/phase-6-telemetry-benchmarks.md) \| [Plan](docs/phases/plans/phase-6-plan.md) \| **8,877 events/sec**, **20.31ms p50** / **72.85ms p99**) |

---

## Quickstart (Phase 1 – 5)

### Prerequisites

- **Go** 1.26+ (or Go 1.22+ with `GOTOOLCHAIN=auto`)
- **Docker** & **Docker Compose** (for PostgreSQL, Kafka KRaft, and Testcontainers integration tests)
- [`golang-migrate`](https://github.com/golang-migrate/migrate) CLI (for running SQL migrations locally)

### 1. Start PostgreSQL + Kafka & Apply Migrations

```bash
make up
make migrate-up
make migrate-consumer-up
```

### 2. Seed Events, Run Relay & Consume Idempotently

```bash
# Insert 50 PENDING OrderPlaced events via pkg/outbox
make seed-outbox

# Drain PENDING rows to Apache Kafka with concurrent SKIP LOCKED workers
make run-relay

# Consume events idempotently into processed_orders with deduplication
make run-consumer
```

### 3. Run the 5-Container Reference Demo Stack (Resilient vs. Naive)

```bash
# Build and start Postgres (dualguard + dualguard_naive), Kafka KRaft,
# order-service (:8081), shipping-service (:8083), and naive-service (:8082)
make demo-up

# Resilient path (Transactional Outbox + Relay + Idempotent Consumer)
curl -X POST http://localhost:8081/orders \
  -H "Content-Type: application/json" \
  -d '{"customer_id":"cust-01","total_amount":149.50,"items":["item-A","item-B"]}'
curl "http://localhost:8083/shipments"

# Naive dual-write path (try CHAOS_DROP_RATE=1.0 or CHAOS_CRASH_EVERY_N=1)
curl -X POST http://localhost:8082/orders \
  -H "Content-Type: application/json" \
  -d '{"customer_id":"cust-02","total_amount":75.00,"items":["item-C"]}'

# Stop stack and remove volumes
make demo-down
```

### 4. Run Chaos Engineering & Consistency Audits

```bash
# Fast unit tests across all packages including chaos/harness & chaos/auditor
make test

# Side-by-side containerized chaos scenarios (Naive Dual-Write vs. DualGuard Outbox)
make chaos-naive
make chaos-outbox

# Full suite including containerized PostgreSQL, Kafka & Toxiproxy tests
make test-chaos
make test-integration
```

---

## Usage (`pkg/outbox` & `pkg/event`)

```go
package main

import (
	"context"
	"encoding/json"
	"log"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"dualguard/pkg/event"
	"dualguard/pkg/outbox"
)

func placeOrder(ctx context.Context, pool *pgxpool.Pool, orderID string, amount float64) error {
	writer := outbox.NewWriter(pool)

	payload, err := json.Marshal(map[string]any{
		"order_id": orderID,
		"amount":   amount,
	})
	if err != nil {
		return err
	}

	evt := event.New("Order", orderID, "OrderPlaced", payload).
		WithHeader("source", "order-service")

	// Business write and outbox insert share one atomic PostgreSQL transaction.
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

---

## Architecture & Documentation

- [Project Overview & Differentiators](docs/intro.md)
- [Tech Stack & Trade-Off Analysis](docs/tech-stack.md)
- [Product Requirements (PRD)](docs/prd.md)
- [Implementation Roadmap](docs/roadmap.md)
- [High-Scale Evolution & Bottlenecks](docs/scalability.md)
- [Repository Structure](docs/structure.md)
- [Phase 1 Technical Explanation](docs/phases/explanation/phase-1.md)
- [Phase 4 Technical Explanation](docs/phases/explanation/phase-4.md)
- [Phase 5 Technical Explanation](docs/phases/explanation/phase-5.md)
- [Phase 6 Technical Explanation](docs/phases/explanation/phase-6.md)

---

## License

Licensed under the [MIT License](LICENSE).
