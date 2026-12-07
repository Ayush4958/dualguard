# Phase 4: Implementation Plan

## Overview
Phase 4 builds the runnable **Reference Applications** (`demo/`) that serve as controlled test fixtures for Phase 5 chaos testing and Phase 6 observability/benchmarks:
1. **Resilient Stack (`demo/order-service` + `demo/shipping-service`):** Uses DualGuard's `pkg/outbox`, `internal/relay`, and `pkg/consumer` to guarantee end-to-end consistency between `orders` and `shipments`.
2. **Naive Baseline (`demo/naive`):** Executes sequential `tx.Commit()` $\rightarrow$ `kafka.WriteMessages()` with configurable fault-injection hooks (crash/delay/drop after DB commit) to demonstrate dual-write data loss side-by-side.

---

## Key Architectural Decisions & Fixes Over Initial Phase 4 Spec
Reviewing `phase-4-reference-apps.md` alongside `phase-5-chaos-auditor.md` identifies five design details resolved in this plan:
1. **Isolated State Between Naive & Resilient Stacks:** Running both stacks against the same tables and Kafka topic would corrupt Phase 5's `Auditor` counts (`SELECT COUNT(*) FROM orders` vs `shipments`). **Fix:** Provision two isolated databases (`dualguard` for resilient, `dualguard_naive` for naive) inside PostgreSQL and separate Kafka topics (`orders.placed` vs `orders.naive.placed`).
2. **Complete Naive Pipeline (Producer + Naive Consumer):** `phase-4-reference-apps.md` expects a `POST` to port `8082` to produce a `shipments` row under normal conditions. **Fix:** `demo/naive` runs its broken dual-write HTTP API on `:8082` alongside an embedded naive Kafka consumer (no `idempotency_keys` table) reading `orders.naive.placed` into `dualguard_naive.shipments`.
3. **Request Payload Compatibility (`amount` vs `total_amount`):** `phase-4-reference-apps.md` shows `"total_amount": 149.50, "items": [...]` in `curl` examples while the LLD struct uses `Amount`. **Fix:** Accept both `amount` and `total_amount` plus `items []string` in `CreateOrderRequest` with strict validation (`customer_id` non-empty, amount $> 0$).
4. **Zero-CGo Parameterized Dockerfile:** Rather than duplicating 3 Dockerfiles, use a single multi-stage `deployments/Dockerfile` (`ARG TARGET_PKG`, `CGO_ENABLED=0`) building `order-service`, `shipping-service`, and `naive` into minimal Alpine images with `/healthz` probes.
5. **Turnkey Schema Bootstrap:** Each demo service ensures its domain tables (`orders`, `shipments`) and DualGuard tables (`outbox_events`, `idempotency_keys`) exist idempotently on startup so `docker compose up -d --build` works out-of-the-box on a fresh database volume (while staying 100% compatible with `golang-migrate`).

---

## Implementation Steps

### Step 1: PostgreSQL Multi-DB Init & Domain Schemas

**What to do:**
- Create `deployments/postgres/init.sql` mounted into `/docker-entrypoint-initdb.d/` on `dualguard-postgres` to auto-create the `dualguard_naive` database alongside `dualguard`.
- Define consistent domain schemas across both stacks:
  - `orders`: `id UUID/VARCHAR(255) PK`, `customer_id VARCHAR(255) NOT NULL`, `amount NUMERIC(12,2) NOT NULL`, `items JSONB NOT NULL DEFAULT '[]'::jsonb`, `status VARCHAR(32) NOT NULL`, `created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()`.
  - `shipments`: `id VARCHAR(255) PK`, `order_id VARCHAR(255) NOT NULL`, `customer_id VARCHAR(255) NOT NULL`, `status VARCHAR(32) NOT NULL`, `created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()`. (Note: omit `UNIQUE (order_id)` on `naive`'s `shipments` table or index `order_id` non-uniquely so naive duplicate deliveries are visibly exposed in Phase 5 audits; on `shipping-service`, `pkg/consumer`'s `idempotency_keys` handles deduplication.)

**Done when:**
- Fresh `docker compose up` initializes both `dualguard` and `dualguard_naive` databases automatically.

---

### Step 2: Resilient Order Service (`demo/order-service/`)

**What to do:**
- `demo/order-service/model.go`:
  - Define `Order`, `CreateOrderRequest` (supporting `customer_id`, `amount`/`total_amount`, `items`), `OrderPlacedEvent` (`order_id`, `customer_id`, `amount`, `items`, `timestamp`), and `NewOrder(...)`.
- `demo/order-service/handler.go`:
  - `OrderHandler` holding `*pgxpool.Pool` and `outbox.Writer`.
  - `POST /orders`:
    1. Validate request JSON (`400 Bad Request` on invalid JSON, empty `customer_id`, or `amount <= 0`).
    2. Call `writer.WithTransaction(ctx, func(tx pgx.Tx) error { ... })`:
       - `INSERT INTO orders (id, customer_id, amount, items, status, created_at) ...`
       - Marshal `OrderPlacedEvent` and call `writer.Enqueue(ctx, tx, event.New("Order", order.ID, "OrderPlaced", payload))`.
    3. Return `201 Created` with JSON `Order`.
  - `GET /orders/{id}`: fetches order status for quick manual inspection.
  - `GET /healthz`: pings PostgreSQL and returns `200 OK` / `503 Service Unavailable`.
- `demo/order-service/main.go`:
  - Reads env/flags (`HTTP_ADDR` default `:8081`, `DATABASE_URL`, `KAFKA_BROKERS`, `KAFKA_TOPIC` default `orders.placed`, `RELAY_WORKERS`, `POLL_INTERVAL`).
  - Runs idempotent schema setup (`orders` + `outbox_events` DDL).
  - Starts `http.Server` and embedded `internal/relay.Relay` concurrently under `signal.NotifyContext`.
  - On `SIGINT`/`SIGTERM`: gracefully shuts down HTTP server (`5s` deadline), cancels relay context so active post-ACK marks flush cleanly, and closes `pgxpool`.

**Done when:**
- `go build ./demo/order-service` succeeds and `POST /orders` atomically inserts into `orders` and `outbox_events`, which the embedded relay publishes to Kafka `orders.placed`.

---

### Step 3: Resilient Shipping Service (`demo/shipping-service/`)

**What to do:**
- `demo/shipping-service/model.go`:
  - Define `Shipment` (`ID`, `OrderID`, `CustomerID`, `Status`, `CreatedAt`) and `OrderPlacedEvent` (matching `order-service`'s JSON contract).
- `demo/shipping-service/handler.go`:
  - `ShipmentHandler` exposing `HandleOrderPlaced(ctx context.Context, tx pgx.Tx, evt event.Envelope) error`:
    1. Unmarshal `evt.Payload` into `OrderPlacedEvent`.
    2. Build `Shipment` (`status = "CREATED"`) and execute `INSERT INTO shipments (id, order_id, customer_id, status, created_at) VALUES (...)` using `tx`.
  - Optional HTTP health/inspection server (`HTTP_ADDR` default `:8083`):
    - `GET /healthz`: pings PostgreSQL (`200 OK`).
    - `GET /shipments?order_id=...`: returns shipments for an order.
- `demo/shipping-service/main.go`:
  - Reads env/flags (`HTTP_ADDR` `:8083`, `DATABASE_URL`, `KAFKA_BROKERS`, `KAFKA_TOPIC` default `orders.placed`, `KAFKA_GROUP` default `shipping-service`).
  - Runs idempotent schema setup (`shipments` + `idempotency_keys`).
  - Registers `HandleOrderPlaced` on `pkg/consumer.New(...)` and starts consumer + health HTTP server with graceful shutdown.

**Done when:**
- `go build ./demo/shipping-service` succeeds; consuming an `OrderPlaced` event atomically creates 1 `shipments` row and 1 `idempotency_keys` row, ignoring duplicate Kafka deliveries.

---

### Step 4: Naive Dual-Write Reference Service (`demo/naive/`)

**What to do:**
- Implement `demo/naive/main.go` (splitting domain helpers cleanly if helpful, keeping `main.go` focused and concise):
  - **Naive Producer (`POST /orders` on `:8082`):**
    1. Begin tx $\rightarrow$ `INSERT INTO orders (...)` $\rightarrow$ `tx.Commit()` (**Step 1 committed**).
    2. **Chaos Hooks (between commit and Kafka publish):**
       - `CHAOS_DELAY_MS`: sleep $N$ ms after commit (creates deterministic crash window for Phase 5 `SIGKILL`).
       - `CHAOS_CRASH_EVERY_N`: atomically increments request counter; every $N$-th committed order prints fatal error and calls `os.Exit(1)` *before* `kafka.WriteMessages()`!
       - `CHAOS_DROP_RATE`: deterministic or random drop skipping Kafka publish and returning HTTP `500` while the DB order remains committed.
    3. `kafkaWriter.WriteMessages(ctx, msg)` (**Step 2 unsafe publish**). If Kafka fails/times out, log failure — DB row stays orphaned!
  - **Naive Consumer (runnable in-process or via `--with-consumer=true`, default `true` in Compose):**
    - Reads `orders.naive.placed` using `kafka.NewReader` (no `idempotency_keys`) and writes directly to `shipments` in `dualguard_naive`.
  - `GET /healthz`: pings PostgreSQL.

**Done when:**
- Under normal network conditions, `POST http://localhost:8082/orders` creates both an `orders` row and a `shipments` row in `dualguard_naive`.
- With `CHAOS_CRASH_EVERY_N=5`, the 5th order commits to PostgreSQL and exits before publishing to Kafka, proving silent state divergence.

---

### Step 5: Containerization & Docker Compose Wiring (`deployments/`)

**What to do:**
- Create `deployments/Dockerfile` (multi-stage `golang:1.26-alpine` builder + `alpine:3.20` runtime with `ARG TARGET_PKG` and `CGO_ENABLED=0`).
- Update `deployments/docker-compose.yml`:
  - Mount `deployments/postgres/init.sql` into `postgres:/docker-entrypoint-initdb.d/01-init.sql`.
  - Add services:
    - `order-service` (port `8081:8081`, depends on healthy `postgres` + `kafka`)
    - `shipping-service` (port `8083:8083`, depends on healthy `postgres` + `kafka`)
    - `naive-service` (port `8082:8082`, depends on healthy `postgres` + `kafka`, connects to `dualguard_naive` & `orders.naive.placed`)
  - Ensure container-to-container network uses `kafka:29092` and `postgres:5432`, while host local dev (`go run`) continues using `localhost:9092` and `localhost:5432`.
- Update `Makefile` with `demo-up`, `demo-down`, `test-demo` targets.

**Done when:**
- `docker compose -f deployments/docker-compose.yml up -d --build --wait` brings up all 5 containers (`postgres`, `kafka`, `order-service`, `shipping-service`, `naive-service`) in `healthy` state.

---

### Step 6: Unit & Integration Tests (`demo/`)

**What to do:**
- Add fast unit tests (`demo/order-service/handler_test.go`, `demo/shipping-service/handler_test.go`, `demo/naive/handler_test.go` or `main_test.go`):
  - HTTP payload validation (`400` on invalid amount/customer_id), JSON decoding (`amount` and `total_amount`), and `OrderPlacedEvent` serialization round-trips.
  - Naive chaos drop/hook logic without requiring Docker.
- Add end-to-end integration test (`demo/demo_integration_test.go` with `//go:build integration`) OR verify via `docker compose up -d --build --wait` end-to-end suite:
  - **Resilient Happy Path:** `POST /orders` (`:8081`) -> verifies `orders` (1), `outbox_events` (`PUBLISHED`), `idempotency_keys` (1), and `shipments` (1) in `dualguard`.
  - **Naive Happy Path:** `POST /orders` (`:8082`) -> verifies `orders` (1) and `shipments` (1) in `dualguard_naive`.
  - **Naive Chaos Hook Proof:** triggers `CHAOS_CRASH_EVERY_N` / `CHAOS_DROP_RATE=1.0` on naive handler -> verifies `orders` committed (`1`) while `shipments` stays `0` (state divergence reproduced!).

**Done when:**
- `go build ./...` and `go test -v -count=1 ./...` pass across all packages (`pkg/*`, `internal/*`, `demo/*`).
- Full Docker Compose manual happy-path + chaos-hook check passes end-to-end.

---

## Implementation Order & Dependency Chain

```mermaid
flowchart TD
    S1["Step 1: Postgres Multi-DB Init<br/>& Domain Schemas"] --> S2["Step 2: Resilient<br/>Order Service"]
    S1 --> S3["Step 3: Resilient<br/>Shipping Service"]
    S1 --> S4["Step 4: Naive Service<br/>+ Chaos Hooks"]
    S2 --> S5["Step 5: Dockerfile &<br/>Docker Compose Wiring"]
    S3 --> S5
    S4 --> S5
    S5 --> S6["Step 6: Unit Tests &<br/>Compose E2E Verification"]
```

---

## Phase 4 Completion Checklist

| # | Criterion | Verification Command |
|---|---|---|
| 1 | All binaries and packages compile cleanly (`CGO_ENABLED=0`) | `go build ./...` |
| 2 | Unit tests pass across `pkg/*`, `internal/*`, and `demo/*` | `go test -v -count=1 ./...` |
| 3 | Full 5-container stack boots healthy (`postgres`, `kafka`, `order-service`, `shipping-service`, `naive-service`) | `docker compose -f deployments/docker-compose.yml up -d --build --wait` |
| 4 | Resilient `POST :8081/orders` writes `orders`, drains `outbox_events` to `PUBLISHED`, and creates 1 `shipments` + 1 `idempotency_keys` row | `curl` + `psql` query on `dualguard` |
| 5 | Naive `POST :8082/orders` creates `orders` + `shipments` under normal flow and loses events under chaos hook | `curl` + `psql` query on `dualguard_naive` |
| 6 | `README.md`, `docs/structure.md`, `docs/scalability.md`, and `docs/phases/explanation/phase-4.md` synced | Manual inspection |
