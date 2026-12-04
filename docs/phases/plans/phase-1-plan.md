# Phase 1: Implementation Plan

## Overview
Phase 1 establishes the Go module, Docker infrastructure, canonical event envelope, and atomic outbox writer. Every subsequent phase depends on the contracts defined here.

---

## Implementation Steps

### Step 1: Initialize Go Module & Project Skeleton

**What to do:**
- Run `go mod init github.com/<username>/dualguard` in the project root.
- Create the base directory tree: `pkg/event/`, `pkg/outbox/`, `pkg/outbox/migrations/`, `internal/`, `deployments/`, `cmd/`.
- Add a root `Makefile` with initial targets: `make up`, `make down`, `make migrate-up`, `make migrate-down`, `make test`.
- Add a `.gitignore` for Go binaries, test cache, and IDE artifacts.

**Dependencies to install:**
```bash
go get github.com/jackc/pgx/v5
go get github.com/google/uuid
go get github.com/testcontainers/testcontainers-go
go get github.com/testcontainers/testcontainers-go/modules/postgres
go get github.com/golang-migrate/migrate/v4
```

**Done when:**
- `go build ./...` compiles with zero errors.
- Directory structure matches the `docs/structure.md` specification for Phase 1 deliverables.

---

### Step 2: Docker Compose — PostgreSQL Infrastructure

**What to do:**
- Create `deployments/docker-compose.yml` defining a single PostgreSQL 16 service.
- Expose port `5432` with credentials `postgres:postgres`, database name `dualguard`.
- Add a named volume for data persistence across restarts.
- Add a healthcheck using `pg_isready`.

**File:** `deployments/docker-compose.yml`
```yaml
services:
  postgres:
    image: postgres:16-alpine
    ports:
      - "5432:5432"
    environment:
      POSTGRES_USER: postgres
      POSTGRES_PASSWORD: postgres
      POSTGRES_DB: dualguard
    volumes:
      - pgdata:/var/lib/postgresql/data
    healthcheck:
      test: ["CMD-SHELL", "pg_isready -U postgres"]
      interval: 5s
      timeout: 3s
      retries: 5

volumes:
  pgdata:
```

**Done when:**
- `docker compose -f deployments/docker-compose.yml up -d` boots PostgreSQL.
- `psql -h localhost -U postgres -d dualguard -c "SELECT 1;"` returns `1`.

---

### Step 3: Outbox Table Migration

**What to do:**
- Create the `up` migration file defining the `outbox_events` table with all columns specified in the Phase 1 LLD: `id` (UUID PK), `aggregate_type`, `aggregate_id`, `event_type`, `payload` (JSONB), `headers` (JSONB), `status` (VARCHAR, default `PENDING`), `retry_count`, `last_error`, `created_at`, `published_at`.
- Create the partial index `idx_outbox_events_pending` on `(created_at ASC) WHERE status = 'PENDING'` for future relay polling performance.
- Create the corresponding `down` migration dropping the table.

**Files:**
- `pkg/outbox/migrations/000001_create_outbox_table.up.sql`
- `pkg/outbox/migrations/000001_create_outbox_table.down.sql`

**Done when:**
- `make migrate-up` applies the migration without errors.
- `\d outbox_events` in `psql` shows the correct schema with all columns and the partial index.
- `make migrate-down` drops the table cleanly.

---

### Step 4: Event Envelope Package (`pkg/event`)

**What to do:**
- Implement `pkg/event/envelope.go`:
  - Define the `Envelope` struct: `ID uuid.UUID`, `AggregateType string`, `AggregateID string`, `EventType string`, `Payload []byte`, `Headers map[string]string`, `CreatedAt time.Time`.
  - Implement a constructor `New(aggregateType, aggregateID, eventType string, payload []byte) Envelope` that auto-generates a UUIDv7 and sets `CreatedAt` to `time.Now().UTC()`.
  - Implement `WithHeader(key, value string) Envelope` for trace context injection.
- Implement `pkg/event/serializer.go`:
  - Define a `Serializer` interface: `Marshal(v any) ([]byte, error)` and `Unmarshal(data []byte, v any) error`.
  - Provide a `JSONSerializer` struct implementing the interface using `encoding/json`.
- Implement `pkg/event/envelope_test.go`:
  - Test UUIDv7 generation produces valid, time-sortable UUIDs.
  - Test JSON round-trip serialization preserves all fields.
  - Test `WithHeader` correctly appends headers without mutation.

**Key design decisions:**
- `Payload` is `[]byte`, not a generic interface. Callers serialize their domain types before constructing the envelope. This avoids runtime reflection inside the library and keeps the wire format explicit.
- UUIDv7 (RFC 9562) encodes millisecond-precision timestamps in the first 48 bits, making primary key index inserts append-only and naturally chronologically sorted.

**Done when:**
- `go test -v -race ./pkg/event/...` passes all tests.
- An envelope round-trips through JSON without data loss.

---

### Step 5: Outbox Writer Implementation (`pkg/outbox`)

**What to do:**
- Implement `pkg/outbox/options.go`:
  - Define `Config` struct: `TableName string` (default `"outbox_events"`), `QueryTimeout time.Duration` (default `5s`).
  - Implement `WithTableName(name string) Option` and `WithQueryTimeout(d time.Duration) Option` functional options.
- Implement `pkg/outbox/writer.go`:
  - Define the `Writer` interface:
    ```go
    type Writer interface {
        WithTransaction(ctx context.Context, fn func(tx pgx.Tx) error) error
        Enqueue(ctx context.Context, tx pgx.Tx, evt event.Envelope) error
    }
    ```
  - Implement `pgxWriter` struct holding a `*pgxpool.Pool` and `Config`.
  - `WithTransaction` implementation:
    1. Acquires a connection from the pool.
    2. Opens a transaction via `pool.Begin(ctx)`.
    3. Invokes the caller's `fn(tx)`.
    4. If `fn` returns `nil`, commits; otherwise rolls back and returns the error.
    5. Defers `tx.Rollback(ctx)` as a safety net (no-op after commit).
  - `Enqueue` implementation:
    1. Validates the envelope (non-empty `AggregateType`, `AggregateID`, `EventType`).
    2. Serializes `Headers` map to JSONB bytes.
    3. Executes `INSERT INTO <table_name> (id, aggregate_type, aggregate_id, event_type, payload, headers, status, retry_count, created_at) VALUES ($1, $2, $3, $4, $5, $6, 'PENDING', 0, $7)` using the provided `tx`.
    4. Returns any database error directly (constraint violations, connection drops).

**Critical contract:** `Enqueue` does NOT commit or begin its own transaction. It operates on the `pgx.Tx` the caller passes in. The caller controls the transaction boundary via `WithTransaction`. This is the fundamental atomicity guarantee — the business insert and the outbox insert live in the same `BEGIN ... COMMIT` block.

**Done when:**
- `NewWriter(pool, opts...)` returns a configured writer without errors.
- Calling `Enqueue` outside a transaction panics or returns a clear error.

---

### Step 6: Integration Tests (`pkg/outbox`)

**What to do:**
- Implement `pkg/outbox/writer_test.go` using `testcontainers-go` to spin up a real PostgreSQL instance per test suite run:
  - **Test: `TestAtomicCommit`**
    1. Create a temporary `test_orders` table alongside `outbox_events`.
    2. Call `writer.WithTransaction(ctx, func(tx) { INSERT INTO test_orders; writer.Enqueue(tx, event) })`.
    3. Assert: `SELECT COUNT(*) FROM test_orders` = 1.
    4. Assert: `SELECT COUNT(*) FROM outbox_events` = 1.
    5. Assert: Both rows have matching `aggregate_id`.
    6. Assert: Outbox row `status` = `'PENDING'`.
  - **Test: `TestAtomicRollback`**
    1. Call `writer.WithTransaction(ctx, func(tx) { INSERT INTO test_orders; writer.Enqueue(tx, event); return errors.New("simulated failure") })`.
    2. Assert: `SELECT COUNT(*) FROM test_orders` = 0.
    3. Assert: `SELECT COUNT(*) FROM outbox_events` = 0.
    4. Assert: `WithTransaction` returned the simulated error.
  - **Test: `TestEnqueueValidation`**
    1. Create an envelope with empty `AggregateType`.
    2. Assert: `Enqueue` returns a validation error without executing SQL.
  - **Test: `TestMultipleEnqueuesInSingleTransaction`**
    1. Inside one `WithTransaction`, call `Enqueue` three times with different events.
    2. Assert: `SELECT COUNT(*) FROM outbox_events` = 3 after commit.
    3. Simulate error after second enqueue — assert all 3 insertions are rolled back (count = 0).
  - **Test: `TestEnvelopeFieldPersistence`**
    1. Enqueue an event with specific headers (`traceparent`, `custom-header`).
    2. Read the row back from `outbox_events`.
    3. Assert: `payload` JSONB matches input bytes exactly.
    4. Assert: `headers` JSONB deserializes to the original map.

**Done when:**
- `go test -v -race -count=1 ./pkg/outbox/...` passes all 5 tests against a real PostgreSQL container.
- Tests are fully isolated — each run starts and destroys its own container.

---

## Implementation Order & Dependency Chain

```mermaid
flowchart TD
    S1["Step 1: Go Module Init<br/>& Directory Skeleton"] --> S2["Step 2: Docker Compose<br/>(PostgreSQL)"]
    S2 --> S3["Step 3: Outbox Table<br/>SQL Migrations"]
    S1 --> S4["Step 4: Event Envelope<br/>(pkg/event)"]
    S3 --> S5["Step 5: Outbox Writer<br/>(pkg/outbox)"]
    S4 --> S5
    S5 --> S6["Step 6: Integration Tests<br/>(Testcontainers)"]
    S2 --> S6
```

- Steps 1–2 and Step 4 can be done **in parallel** (no dependencies between module init, Docker infra, and the event package).
- Steps 3 and 5 depend on Step 2 (need PostgreSQL schema before the writer can target it).
- Step 5 depends on Step 4 (writer consumes `event.Envelope`).
- Step 6 depends on everything above.

---

## Phase 1 Completion Checklist

| # | Criterion | Verification Command |
|---|---|---|
| 1 | Go module compiles cleanly | `go build ./...` |
| 2 | PostgreSQL boots via Docker Compose | `docker compose -f deployments/docker-compose.yml up -d` |
| 3 | Migrations apply and rollback without errors | `make migrate-up && make migrate-down && make migrate-up` |
| 4 | Event envelope unit tests pass | `go test -v -race ./pkg/event/...` |
| 5 | Outbox writer integration tests pass (atomic commit) | `go test -v -race -count=1 ./pkg/outbox/...` |
| 6 | Outbox writer integration tests pass (atomic rollback) | Same as above — `TestAtomicRollback` |
| 7 | Multiple enqueues in one transaction verified | Same as above — `TestMultipleEnqueuesInSingleTransaction` |
| 8 | Envelope field round-trip through PostgreSQL JSONB verified | Same as above — `TestEnvelopeFieldPersistence` |

**Phase 1 is DONE when all 8 criteria pass in a single clean run on a fresh environment (`docker compose down -v && docker compose up -d && make migrate-up && go test -v -race ./...`).**
