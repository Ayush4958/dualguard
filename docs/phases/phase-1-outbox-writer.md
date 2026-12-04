# Phase 1: Foundation, Event Envelope & Outbox Writer

## 1. Problem Statement
In naive architectures, services update their internal state in a database and publish an event to an external broker sequentially. When a process crashes or network partition occurs between these two operations, the database commit stands, but the event is never published. Wrapping both in a distributed transaction (2PC) blocks database rows, couples availability to the message broker, and degrades throughput. Phase 1 guarantees local transactional atomicity: business mutations and event staging must succeed or fail together.

---

## 2. Technical Solution
DualGuard binds the application's business mutation to an outbox insertion using the same local database transaction. 
1. **Canonical Event Envelope (`pkg/event`):** Formats events into a strict envelope containing a time-sortable unique identifier (UUIDv7), aggregate metadata, event type, serialized payload, and W3C trace headers.
2. **Outbox Writer API (`pkg/outbox`):** Provides a `WithTransaction` boundary that passes an active `pgx.Tx` interface to the caller's business handler and automatically serializes and inserts the event envelope into an `outbox_events` table before issuing `COMMIT`.
3. If the business query fails, the outbox insert is rolled back. If the process crashes mid-transaction, PostgreSQL handles the transaction abort automatically.

---

## 3. Deliverables
- `pkg/event/envelope.go`: Event envelope struct, UUIDv7 generation, and header maps.
- `pkg/event/serializer.go`: JSON serialization interface and implementation.
- `pkg/outbox/writer.go`: Outbox writer implementation exposing `WithTransaction(ctx, fn)` and `Enqueue(ctx, tx, event)`.
- `pkg/outbox/options.go`: Configuration options (table name, default timeouts).
- `pkg/outbox/migrations/000001_create_outbox_table.up.sql`: PostgreSQL DDL for `outbox_events`.
- `pkg/outbox/migrations/000001_create_outbox_table.down.sql`: Rollback migration.
- `pkg/outbox/writer_test.go`: Unit and integration tests verifying commit and rollback atomicity.

---

## 4. Manual Verification & Testing Expectations
To verify Phase 1 manually:
1. Start PostgreSQL via Docker Compose (`docker compose up -d postgres`).
2. Run database migrations:
   ```bash
   migrate -path pkg/outbox/migrations -database "postgres://postgres:postgres@localhost:5432/dualguard?sslmode=disable" up
   ```
3. Run integration tests:
   ```bash
   go test -v -race ./pkg/outbox/...
   ```
4. **Expected Output:**
   - Test runs a transaction inserting a mock business row and calling `writer.Enqueue(...)`. Test asserts both the business row and the row in `outbox_events` exist with identical transaction timestamps.
   - Test simulates an error inside the business callback. Test queries both tables and asserts 0 rows were committed (atomic rollback verified).

---

## 5. High-Level Design (HLD)

```mermaid
sequenceDiagram
    autonumber
    participant App as Application Service
    participant Writer as Outbox Writer (pkg/outbox)
    participant PG as PostgreSQL (pgxpool)

    App->>Writer: WithTransaction(ctx, handler)
    Writer->>PG: BEGIN TRANSACTION
    Writer->>App: Invoke handler(tx)
    App->>PG: INSERT INTO orders (...)
    App->>Writer: Enqueue(tx, event)
    Writer->>Writer: Build Envelope (UUIDv7, JSON)
    Writer->>PG: INSERT INTO outbox_events (id, aggregate_id, payload, status)
    Writer->>PG: COMMIT
    PG-->>Writer: Tx Committed
    Writer-->>App: Success
```

---

## 6. Low-Level Design (LLD) & Future Scalability

### 6.1 Database Schema (`outbox_events`)
```sql
CREATE TABLE IF NOT EXISTS outbox_events (
    id UUID PRIMARY KEY,
    aggregate_type VARCHAR(255) NOT NULL,
    aggregate_id VARCHAR(255) NOT NULL,
    event_type VARCHAR(255) NOT NULL,
    payload JSONB NOT NULL,
    headers JSONB NOT NULL DEFAULT '{}'::jsonb,
    status VARCHAR(32) NOT NULL DEFAULT 'PENDING',
    retry_count INT NOT NULL DEFAULT 0,
    last_error TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    published_at TIMESTAMPTZ
);

-- Index specifically tuned for polling queries:
CREATE INDEX idx_outbox_events_pending 
ON outbox_events (created_at ASC) 
WHERE status = 'PENDING';
```

### 6.2 Core Go Interfaces & Structs
```go
package event

import (
    "time"
    "github.com/google/uuid"
)

type Envelope struct {
    ID            uuid.UUID         `json:"id"`
    AggregateType string            `json:"aggregate_type"`
    AggregateID   string            `json:"aggregate_id"`
    EventType     string            `json:"event_type"`
    Payload       []byte            `json:"payload"`
    Headers       map[string]string `json:"headers"`
    CreatedAt     time.Time         `json:"created_at"`
}
```

```go
package outbox

import (
    "context"
    "github.com/jackc/pgx/v5"
    "dualguard/pkg/event"
)

type Writer interface {
    WithTransaction(ctx context.Context, fn func(tx pgx.Tx) error) error
    Enqueue(ctx context.Context, tx pgx.Tx, evt event.Envelope) error
}
```

### 6.3 Scalability & Evolution Hooks
- **Table Partitioning (Future Scalability):** Under sustained 10,000+ writes/second, the `outbox_events` table will accumulate significant physical disk fragmentation. The schema is designed to transition directly to PostgreSQL declarative range partitioning by day:
  `PARTITION BY RANGE (created_at)`.
- **Zero-Allocation JSON Serialization:** The `payload` field accepts `[]byte` directly, enabling callers to use high-performance serialization formats (Protobuf, Avro, `easyjson`) without paying Go reflection overhead.
