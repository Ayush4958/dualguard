# Phase 3: Idempotent Consumer SDK

## 1. Problem Statement
The Outbox pattern guarantees **at-least-once delivery**, which inherently introduces duplicate messages under failure conditions:
1. The relay publishes a batch to Kafka, but crashes before updating the row status to `PUBLISHED`. Upon restart, the relay re-reads and re-publishes the same events.
2. Kafka client retries cause duplicate broker receipts.
3. Consumer group rebalances cause uncommitted offsets to be re-read by another consumer instance.

Downstream consumers executing critical operations (e.g., deducting bank balances, charging credit cards, or generating shipment labels) will produce duplicate real-world side-effects if they do not handle duplicate events idempotently.

---

## 2. Technical Solution
DualGuard provides an Idempotent Consumer SDK (`pkg/consumer`) that converts at-least-once transport delivery into **exactly-once processing semantics**:
1. **Deduplication Store (`pkg/consumer/dedup_store.go`):** Tracks processed message IDs inside an `idempotency_keys` PostgreSQL table.
2. **Transactional Deduplication & Business Execution (`pkg/consumer/idempotent.go`):**
   - When a message arrives, the consumer opens a local database transaction.
   - It attempts to insert the event ID into `idempotency_keys` with a unique constraint.
   - If a unique violation occurs, the event is flagged as a duplicate. The consumer skips the business handler, commits the Kafka offset, and records a deduplication metric.
   - If the key is new, the consumer executes the user's business handler *within the same transaction* and commits both atomically.
3. If the consumer crashes during handler execution, the entire transaction rolls back, allowing a redelivery to be safely retried.

---

## 3. Deliverables
- `pkg/consumer/idempotent.go`: Core consumer loop wrapping `segmentio/kafka-go.Reader`.
- `pkg/consumer/dedup_store.go`: PostgreSQL-backed deduplication store interface and implementation.
- `pkg/consumer/handler.go`: User handler registration interface (`HandlerFunc`).
- `pkg/consumer/migrations/000002_create_idempotency_keys.up.sql`: DDL for consumer deduplication table.
- `pkg/consumer/idempotent_test.go`: Integration tests verifying duplicate suppression and atomic handler execution.

---

## 4. Manual Verification & Testing Expectations
To verify Phase 3 manually:
1. Start PostgreSQL and Kafka via Docker Compose.
2. Run consumer schema migrations:
   ```bash
   migrate -path pkg/consumer/migrations -database "postgres://postgres:postgres@localhost:5432/dualguard?sslmode=disable" up
   ```
3. Start the test consumer:
   ```bash
   go run ./scripts/run_test_consumer.go
   ```
4. Produce two Kafka messages with identical `id` fields (`"e9b46237-7cf4-44b4-a28a-773a4b9c5123"`) to the target topic.
5. **Expected Output & Assertions:**
   - Message 1 Log: `[Consumer] Processing event ID=e9b46237... Handler executed successfully. Transaction committed.`
   - Message 2 Log: `[Consumer] Duplicate event ID=e9b46237 detected. Skipping handler execution. Offset committed.`
   - Query Consumer Database:
     ```sql
     SELECT COUNT(*) FROM processed_orders WHERE event_id = 'e9b46237-7cf4-44b4-a28a-773a4b9c5123';
     SELECT COUNT(*) FROM idempotency_keys WHERE key = 'e9b46237-7cf4-44b4-a28a-773a4b9c5123';
     ```
     Both queries return exactly `1`. No duplicate business actions occurred.

---

## 5. High-Level Design (HLD)

```mermaid
sequenceDiagram
    autonumber
    participant Kafka as Apache Kafka
    participant Consumer as Idempotent Consumer (pkg/consumer)
    participant PG as PostgreSQL (Consumer DB)
    participant Handler as Business Handler

    Kafka->>Consumer: Fetch Message (Event ID = X)
    Consumer->>PG: BEGIN TRANSACTION
    Consumer->>PG: INSERT INTO idempotency_keys (key, handler) VALUES ('X', 'ShipmentHandler')
    alt Key Already Exists (Unique Violation)
        PG-->>Consumer: ERROR: duplicate key value
        Consumer->>PG: ROLLBACK
        Consumer->>Kafka: Commit Offset (Acknowledge Message)
        Note over Consumer: Skip Handler, Drop Duplicate
    else Key Is New
        PG-->>Consumer: Success (Row Inserted)
        Consumer->>Handler: Execute(tx, payload)
        Handler->>PG: INSERT INTO shipments (...)
        Handler-->>Consumer: Handler OK
        Consumer->>PG: COMMIT
        PG-->>Consumer: Tx Committed
        Consumer->>Kafka: Commit Offset
    end
```

---

## 6. Low-Level Design (LLD) & Future Scalability

### 6.1 Idempotency Table Schema
```sql
CREATE TABLE IF NOT EXISTS idempotency_keys (
    key VARCHAR(255) PRIMARY KEY,
    handler_name VARCHAR(128) NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    expires_at TIMESTAMPTZ NOT NULL
);

-- Fast cleanup index
CREATE INDEX idx_idempotency_keys_expires_at 
ON idempotency_keys (expires_at);
```

### 6.2 Consumer API Contract
```go
package consumer

import (
    "context"
    "github.com/jackc/pgx/v5"
    "dualguard/pkg/event"
)

type HandlerFunc func(ctx context.Context, tx pgx.Tx, evt event.Envelope) error

type Consumer interface {
    Register(eventType string, handler HandlerFunc)
    Start(ctx context.Context) error
    Close() error
}
```

### 6.3 Scalability & Evolution Hooks
- **Hybrid In-Memory / Redis Fast-Path Deduplication:** Under high ingestion rates (>50,000 msg/sec), inserting every message key into PostgreSQL causes write amplification on indexes. The SDK design permits plugging in a **Redis Bloom Filter** or Redis distributed cache front-line:
  $$\text{Redis GET } key \rightarrow \text{If hit, drop immediately} \rightarrow \text{If miss, fall back to transactional Postgres check.}$$
- **Time-To-Live (TTL) Pruning:** Deduplication records do not need indefinite storage. A configurable `DedupWindow` (e.g., 7 days) allows expired keys to be truncated via partition drops (`idempotency_keys_y2026_m11`) without row-by-row deletion overhead.
