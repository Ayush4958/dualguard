# Phase 2: Polling Relay Engine & Table Compaction

## 1. Problem Statement
Once events are committed to the `outbox_events` table, they must be transmitted to Apache Kafka asynchronously without blocking user-facing API threads. In naive polling systems, three distinct failures occur:
1. Multiple relay workers query the same pending rows simultaneously, leading to lock contention or redundant duplicate publishes.
2. Under broker degradation, relay workers crash or block indefinitely without exponential backoff.
3. The outbox table bloats over time into millions of published records, causing index degradation and slowing down polling queries.

---

## 2. Technical Solution
1. **Non-Blocking Row Claiming (`internal/relay/poller.go`):** The relay executes `SELECT id, aggregate_id, payload, headers FROM outbox_events WHERE status = 'PENDING' ORDER BY created_at ASC LIMIT $1 FOR UPDATE SKIP LOCKED`. This allows multiple relay goroutines or pods to poll concurrently without deadlocks or row contention.
2. **Batch Dispatcher (`internal/relay/publisher.go`):** Extracted records are batched and published to Kafka using `segmentio/kafka-go`. Messages use `aggregate_id` as the Kafka partition key to guarantee strict per-entity ordering.
3. **Status Marker (`internal/relay/marker.go`):** Upon receiving Kafka broker ACK, row states are updated to `PUBLISHED` with a timestamp (`published_at = NOW()`). Failed dispatches increment `retry_count` and record `last_error` with exponential backoff.
4. **Table Compaction Sweeper (`internal/relay/cleaner.go`):** A dedicated background sweeper executes periodic batch deletions (`DELETE FROM outbox_events WHERE id IN (SELECT id FROM outbox_events WHERE status = 'PUBLISHED' AND published_at < NOW() - INTERVAL '24 hours' LIMIT 1000)`) to ensure zero table bloat.

---

## 3. Deliverables
- `internal/relay/poller.go`: Poller interface and PostgreSQL `SKIP LOCKED` batch query implementation.
- `internal/relay/publisher.go`: Kafka publisher wrapping `kafka.Writer` with retry policy.
- `internal/relay/marker.go`: Status transition logic (`PENDING` $\rightarrow$ `PUBLISHED` or `FAILED`).
- `internal/relay/cleaner.go`: Background sweeper for expiring old published records.
- `internal/relay/relay.go`: Master coordinator managing worker lifecycle and graceful shutdown via `context.Context`.
- `internal/relay/relay_test.go`: Integration tests with real PostgreSQL and Kafka instances.

---

## 4. Manual Verification & Testing Expectations
To verify Phase 2 manually:
1. Ensure PostgreSQL and Kafka are running via Docker Compose (`docker compose up -d postgres kafka`).
2. Seed the database with 50 pending records:
   ```bash
   go run ./scripts/seed_outbox.go --count=50
   ```
3. Start the relay engine:
   ```bash
   go run ./cmd/relay/main.go
   ```
4. **Expected Output & Assertions:**
   - Console logs: `[Relay] Polled batch of 50 events. Publishing to Kafka topic 'order-events'... Batch published successfully in 28ms.`
   - Inspect Kafka topic using Kafka console consumer:
     ```bash
     docker exec -it kafka kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic order-events --from-beginning --max-messages 50
     ```
     50 valid JSON event envelopes are printed with matching UUIDs.
   - Query PostgreSQL:
     ```sql
     SELECT status, COUNT(*) FROM outbox_events GROUP BY status;
     ```
     Returns `PUBLISHED: 50`, `PENDING: 0`.

---

## 5. High-Level Design (HLD)

```mermaid
flowchart TD
    subgraph Storage["PostgreSQL Datastore"]
        OE[("outbox_events table")]
    end

    subgraph RelayProcess["Relay Engine Process"]
        subgraph Workers["Worker Pool (Goroutines)"]
            W1["Worker 1"]
            W2["Worker 2"]
        end
        PUB["Kafka Batch Publisher"]
        MARK["Status Marker"]
        SWP["Compaction Sweeper"]
    end

    subgraph Broker["Apache Kafka"]
        KT["Topic: Partitioned by aggregate_id"]
    end

    W1 -->|"SELECT ... FOR UPDATE SKIP LOCKED"| OE
    W2 -->|"SELECT ... FOR UPDATE SKIP LOCKED"| OE
    W1 --> PUB
    W2 --> PUB
    PUB -->|"Batch Dispatch"| KT
    KT -->>|"Broker ACK"| PUB
    PUB --> MARK
    MARK -->|"UPDATE status = 'PUBLISHED'"| OE
    SWP -->|"Periodic DELETE WHERE published_at < (NOW() - 24h)"| OE
```

---

## 6. Low-Level Design (LLD) & Future Scalability

### 6.1 Poller Batch Query
```sql
-- Non-blocking batch claim
UPDATE outbox_events
SET status = 'IN_FLIGHT'
WHERE id IN (
    SELECT id
    FROM outbox_events
    WHERE status = 'PENDING'
    ORDER BY created_at ASC
    LIMIT $1
    FOR UPDATE SKIP LOCKED
)
RETURNING id, aggregate_type, aggregate_id, event_type, payload, headers;
```

### 6.2 Worker Pool Architecture
```go
package relay

import (
    "context"
    "time"
    "github.com/jackc/pgx/v5/pgxpool"
    "github.com/segmentio/kafka-go"
)

type Config struct {
    BatchSize     int
    PollInterval  time.Duration
    WorkerCount   int
    RetentionTime time.Duration
}

type Relay struct {
    db     *pgxpool.Pool
    writer *kafka.Writer
    cfg    Config
}

func (r *Relay) Start(ctx context.Context) error {
    // Spawns r.cfg.WorkerCount goroutines running the poller loop
    // Spawns 1 background cleaner goroutine running the retention sweep
}
```

### 6.3 Scalability & Evolution Hooks
- **CDC Transition Path (Change Data Capture):** Polling incurs database read I/O even when no events are pending. As event ingestion exceeds 20,000 events/second, the poller can be substituted with PostgreSQL **Logical Replication Decoding** (`pgoutput` plugin). The relay tails the PostgreSQL Write-Ahead Log (WAL) directly, achieving sub-10ms delivery latency with zero polling overhead.
- **Dynamic Worker Balancing:** The `SKIP LOCKED` model enables zero-rebalance scaling: adding or removing relay instances requires no coordination protocol (unlike Kafka consumer group rebalances).
