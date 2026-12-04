# Phase 2 Explanation: Polling Relay Engine & Table Compaction

## 1. What Was Built
1. **Relay Configuration (`internal/relay/options.go`):** Config validation, functional options (`WithWorkerCount`, `WithBatchSize`, `WithBackoff`, `WithRetention`, `WithTopicResolver`), and SQL identifier sanitization (`pgx.Identifier.Sanitize()`).
2. **Non-Blocking Poller & Lease Reaper (`internal/relay/poller.go`):** Atomic batch claiming via `FOR UPDATE SKIP LOCKED`, chronological in-memory sorting, and `ReclaimStale` recovery for crashed `IN_FLIGHT` leases.
3. **Kafka Batch Publisher (`internal/relay/publisher.go`):** `segmentio/kafka-go` batch dispatcher configured with `&kafka.Hash{}` (partitioning on `aggregate_id`), `kafka.RequireAll`, header propagation, and per-message `kafka.WriteErrors` mapping.
4. **Status Marker (`internal/relay/marker.go`):** Batch `PUBLISHED` transitions and `pgx.Batch` retry updates implementing exponential backoff + jitter (`ComputeBackoff`) up to `MaxRetries` (`FAILED` dead-letter).
5. **Compaction Cleaner (`internal/relay/cleaner.go`):** Bounded-batch `DELETE` sweeper pruning expired `PUBLISHED` rows (`CleanOnce` and `Run`).
6. **Master Coordinator (`internal/relay/relay.go`):** Runs `WorkerCount` polling goroutines, a stale-lease reaper, and the background cleaner with graceful shutdown via `context.Context`.
7. **Schema & Infrastructure (`000002` migration + `deployments/docker-compose.yml`):** Adds `claimed_at`, `next_retry_at`, three tuned partial indexes (`pending`, `inflight`, `published`), and single-node KRaft Apache Kafka 3.8.1.
8. **CLI Daemon & Seeder (`cmd/relay/main.go`, `scripts/seed_outbox.go`):** Standalone relay binary and synthetic event seeder for end-to-end verification.
9. **Unit & Integration Suites (`internal/relay/relay_unit_test.go`, `relay_integration_test.go`):** Mocked unit tests plus Testcontainers PostgreSQL + Kafka integration tests (`-tags=integration`).

---

## 2. Why It Is Needed
Staging events in PostgreSQL guarantees local atomicity, but events still need reliable asynchronous delivery to Apache Kafka without tying API request latency or availability to the message broker.

A naive polling loop breaks under production failure modes:
1. **Row Contention & Double Dispatch:** Concurrent relay workers querying `WHERE status = 'PENDING'` claim the same rows or block on locks.
2. **Zombie `IN_FLIGHT` Rows:** Updating rows to `IN_FLIGHT` avoids holding database transactions open across Kafka I/O, but if a relay crashes (`SIGKILL`) mid-publish, rows remain stuck in `IN_FLIGHT` forever without lease expiration.
3. **Retry Spin-Loops & Partial Batch Failures:** Retrying immediately on every poll tick saturates logs and brokers; discarding an entire batch when only 1 of 50 messages fails causes needless duplicate deliveries.
4. **Outbox Table Bloat:** Retaining every `PUBLISHED` row degrades B-tree indexes over time unless expired rows are compacted safely.

---

## 3. How It Works Technically Under the Hood

### 3.1 Non-Blocking Claim + Chronological Re-Sort (`poller.go`)
Each worker claims a disjoint slice in one round trip:
```sql
WITH claimed AS (
    SELECT id
    FROM outbox_events
    WHERE status = 'PENDING' AND next_retry_at <= NOW()
    ORDER BY created_at ASC, id ASC
    LIMIT $1
    FOR UPDATE SKIP LOCKED
)
UPDATE outbox_events AS o
SET status = 'IN_FLIGHT', claimed_at = NOW()
FROM claimed
WHERE o.id = claimed.id
RETURNING o.id, o.aggregate_type, o.aggregate_id, o.event_type,
          o.payload, o.headers, o.created_at, o.retry_count;
```
Because PostgreSQL `UPDATE ... RETURNING` returns rows in physical update order rather than CTE order, `ClaimBatch` sorts the returned slice by `(CreatedAt, ID)` before passing it to Kafka so events for the same `aggregate_id` remain strictly ordered.

### 3.2 Crash Recovery via Stale Lease Reaping (`ReclaimStale`)
If a relay process crashes after claiming rows (`IN_FLIGHT`) and before marking them `PUBLISHED`, `claimed_at` ages past `ClaimTimeout`. Both startup and a periodic reaper run:
```sql
WITH stale AS (
    SELECT id
    FROM outbox_events
    WHERE status = 'IN_FLIGHT'
      AND claimed_at < NOW() - ($1::bigint * INTERVAL '1 millisecond')
    LIMIT $2
    FOR UPDATE SKIP LOCKED
)
UPDATE outbox_events AS o
SET status = 'PENDING', claimed_at = NULL
FROM stale
WHERE o.id = stale.id;
```
Backed by the tiny partial index `idx_outbox_events_inflight`, stale rows automatically re-enter the `PENDING` pool without touching normal rows.

### 3.3 Deterministic Partitioning & Partial Batch Handling (`publisher.go`)
- `kafka.Writer` in `segmentio/kafka-go` defaults to round-robin balancing if `Balancer` is omitted. DualGuard sets `Balancer: &kafka.Hash{}` with `Key: []byte(evt.AggregateID)` and `RequiredAcks: kafka.RequireAll` so all events for an aggregate hit the same Kafka partition after full-ISR replication.
- When `WriteMessages` returns `kafka.WriteErrors`, `PublishBatch` maps every index 1:1 into `[]PublishResult`: succeeded events become `PUBLISHED`, while only failed events enter backoff retry.

### 3.4 Graceful Shutdown & Post-ACK Safety (`relay.go`)
When `ctx` is canceled mid-batch after Kafka ACKs a write, `Relay` switches to `context.WithoutCancel(ctx)` bounded by `QueryTimeout` when calling `MarkPublished` / `MarkFailed`. This prevents SIGTERM from discarding broker-ACKed status updates and causing avoidable duplicate redeliveries on restart.

### 3.5 Bounded Compaction (`cleaner.go`)
Instead of an unbounded `DELETE` that locks pages and chokes autovacuum, `pgxCleaner` deletes `PUBLISHED` rows older than `RetentionTime` in capped `CleanBatchSize` chunks using `idx_outbox_events_published`, looping immediately while backlog remains and sleeping `CleanInterval` once caught up.
