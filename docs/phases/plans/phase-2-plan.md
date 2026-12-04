# Phase 2: Implementation Plan

## Overview
Phase 2 builds the asynchronous **Polling Relay Engine & Table Compaction** layer (`internal/relay/`), adds Apache Kafka 3.x (KRaft mode) to local Docker infrastructure, and delivers a runnable relay binary + seed script for end-to-end verification against real PostgreSQL and Kafka.

---

## Key Architectural Corrections Over Initial Phase 2 Spec
Reviewing the Phase 2 design doc (`phase-2-relay-engine.md`) surfaces three failure modes that must be solved explicitly in this plan:
1. **Zombie `IN_FLIGHT` Rows on Relay Crash:** Flipping rows to `IN_FLIGHT` in a committed `UPDATE` prevents holding DB transactions open across Kafka network calls, **but** a `SIGKILL` mid-publish would strand rows in `IN_FLIGHT` forever. **Fix:** Add `claimed_at TIMESTAMPTZ` in migration `000002` and run a stale-lease reaper that resets `IN_FLIGHT` rows older than `ClaimTimeout` back to `PENDING`.
2. **Spin-Loop Retries on Broker Outage:** Leaving failed rows as `PENDING` without a backoff timestamp causes tight polling spin-loops every `PollInterval`. **Fix:** Add `next_retry_at TIMESTAMPTZ NOT NULL DEFAULT NOW()` in migration `000002`, updating it with exponential backoff + jitter on publish failures and transitioning to `FAILED` once `MaxRetries` is exceeded.
3. **Kafka Partition Ordering & Partial Batch Errors:** `segmentio/kafka-go`'s `kafka.Writer` defaults to round-robin balancing (which breaks per-aggregate ordering), and batch `WriteMessages` can partially succeed (`kafka.WriteErrors`). **Fix:** Explicitly set `Balancer: &kafka.Hash{}` + `RequiredAcks: kafka.RequireAll`, and parse `kafka.WriteErrors` per message so ACKed messages become `PUBLISHED` while only failed messages retry.

---

## Implementation Steps

### Step 1: Add Kafka Client & Testcontainers Dependencies

**What to do:**
- Add `segmentio/kafka-go` and `testcontainers-go/modules/kafka` to `go.mod`.

**Dependencies to install:**
```bash
go get github.com/segmentio/kafka-go
go get github.com/testcontainers/testcontainers-go/modules/kafka
```

**Done when:**
- `go.mod` resolves without conflicts and `go build ./...` succeeds.

---

### Step 2: Docker Compose — Add Apache Kafka (KRaft Mode)

**What to do:**
- Update `deployments/docker-compose.yml` to add an Apache Kafka 3.x container (`apache/kafka:3.8.1` or `confluentinc/cp-kafka` in KRaft mode — zero ZooKeeper required).
- Configure dual listeners:
  - Internal Docker listener (`kafka:29092`) for container-to-container traffic.
  - External host listener (`localhost:9092`) so `go run ./cmd/relay/main.go` and local tools connect seamlessly.
- Add a Kafka healthcheck (`kafka-broker-api-versions.sh` or TCP/topics check) and auto-create `order-events` (e.g., 3 partitions) on boot or via init configuration.

**Done when:**
- `docker compose -f deployments/docker-compose.yml up -d --wait` brings up both `postgres` and `kafka` healthy.
- Host processes can connect to `localhost:9092` and `localhost:5432`.

---

### Step 3: Migration `000002` — Relay Leases, Retry Backoff & Compaction Indexes

**What to do:**
- Create `pkg/outbox/migrations/000002_add_relay_columns_and_indexes.up.sql` and `.down.sql`:
  - `ALTER TABLE outbox_events ADD COLUMN claimed_at TIMESTAMPTZ;`
  - `ALTER TABLE outbox_events ADD COLUMN next_retry_at TIMESTAMPTZ NOT NULL DEFAULT NOW();`
  - Replace/augment polling index with `idx_outbox_events_pending` on `(next_retry_at ASC, created_at ASC) WHERE status = 'PENDING'` (or keep `created_at` order + retry index).
  - Add tiny partial index `idx_outbox_events_inflight` on `(claimed_at ASC) WHERE status = 'IN_FLIGHT'` for fast stale-lease recovery.
  - Add partial index `idx_outbox_events_published` on `(published_at ASC) WHERE status = 'PUBLISHED'` so the compaction cleaner avoids full table scans.
- Verify Phase 1's `pkg/outbox/writer.go` remains 100% compatible (since `claimed_at` defaults to `NULL` and `next_retry_at` defaults to `NOW()`).

**Files:**
- `pkg/outbox/migrations/000002_add_relay_columns_and_indexes.up.sql`
- `pkg/outbox/migrations/000002_add_relay_columns_and_indexes.down.sql`

**Done when:**
- `make migrate-up` applies `000001` and `000002` cleanly, and `make migrate-down` reverses both without errors.
- Phase 1 `pkg/outbox` integration tests still pass unchanged.

---

### Step 4: Relay Configuration & Options (`internal/relay/options.go`)

**What to do:**
- Define `Config` struct and functional `Option` setters:
  - `TableName string` (default `"outbox_events"`)
  - `DefaultTopic string` (default `"order-events"`)
  - `TopicResolver func(evt event.Envelope) string` (defaults to returning `DefaultTopic`)
  - `BatchSize int` (default `100`)
  - `WorkerCount int` (default `4`)
  - `PollInterval time.Duration` (default `100ms`)
  - `QueryTimeout time.Duration` (default `5s`)
  - `PublishTimeout time.Duration` (default `10s`)
  - `ClaimTimeout time.Duration` (default `30s` — lease duration before stale `IN_FLIGHT` rows are reclaimed)
  - `MaxRetries int` (default `10`)
  - `BaseBackoff time.Duration` (default `500ms`)
  - `MaxBackoff time.Duration` (default `30s`)
  - `RetentionTime time.Duration` (default `24h`)
  - `CleanInterval time.Duration` (default `1m`)
  - `CleanBatchSize int` (default `1000`)
- Validate configuration values and sanitize `TableName` with `pgx.Identifier.Sanitize()`.

**Done when:**
- `DefaultConfig()` and functional options validate boundaries (e.g., `BatchSize > 0`, `WorkerCount > 0`, valid table name).

---

### Step 5: Non-Blocking Poller & Stale Lease Reaper (`internal/relay/poller.go`)

**What to do:**
- Define `Poller` interface:
  ```go
  type OutboxRecord struct {
      Envelope   event.Envelope
      RetryCount int
  }

  type Poller interface {
      ClaimBatch(ctx context.Context, limit int) ([]OutboxRecord, error)
      ReclaimStale(ctx context.Context, claimTimeout time.Duration) (int64, error)
  }
  ```
- Implement `pgxPoller` executing the atomic non-blocking claim query:
  ```sql
  UPDATE outbox_events
  SET status = 'IN_FLIGHT', claimed_at = NOW()
  WHERE id IN (
      SELECT id
      FROM outbox_events
      WHERE status = 'PENDING' AND next_retry_at <= NOW()
      ORDER BY created_at ASC
      LIMIT $1
      FOR UPDATE SKIP LOCKED
  )
  RETURNING id, aggregate_type, aggregate_id, event_type, payload, headers, created_at, retry_count;
  ```
- Implement `ReclaimStale` to reset crashed leases:
  ```sql
  UPDATE outbox_events
  SET status = 'PENDING', claimed_at = NULL
  WHERE id IN (
      SELECT id
      FROM outbox_events
      WHERE status = 'IN_FLIGHT' AND claimed_at < NOW() - $1::interval
      LIMIT $2
      FOR UPDATE SKIP LOCKED
  );
  ```

**Note on concurrency:** Multiple relay workers run `ClaimBatch` concurrently. `FOR UPDATE SKIP LOCKED` ensures Worker A and Worker B claim completely disjoint row batches without waiting on each other.

**Done when:**
- Concurrent calls to `ClaimBatch` across goroutines return zero overlapping event IDs.
- Stale `IN_FLIGHT` rows past `ClaimTimeout` return to `PENDING` on `ReclaimStale`.

---

### Step 6: Kafka Batch Publisher (`internal/relay/publisher.go`)

**What to do:**
- Define `Publisher` interface returning per-record results so partial batch failures are tracked accurately:
  ```go
  type PublishResult struct {
      EventID uuid.UUID
      Err     error
  }

  type Publisher interface {
      PublishBatch(ctx context.Context, records []OutboxRecord) ([]PublishResult, error)
      Close() error
  }
  ```
- Implement `kafkaPublisher` wrapping `*kafka.Writer`:
  - `Addr: kafka.TCP(brokers...)`
  - `Balancer: &kafka.Hash{}` (guarantees identical `aggregate_id` keys always hash to the same Kafka partition).
  - `RequiredAcks: kafka.RequireAll` (durability guarantee before marking `PUBLISHED`).
  - `AllowAutoTopicCreation: true`
- Message construction per `OutboxRecord`:
  - `Topic`: resolved via `TopicResolver(rec.Envelope)`.
  - `Key`: `[]byte(rec.Envelope.AggregateID)`.
  - `Value`: JSON-serialized `event.Envelope` (using `event.JSONSerializer`).
  - `Headers`: all entries from `rec.Envelope.Headers` (preserving W3C `traceparent` for Phase 6) plus envelope metadata (`x-event-id`, `x-event-type`, `x-aggregate-type`, `x-aggregate-id`).
- Handle `kafka.WriteErrors`: map individual message errors into `[]PublishResult` so already-ACKed messages in a partially failed batch are still marked `PUBLISHED`.

**Done when:**
- Published Kafka messages preserve `aggregate_id` key ordering, headers, and valid JSON `event.Envelope` payloads.
- Partial `kafka.WriteErrors` and full-batch errors map cleanly to `[]PublishResult`.

---

### Step 7: Status Marker & Compaction Cleaner (`internal/relay/marker.go`, `cleaner.go`)

**What to do:**
- Implement `internal/relay/marker.go`:
  - Define `Marker` interface:
    ```go
    type FailureUpdate struct {
        EventID    uuid.UUID
        RetryCount int
        Err        error
    }

    type Marker interface {
        MarkPublished(ctx context.Context, ids []uuid.UUID) error
        MarkFailed(ctx context.Context, failures []FailureUpdate) error
    }
    ```
  - `MarkPublished`: batch `UPDATE outbox_events SET status = 'PUBLISHED', published_at = NOW(), claimed_at = NULL, last_error = NULL WHERE id = ANY($1)`.
  - `MarkFailed`: calculate exponential backoff with bounded jitter (`min(MaxBackoff, BaseBackoff * 2^retryCount) + jitter`). If `retryCount + 1 >= MaxRetries`, transition to `status = 'FAILED'`; otherwise set `status = 'PENDING'`, increment `retry_count`, record `last_error`, clear `claimed_at`, and set `next_retry_at = NOW() + backoff`.
- Implement `internal/relay/cleaner.go`:
  - Define `Cleaner` interface with `CleanOnce(ctx context.Context) (int64, error)` and `Run(ctx context.Context)`.
  - Execute bounded batch deletion to avoid WAL spikes and autovacuum starvation:
    ```sql
    DELETE FROM outbox_events
    WHERE id IN (
        SELECT id
        FROM outbox_events
        WHERE status = 'PUBLISHED' AND published_at < NOW() - $1::interval
        LIMIT $2
    );
    ```
  - If deleted rows == `CleanBatchSize`, loop immediately until caught up before sleeping for `CleanInterval`.

**Done when:**
- `MarkPublished` transitions rows cleanly; `MarkFailed` enforces backoff and dead-letter transition at `MaxRetries`.
- `CleanOnce` purges expired `PUBLISHED` rows while preserving `PENDING`, `IN_FLIGHT`, `FAILED`, and unexpired `PUBLISHED` rows.

---

### Step 8: Master Relay Coordinator (`internal/relay/relay.go`)

**What to do:**
- Implement `Relay` coordinator tying `Poller`, `Publisher`, `Marker`, and `Cleaner` together:
  - `New(pool *pgxpool.Pool, brokers []string, opts ...Option) (*Relay, error)` and `NewWithDeps(...)` (dependency-injected constructor for unit tests).
  - `Start(ctx context.Context) error`:
    - Spawns `WorkerCount` polling worker goroutines.
    - Spawns 1 background stale-lease reaper goroutine (runs every `ClaimTimeout / 2`).
    - Spawns 1 background compaction cleaner goroutine (runs every `CleanInterval`).
    - Uses `errgroup` or `sync.WaitGroup` to coordinate graceful shutdown: when `ctx` cancels, workers finish their active in-flight batch mark before exiting, then `Publisher.Close()` runs.
  - Single worker cycle:
    1. `ClaimBatch` -> if 0 rows, sleep `PollInterval` (interruptible via `select { case <-ctx.Done(): ... case <-timer.C: ... }`). If full batch (`len == BatchSize`), poll immediately without sleeping to drain backlogs rapidly.
    2. `PublishBatch` -> split results into `publishedIDs` and `failures`.
    3. `MarkPublished` / `MarkFailed` (using `context.WithoutCancel(ctx)` with `QueryTimeout` so an ACKed publish still gets marked `PUBLISHED` during graceful shutdown!).

**Critical shutdown detail:** Using `context.WithoutCancel(ctx)` when calling `MarkPublished` right after `PublishBatch` succeeds prevents unnecessary duplicate deliveries on graceful SIGTERM.

**Done when:**
- `Start(ctx)` runs until `ctx` is canceled, drains active worker batches cleanly, closes the Kafka writer, and returns nil (or first fatal setup error).

---

### Step 9: Unit Tests & Container Integration Tests (`internal/relay/`)

**What to do:**
- Implement `internal/relay/relay_unit_test.go` (fast, zero Docker):
  - `TestConfigAndOptions_Validation`: defaults, option overrides, invalid table/broker checks.
  - `TestComputeBackoff`: exponential progression capped at `MaxBackoff` + non-negative jitter.
  - `TestRelayLoop_PartialBatchFailure`: mock `Poller`/`Publisher`/`Marker` where 3 of 5 messages succeed and 2 fail with `kafka.WriteErrors`; assert 3 passed to `MarkPublished` and 2 passed to `MarkFailed`.
  - `TestRelay_GracefulShutdown`: cancel context mid-flight and verify active mark finishes cleanly without goroutine leaks.
- Implement `internal/relay/relay_integration_test.go` (`//go:build integration`, `TestMain` booting real PostgreSQL 16 + Kafka containers):
  - `TestRelay_EndToEndDispatch`: insert 50 events via Phase 1 `outbox.Writer`, start `Relay`, verify all 50 rows become `PUBLISHED` and 50 valid `event.Envelope` messages arrive in Kafka.
  - `TestRelay_ConcurrentWorkersNoDuplicates`: insert 200 events, run `Relay` with `WorkerCount: 8`, verify exactly 200 unique event IDs published to Kafka (zero double claims under `SKIP LOCKED`).
  - `TestRelay_PerAggregatePartitionOrdering`: insert 20 sequential events for `ord-ordered-1` and 20 for `ord-ordered-2`, verify all events for the same `aggregate_id` land on the same Kafka partition in exact creation order.
  - `TestRelay_StaleInFlightRecovery`: insert rows pre-marked `IN_FLIGHT` with `claimed_at = NOW() - 1 minute`, verify `ReclaimStale` resets them to `PENDING` and the relay publishes them.
  - `TestRelay_RetryBackoffAndDeadLetter`: point relay to unreachable Kafka port, verify `retry_count` increments, `next_retry_at` moves into the future, `last_error` populates, and `status` transitions to `'FAILED'` at `MaxRetries`; then verify recovery when Kafka is reachable.
  - `TestCleaner_PurgesExpiredOnly`: insert expired `PUBLISHED`, fresh `PUBLISHED`, and `PENDING` rows; run `CleanOnce` and verify only expired `PUBLISHED` rows are deleted.

**Done when:**
- `go test -v -count=1 ./...` passes all unit tests cleanly in $< 2$ seconds.
- `go test -v -tags=integration -race -count=1 ./...` passes both `pkg/outbox` and `internal/relay` integration suites against real containers.

---

### Step 10: Relay Binary, Seed Script & Manual Verification Tooling

**What to do:**
- Implement `cmd/relay/main.go`: CLI/daemon entrypoint reading env vars (`DATABASE_URL`, `KAFKA_BROKERS`, `KAFKA_TOPIC`, `WORKER_COUNT`, `BATCH_SIZE`, `POLL_INTERVAL`, `RETENTION_TIME`) with structured logging and `SIGINT`/`SIGTERM` graceful shutdown.
- Implement `scripts/seed_outbox.go`: CLI tool (`--count=50`, `--topic=order-events`, `--db=...`) that uses Phase 1's `pkg/outbox.Writer` to seed realistic `OrderPlaced` events inside transactions.
- Update `Makefile`: add `run-relay`, `seed-outbox`, `test-relay` targets, and update `MIGRATIONS_PATH` / `up` / `down` to cover PostgreSQL + Kafka.
- Update `docs/structure.md` and `docs/scalability.md` (Milestone 2 status) + populate `docs/phases/explanation/phase-2.md` after verification passes.

**Done when:**
- Manual verification flow (`make up`, `make migrate-up`, `go run ./scripts/seed_outbox.go --count=50`, `go run ./cmd/relay/main.go`) drains all 50 rows to `PUBLISHED` and 50 JSON envelopes appear in Kafka.

---

## Implementation Order & Dependency Chain

```mermaid
flowchart TD
    S1["Step 1: Go Dependencies<br/>(kafka-go + testcontainers)"] --> S2["Step 2: Docker Compose<br/>(PostgreSQL + Kafka KRaft)"]
    S1 --> S4["Step 4: Relay Config<br/>& Options"]
    S2 --> S3["Step 3: Migration 000002<br/>(claimed_at, next_retry_at, indexes)"]
    S3 --> S5["Step 5: Poller &<br/>Stale Lease Reaper"]
    S4 --> S5
    S4 --> S6["Step 6: Kafka Batch<br/>Publisher"]
    S3 --> S7["Step 7: Status Marker<br/>& Compaction Cleaner"]
    S4 --> S7
    S5 --> S8["Step 8: Relay<br/>Coordinator"]
    S6 --> S8
    S7 --> S8
    S8 --> S9["Step 9: Unit & Container<br/>Integration Tests"]
    S8 --> S10["Step 10: cmd/relay, Seed Script<br/>& Docs Sync"]
    S9 --> S10
```

---

## Phase 2 Completion Checklist

| # | Criterion | Verification Command |
|---|---|---|
| 1 | Go module compiles cleanly with `kafka-go` | `go build ./...` |
| 2 | PostgreSQL + Kafka KRaft boot healthy together | `docker compose -f deployments/docker-compose.yml up -d --wait` |
| 3 | Migrations `000001` & `000002` apply and roll back cleanly | `make migrate-up && make migrate-down && make migrate-up` |
| 4 | Fast unit tests pass (no Docker required) | `go test -v -count=1 ./...` |
| 5 | Full `-race` integration suite passes (`pkg/outbox` + `internal/relay`) | `go test -v -tags=integration -race -count=1 ./...` |
| 6 | Manual end-to-end seed + relay drains 50 events to Kafka | `go run ./scripts/seed_outbox.go --count=50` + `go run ./cmd/relay/main.go` |
| 7 | `docs/scalability.md` & `docs/phases/explanation/phase-2.md` updated | Manual inspection after Step 10 |
