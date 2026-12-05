# Phase 3: Implementation Plan

## Overview
Phase 3 builds the **Idempotent Consumer SDK** (`pkg/consumer`), converting the relay's at-least-once Kafka delivery into **exactly-once processing semantics**. It intercepts incoming `event.Envelope` messages, deduplicates via PostgreSQL within the same local ACID transaction as business logic, commits Kafka offsets only after durable DB commits, and prunes expired idempotency keys.

---

## Key Architectural Corrections Over Initial Phase 3 Spec
Reviewing `phase-3-idempotent-consumer.md` against real PostgreSQL and `segmentio/kafka-go` behavior surfaces four critical flaws this plan solves upfront:
1. **Handler-Scoped Composite Primary Key (`(key, handler_name)`):** A single `PRIMARY KEY (key)` on `idempotency_keys` breaks whenever two independent handlers or consumer groups consume the same event ID against a shared database (the second handler gets falsely dropped as a duplicate). **Fix:** Use `PRIMARY KEY (key, handler_name)` (where `handler_name` defaults to `<group_id>:<event_type>`).
2. **`ON CONFLICT DO NOTHING` Instead of Constraint Exception Rollbacks:** Relying on PostgreSQL unique violation errors (`23505`) aborts the active transaction and floods server logs on every duplicate. **Fix:** Use `INSERT INTO idempotency_keys (...) VALUES (...) ON CONFLICT (key, handler_name) DO NOTHING`. PostgreSQL naturally serializes concurrent transactions racing on the same key and returns `RowsAffected() == 1` only to the single winner.
3. **`FetchMessage` + `CommitMessages` Instead of `ReadMessage`:** `kafka-go`'s `Reader.ReadMessage` auto-commits offsets before user handlers run when `GroupID` is set. A crash mid-handler would drop the event forever. **Fix:** Explicitly separate `FetchMessage(ctx)` $\rightarrow$ PostgreSQL transaction (`Claim` + `Handler` + `Commit`) $\rightarrow$ `CommitMessages(ctx, msg)` with `CommitInterval: 0`.
4. **Isolated Migration State Table:** Running `pkg/consumer/migrations` alongside `pkg/outbox/migrations` against the same local `dualguard` database would collide on `golang-migrate`'s default `schema_migrations` table. **Fix:** Version `pkg/consumer/migrations/000001_create_idempotency_keys.*` independently and use `x-migrations-table=consumer_schema_migrations` in `Makefile`.

---

## Implementation Steps

### Step 1: Consumer Schema Migration (`pkg/consumer/migrations/`)

**What to do:**
- Create `pkg/consumer/migrations/000001_create_idempotency_keys.up.sql` and `.down.sql`:
  ```sql
  CREATE TABLE IF NOT EXISTS idempotency_keys (
      key          VARCHAR(255) NOT NULL,
      handler_name VARCHAR(255) NOT NULL,
      created_at   TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
      expires_at   TIMESTAMPTZ  NOT NULL,
      PRIMARY KEY (key, handler_name)
  );

  CREATE INDEX IF NOT EXISTS idx_idempotency_keys_expires_at
  ON idempotency_keys (expires_at ASC);
  ```
- Update `Makefile` with `migrate-consumer-up` and `migrate-consumer-down` using `?sslmode=disable&x-migrations-table=consumer_schema_migrations`.

**Done when:**
- `make migrate-consumer-up` and `make migrate-consumer-down` apply and roll back cleanly without interfering with `outbox_events` or `schema_migrations`.

---

### Step 2: Consumer Configuration & Options (`pkg/consumer/options.go`)

**What to do:**
- Define `Config` struct and functional `Option` setters:
  - `TableName string` (default `"idempotency_keys"`)
  - `DedupWindow time.Duration` (default `72 * time.Hour`)
  - `CleanInterval time.Duration` (default `5 * time.Minute`)
  - `CleanBatchSize int` (default `1000`)
  - `QueryTimeout time.Duration` (default `5 * time.Second`)
  - `CommitTimeout time.Duration` (default `5 * time.Second`)
  - `HandlerTimeout time.Duration` (default `30 * time.Second`)
  - `MaxRetries int` (default `5` — transient handler error retries before invoking dead-letter/fail policy)
  - `RetryBackoff time.Duration` (default `250 * time.Millisecond`)
  - `IgnoreUnknownEvents bool` (default `false`)
  - `DeadLetterHandler DeadLetterHandler` (optional hook for malformed messages or exhausted retries)
  - `Logger *slog.Logger` (default `slog.Default()`)
- Validate all bounds and sanitize `TableName` with `pgx.Identifier.Sanitize()`.

**Done when:**
- `DefaultConfig()` passes validation and invalid option inputs return explicit configuration errors.

---

### Step 3: Handler Contracts (`pkg/consumer/handler.go`)

**What to do:**
- Define exported types:
  ```go
  // HandlerFunc processes a deduplicated domain event inside the same database
  // transaction used to claim the idempotency key.
  type HandlerFunc func(ctx context.Context, tx pgx.Tx, evt event.Envelope) error

  // DeadLetterHandler handles poison-pill messages (decode failures) or events
  // that exhausted MaxRetries. Returning nil allows offset commit to unblock the partition.
  type DeadLetterHandler func(ctx context.Context, msg kafka.Message, cause error) error
  ```

**Done when:**
- Contracts match `phase-3-idempotent-consumer.md` (`HandlerFunc` receives `ctx`, `tx pgx.Tx`, and `evt event.Envelope`).

---

### Step 4: PostgreSQL Deduplication Store (`pkg/consumer/dedup_store.go`)

**What to do:**
- Define `DedupStore` interface (designed for future Tier 3 Redis Bloom filter / LRU wrapping):
  ```go
  type DedupStore interface {
      Claim(ctx context.Context, tx pgx.Tx, key string, handlerName string, expiresAt time.Time) (bool, error)
      PruneExpired(ctx context.Context, limit int) (int64, error)
  }
  ```
- Implement `pgxDedupStore`:
  - `Claim`: validates non-empty `tx`, `key`, `handlerName`, then executes:
    ```sql
    INSERT INTO idempotency_keys (key, handler_name, expires_at)
    VALUES ($1, $2, $3)
    ON CONFLICT (key, handler_name) DO NOTHING
    ```
    Returns `(tag.RowsAffected() == 1, nil)`.
  - `PruneExpired`: deletes expired rows in bounded batches using `idx_idempotency_keys_expires_at`:
    ```sql
    WITH expired AS (
        SELECT key, handler_name
        FROM idempotency_keys
        WHERE expires_at < NOW()
        LIMIT $1
    )
    DELETE FROM idempotency_keys AS k
    USING expired
    WHERE k.key = expired.key AND k.handler_name = expired.handler_name
    ```

**Done when:**
- Concurrent `Claim` calls with identical `(key, handler_name)` result in exactly one `true` return and zero SQL error log spam.

---

### Step 5: Idempotent Consumer Loop (`pkg/consumer/idempotent.go`)

**What to do:**
- Define `Consumer` interface:
  ```go
  type Consumer interface {
      Register(eventType string, handler HandlerFunc)
      Start(ctx context.Context) error
      Close() error
  }
  ```
- Define unexported `txStarter` (`Begin(ctx) (pgx.Tx, error)`) and `messageReader` (`FetchMessage`, `CommitMessages`, `Close`) interfaces so unit tests can mock PostgreSQL and Kafka cleanly without containers.
- Configure `kafka.Reader` with:
  - `GroupID: groupID`, `Topic: topic`, `Brokers: brokers`
  - `StartOffset: kafka.FirstOffset`, `CommitInterval: 0` (manual post-commit only)
  - `MinBytes: 1`, `MaxBytes: 10e6`, `MaxWait: 500 * time.Millisecond`
- Implement `Start(ctx)` loop:
  1. Launch background TTL pruning goroutine calling `store.PruneExpired` every `CleanInterval`.
  2. Loop `FetchMessage(ctx)` until `ctx` cancels.
  3. Decode `msg.Value` into `event.Envelope` via `event.JSONSerializer` and validate `env.ID != uuid.Nil` & `env.EventType != ""` (fallback to Kafka headers `x-event-id`/`x-event-type` if raw payload omits envelope fields? Keep strict `event.Envelope` deserialization matching Phase 2's `publisher.go`, and invoke `DeadLetterHandler` on decode error if configured, otherwise return error).
  4. Look up registered `HandlerFunc` for `env.EventType`:
     - If unregistered: if `IgnoreUnknownEvents`, commit offset and continue; else handle via retry/DLQ or return error.
  5. Execute transactional claim + handler (with retry up to `MaxRetries` on transient handler failure):
     - `tx, err := runner.Begin(ctx)`
     - Defer `tx.Rollback(context.WithoutCancel(ctx))` guarded by `committed` flag (same leak-proof pattern as Phase 1).
     - `claimed, err := store.Claim(ctx, tx, env.ID.String(), handlerName, time.Now().UTC().Add(cfg.DedupWindow))`
     - If `!claimed`: rollback tx cleanly, commit Kafka offset (`CommitMessages`), increment/log dedup hit, continue!
     - If `claimed`: invoke `handler(handlerCtx, tx, env)`. On `nil`, `tx.Commit(ctx)` then `CommitMessages(commitCtx, msg)` (using `context.WithoutCancel(ctx)` bounded by `CommitTimeout` so an already-committed DB transaction also gets its Kafka offset committed during graceful shutdown!).
- `Close()`: closes the underlying Kafka reader.

**Done when:**
- `Register`, `Start`, and `Close` compile cleanly, support concurrent shutdown without goroutine leaks, and commit Kafka offsets strictly *after* `tx.Commit()`.

---

### Step 6: Unit Tests & Container Integration Tests (`pkg/consumer/`)

**What to do:**
- Implement `pkg/consumer/idempotent_unit_test.go` (fast, zero Docker):
  - `TestConfigAndOptions_Validation`: defaults, overrides, invalid table/group/topic/window bounds.
  - `TestProcessMessage_FirstDeliveryCommitsHandlerAndOffset`: verifies `Claim` -> `Handler` -> `tx.Commit()` -> `CommitMessages()`.
  - `TestProcessMessage_DuplicateSkipsHandlerAndCommitsOffset`: verifies `Claim` returns `false`, `Handler` is NOT invoked, `tx.Rollback()` runs, and `CommitMessages()` commits offset.
  - `TestProcessMessage_HandlerFailureRollsBackAndSkipsOffsetCommit`: verifies `Handler` error rolls back tx and does NOT commit Kafka offset (so redelivery retries cleanly).
  - `TestProcessMessage_UnknownEventAndPoisonPillPolicies`: tests `IgnoreUnknownEvents` vs `DeadLetterHandler` on malformed JSON.
- Implement `pkg/consumer/idempotent_integration_test.go` (`//go:build integration`, `TestMain` booting `postgres:16-alpine` + `confluentinc/confluent-local:7.5.0` with `WithWaitStrategyAndDeadline(240*time.Second, ...)`):
  - `TestConsumer_EndToEndOutboxToIdempotentConsumer`: uses Phase 1 `outbox.Writer` -> Phase 2 `relay.Relay` -> Phase 3 `consumer.Consumer` to verify full end-to-end delivery from `orders` -> `outbox_events` -> Kafka -> `processed_orders` + `idempotency_keys`.
  - `TestConsumer_DuplicateSuppression`: produces two Kafka messages with identical event `ID` (`e9b46237-...`), asserts handler runs exactly once and `processed_orders` + `idempotency_keys` each contain count `1`.
  - `TestConsumer_ConcurrentDuplicateRace`: fires duplicate messages concurrently or across two consumer instances sharing the same DB/handler name, asserting `ON CONFLICT DO NOTHING` prevents double execution.
  - `TestConsumer_RollbackOnHandlerFailureThenRecover`: handler fails on attempt 1 (asserting 0 rows in `idempotency_keys` and 0 rows in `processed_orders`), then succeeds on attempt 2 (asserting count `1` in both).
  - `TestConsumer_MultipleHandlersSameEventID`: registers two distinct handlers (`GroupA:OrderPlaced`, `GroupB:OrderPlaced`) against the same event ID and verifies both process it independently without colliding.
  - `TestDedupStore_PruneExpired`: inserts expired and active keys, calls `PruneExpired`, verifies only expired keys are deleted.

**Done when:**
- `go test -v -count=1 ./...` passes all unit tests in $< 2$ seconds.
- `go test -v -tags=integration -race -p 1 -count=1 ./pkg/consumer/...` passes all 6 integration tests against real PostgreSQL + Kafka containers.

---

### Step 7: Manual Verification Script, Makefile & Documentation Sync

**What to do:**
- Implement `scripts/run_test_consumer.go` (creates `processed_orders` demo table if missing, starts `pkg/consumer` listening on `order-events`, logs processing vs duplicate skip messages clearly, supports graceful `SIGINT`/`SIGTERM`).
- Update `Makefile`: add `migrate-consumer-up`, `migrate-consumer-down`, `test-consumer`, and `run-consumer`.
- Verify end-to-end manually against `deployments/docker-compose.yml`:
  1. `make up` + `make migrate-up` + `make migrate-consumer-up`
  2. Start `go run ./scripts/run_test_consumer.go` + `make run-relay` + `make seed-outbox`, plus duplicate-event injection check
  3. Confirm `processed_orders` and `idempotency_keys` counts in PostgreSQL.
- Update `README.md`, `docs/structure.md`, `docs/scalability.md` (Milestone 3), and populate `docs/phases/explanation/phase-3.md`.

**Done when:**
- Manual verification produces expected logs and exact row counts (`1` business row per unique event ID despite duplicate Kafka deliveries).

---

## Implementation Order & Dependency Chain

```mermaid
flowchart TD
    S1["Step 1: Migration 000001<br/>(idempotency_keys)"] --> S4["Step 4: pgxDedupStore<br/>(ON CONFLICT DO NOTHING)"]
    S2["Step 2: Config &<br/>Options"] --> S4
    S2 --> S5["Step 5: Idempotent<br/>Consumer Loop"]
    S3["Step 3: Handler &<br/>DLQ Contracts"] --> S5
    S4 --> S5
    S5 --> S6["Step 6: Unit &<br/>Container Integration Tests"]
    S6 --> S7["Step 7: Test Consumer Script,<br/>Makefile & Docs Sync"]
```

---

## Phase 3 Completion Checklist

| # | Criterion | Verification Command |
|---|---|---|
| 1 | Go module compiles cleanly with `pkg/consumer` | `go build ./...` |
| 2 | Consumer migration applies/rolls back without touching outbox `schema_migrations` | `make migrate-consumer-up && make migrate-consumer-down && make migrate-consumer-up` |
| 3 | Fast unit tests pass (no Docker required) | `go test -v -count=1 ./...` |
| 4 | Full `-race` integration suite passes (`pkg/event`, `pkg/outbox`, `internal/relay`, `pkg/consumer`) | `go test -v -tags=integration -race -p 1 -count=1 ./...` |
| 5 | Manual duplicate injection executes handler once (`processed_orders` = 1, `idempotency_keys` = 1) | `go run ./scripts/run_test_consumer.go` + `psql` query |
| 6 | `README.md`, `docs/structure.md`, `docs/scalability.md`, and `docs/phases/explanation/phase-3.md` synced | Manual inspection after Step 7 |
