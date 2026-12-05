# Phase 3 Explanation: Idempotent Consumer SDK

## 1. What Was Built
1. **Consumer Schema Migration (`pkg/consumer/migrations/000001_create_idempotency_keys.*`):** Creates the `idempotency_keys` table with a composite primary key `(key, handler_name)` and expiration index `idx_idempotency_keys_expires_at`, tracked in an isolated `consumer_schema_migrations` table.
2. **Configuration & Options (`pkg/consumer/options.go`):** Functional options for `DedupWindow`, TTL pruning schedule, SQL/commit/handler timeouts, transient retry settings, `IgnoreUnknownEvents`, `DeadLetterHandler`, and `pgx.Identifier.Sanitize()` table validation.
3. **Handler Contracts (`pkg/consumer/handler.go`):** `HandlerFunc(ctx, tx, evt)` receiving the exact `pgx.Tx` holding the deduplication lock, plus `DeadLetterHandler` for poison pills and exhausted retries.
4. **PostgreSQL Deduplication Store (`pkg/consumer/dedup_store.go`):** `DedupStore` interface and `pgxDedupStore` implementation using `INSERT ... ON CONFLICT (key, handler_name) DO NOTHING` and bounded `PruneExpired` batch cleanup.
5. **Idempotent Consumer Loop (`pkg/consumer/idempotent.go`):** `Consumer` implementation (`Register`, `Start`, `Close`) wrapping `segmentio/kafka-go.Reader` with `CommitInterval: 0`, manual `FetchMessage` $\rightarrow$ DB transaction $\rightarrow$ `CommitMessages`, and background TTL pruning.
6. **Tests & Demo CLI (`idempotent_unit_test.go`, `idempotent_integration_test.go`, `scripts/test-consumer/main.go`):** Unit tests with transactional mock verification plus containerized PostgreSQL + Kafka integration tests (`-tags=integration`).

---

## 2. Why It Is Needed
Phase 2 guarantees **at-least-once delivery**, meaning duplicate Kafka deliveries are inevitable whenever a relay crashes between broker ACK and DB status update, or when a consumer group rebalances before an offset commit completes.

Without consumer-side deduplication:
- Downstream services execute side-effects twice (double billing, duplicate shipment records).
- Checking Redis or a `SELECT` query *before* starting the business transaction introduces a TOCTOU race condition under concurrent workers and breaks atomicity if the handler later fails.

---

## 3. How It Works Technically Under the Hood

### 3.1 Composite Key & `ON CONFLICT DO NOTHING` (`dedup_store.go`)
1. **Scoped Identity:** Keys are stored under `(key, handler_name)` where `handler_name = groupID + ":" + eventType`. Two independent consumer groups sharing a PostgreSQL database can both process the same event ID without colliding.
2. **Lock-Safe Insertion:** Instead of triggering `SQLSTATE 23505` unique-constraint exceptions (which abort active PostgreSQL transactions and spam logs), `Claim` executes:
   ```sql
   INSERT INTO idempotency_keys (key, handler_name, expires_at)
   VALUES ($1, $2, $3)
   ON CONFLICT (key, handler_name) DO NOTHING
   ```
3. **Concurrent Duplicate Serialization:** If two consumer workers race on the same `(key, handler_name)` simultaneously, PostgreSQL naturally blocks the second writer on the uncommitted index entry until the first commits or rolls back:
   - If Tx 1 **commits**: Tx 2 unblocks, sees `RowsAffected() == 0`, skips the handler, and commits its Kafka offset.
   - If Tx 1 **rolls back**: Tx 2 unblocks, inserts the row (`RowsAffected() == 1`), and executes the handler cleanly.

### 3.2 Manual Offset Commit Ordering (`idempotent.go`)
`kafka-go`'s `Reader.ReadMessage` auto-commits offsets when `GroupID` is set. DualGuard disables `CommitInterval` (`0`) and explicitly separates:
1. `FetchMessage(ctx)` — pull record without committing offset.
2. `Begin(ctx)` $\rightarrow$ `Claim` $\rightarrow$ `Handler(tx)` $\rightarrow$ `Commit(ctx)` — execute business mutation and idempotency claim atomically.
3. `CommitMessages(commitCtx, msg)` — commit Kafka offset *only after* PostgreSQL commits, using `context.WithoutCancel(ctx)` bounded by `CommitTimeout` so an already-committed DB transaction isn't left uncommitted on graceful shutdown.

### 3.3 Failure, Retry & Poison Pill Handling
- **Transient Handler Failure:** `defer tx.Rollback(context.WithoutCancel(ctx))` rolls back both business writes and the `idempotency_keys` claim. `CommitMessages` is NOT called; the loop retries up to `MaxRetries` with `RetryBackoff`.
- **Poison Pills / Unregistered Events:** Malformed envelopes or unhandled event types can route to `DeadLetterHandler` (committing the offset only if DLQ returns `nil`) or skip cleanly via `WithIgnoreUnknownEvents(true)`.
