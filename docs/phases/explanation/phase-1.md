# Phase 1 Explanation: Foundation, Event Envelope & Outbox Writer

## 1. What Was Built
1. **Canonical Event Envelope (`pkg/event/envelope.go`):** A unified domain event envelope format containing time-sortable identifiers, aggregate routing metadata, event types, raw byte payloads, and metadata headers.
2. **Payload Serialization Contract (`pkg/event/serializer.go`):** An abstract serialization interface (`Serializer`) with a default `JSONSerializer` implementation.
3. **Outbox Storage Schema (`pkg/outbox/migrations/`):** The PostgreSQL DDL for `outbox_events` equipped with a partial index for pending records.
4. **Transactional Outbox Writer (`pkg/outbox/writer.go`):** The core API exposing `WithTransaction` and `Enqueue` backed by connection pooling (`pgxpool.Pool`).
5. **Configuration & Options (`pkg/outbox/options.go`):** Functional options for configuring table names and query deadlines.
6. **Integration & Unit Test Suite (`pkg/outbox/writer_test.go`, `writer_unit_test.go`):** End-to-end tests verifying atomic commits and rollbacks against a PostgreSQL 16 container.

---

## 2. Why It Is Needed
In distributed microservices, a service frequently needs to mutate database state (e.g., create an order) and notify external systems via message brokers (e.g., publish `OrderPlaced`). Executing these operations sequentially creates an unsolvable distributed state dilemma:
- If you commit to the database first and crash before publishing to the broker, the outside world never learns of the state change. Data silently drifts.
- If you publish to the broker first and the database transaction fails (constraint violation, timeout, crash), downstream consumers process side-effects for state that does not exist (ghost orders).

Phase 1 eliminates this vulnerability at the source: by storing the event inside the database within the *exact same* ACID transaction as the domain state, both records succeed or fail together with zero possibility of partial writes.

---

## 3. How It Works Technically Under the Hood

### 3.1 Strict Transaction Boundary Sharing
The `Writer` API separates transaction lifecycle management from event enqueuing:
```go
err := writer.WithTransaction(ctx, func(tx pgx.Tx) error {
    // 1. Business query using tx
    _, err := tx.Exec(ctx, "INSERT INTO orders ...", ...)
    if err != nil { return err }

    // 2. Outbox write using the SAME tx
    return writer.Enqueue(ctx, tx, env)
})
```
- `Enqueue` never begins or commits transactions independently. It strictly requires a caller-supplied `pgx.Tx`.
- Under the hood, PostgreSQL holds row locks for both `orders` and `outbox_events` under a single transaction ID ($xid$). When `COMMIT` executes, both rows become visible atomically in the database's Write-Ahead Log (WAL).

### 3.2 Robust Rollback Safety via `context.WithoutCancel`
When an application times out or a client drops connection mid-transaction, `ctx` is canceled. A naive deferred rollback:
```go
defer tx.Rollback(ctx) // FAILS: ctx is already canceled!
```
DualGuard solves this by decoupling the abort cleanup context:
```go
rollbackCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), w.cfg.QueryTimeout)
defer cancel()
_ = tx.Rollback(rollbackCtx)
```
This guarantees that aborted transactions and dangling locks are always released in PostgreSQL, even if the incoming HTTP request context has terminated.

### 3.3 UUIDv7 Sequential Index Locality
Standard UUIDv4 values are randomly distributed across the 128-bit keyspace. Inserting random keys into a PostgreSQL B-Tree index causes random page splits and write amplification. 

DualGuard uses **UUIDv7 (RFC 9562)**:
- High 48 bits encode millisecond Unix timestamps.
- Low bits supply cryptographically secure randomness.
- As a result, outbox primary key insertions are naturally monotonic and append-only, maximizing buffer pool hit rates and minimizing disk I/O.

### 3.4 Partial Indexing for Staging Queries
In typical production systems, an outbox table accumulates millions of historical records. An index over `(created_at, status)` across the whole table would bloat to gigabytes. 

DualGuard implements a partial index:
```sql
CREATE INDEX idx_outbox_events_pending 
ON outbox_events (created_at ASC) 
WHERE status = 'PENDING';
```
PostgreSQL excludes all `PUBLISHED` rows from this index. The index stays tiny, resides permanently in PostgreSQL RAM (`shared_buffers`), and gives sub-millisecond lookups for background polling workers.

---

## 4. Key Edge Cases Handled
- **SQL Injection Prevention:** Dynamic table names are validated and escaped using `pgx.Identifier.Sanitize()`, supporting schema-qualified tables (`tenant_a.outbox_events`) safely.
- **Null-JSONB Rejection:** Go `nil` maps serialize to string `"null"`. The writer normalizes uninitialized headers to `{}` before executing SQL, preventing null pointer crashes in downstream query filters.
- **Timestamp Defaulting:** Envelopes enqueued with zero-value `time.Time{}` automatically default to `time.Now().UTC()`.
