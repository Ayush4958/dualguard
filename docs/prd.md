# DualGuard: Product Requirements Document (PRD)

## 1. Objective & Scope

DualGuard is a Go-based distributed consistency engine composed of:
1. **A lightweight library (`pkg/`)** implementing the Transactional Outbox and Idempotent Consumer patterns.
2. **A chaos test suite (`apps/chaos/`)** that injects infrastructure failures and programmatically audits data consistency.
3. **A reference implementation (`apps/demo/`)** contrasting naive dual-write failures against outbox resilience.

---

## 2. Goals & Non-Goals

### 2.1 Goals
- Guarantee **zero event loss** between PostgreSQL transactions and Kafka message dispatch.
- Enforce **at-least-once message delivery** from database to message broker.
- Enforce **exactly-once message processing** semantics at the consumer layer via automated deduplication.
- Provide a reproducible chaos testing harness running against real infrastructure via Docker containers.
- Deliver an automated **Consistency Auditor** generating quantifiable pass/fail integrity reports.

### 2.2 Non-Goals
- Building a generic Change Data Capture (CDC) engine or WAL parser (e.g., Debezium replacement).
- Multi-database support (PostgreSQL is the exclusive target for v1).
- Multi-broker support (Apache Kafka is the exclusive target for v1).
- Distributed Saga coordination across multi-hop transactions.

---

## 3. Functional Requirements

### FR-1: Transactional Outbox Writer (`pkg/outbox`)
- **FR-1.1:** Must expose a transactional boundary API accepting a `pgx.Tx` to commit domain records and outbox events in a single atomic SQL transaction.
- **FR-1.2:** Must serialize event payloads into JSON envelopes (`json.RawMessage` payload) containing: `id` (UUIDv7), `aggregate_type`, `aggregate_id`, `event_type`, `payload`, `headers`, and `created_at`.
- **FR-1.3:** Outbox schema must include indexing on dispatch status (`status = 'PENDING'`) and timestamp to support sub-millisecond polling queries.

### FR-2: Polling Relay / Dispatcher (`pkg/relay`)
- **FR-2.1:** Must query pending records using `SELECT ... FOR UPDATE SKIP LOCKED` to allow multiple concurrent relay instances without row contention.
- **FR-2.2:** Must publish events to designated Kafka topics partitioned deterministically by `aggregate_id`.
- **FR-2.3:** Must mark rows as `PUBLISHED` (or update processed timestamps) immediately upon receiving broker ACK.
- **FR-2.4:** Must implement exponential backoff and configurable retry limits for failed dispatches.

### FR-3: Idempotent Consumer SDK (`pkg/consumer`)
- **FR-3.1:** Must intercept incoming Kafka messages and verify event IDs against a PostgreSQL deduplication store.
- **FR-3.2:** Must execute user-provided business handlers within a transaction that simultaneously records the processed message ID.
- **FR-3.3:** Must silently drop or acknowledge duplicate messages without re-executing consumer side-effects.

### FR-4: Chaos Testing Harness (`apps/chaos/`)
- **FR-4.1:** Must orchestrate failure scenarios using Toxiproxy:
  - Abrupt producer process termination mid-transaction vs. post-commit.
  - Complete broker outage (TCP reset/drop) during active dispatch.
  - Intermittent high latency (500ms–2000ms) and 30% packet loss.
  - Relay worker crash prior to marking outbox rows as published.
- **FR-4.2:** Must run identical chaos tests against both the **Naive Dual-Write** and **DualGuard Outbox** targets.

### FR-5: Consistency Auditor (`apps/chaos/auditor`)
- **FR-5.1:** Must extract total committed business records, total outbox rows, total Kafka messages published, and total consumer executions.
- **FR-5.2:** Must output an execution balance sheet:
  $$\text{Discrepancy} = \text{Committed DB Records} - \text{Unique Consumer Executions}$$
- **FR-5.3:** Test must fail assertion if discrepancy $\neq 0$.

---

## 4. Non-Functional Requirements

- **Performance:** Relay latency overhead $\le 100\text{ms}$ at 95th percentile under standard load (1,000 events/sec).
- **Concurrency:** Relay polling loop must scale linearly up to 10 parallel worker goroutines without deadlocks or duplicate worker claims.
- **Observability:**
  - Export Prometheus metrics: `outbox_lag_total`, `relay_publish_duration_seconds`, `consumer_dedup_hits_total`.
  - Propagate W3C Trace Context headers through outbox metadata into Kafka record headers.
- **Portability:** Zero CGo dependencies; compiles with standard Go toolchain across Linux, macOS, and Windows.

---

## 5. Acceptance Criteria

| ID | Criterion | Verification Method |
|---|---|---|
| **AC-1** | Baseline Naive Failure | Naive runner loses $\ge 1\%$ of events during abrupt process termination test. |
| **AC-2** | DualGuard Zero Loss | Outbox runner records $0$ lost events under the identical termination test. |
| **AC-3** | Deduplication Integrity | Consumer processes $\le 1$ time per event ID when duplicate Kafka messages are forced. |
| **AC-4** | End-to-End Audit | Automated test script passes and outputs clean consistency report. |
