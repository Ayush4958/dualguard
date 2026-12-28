# DualGuard: High-Scale Architecture & Bottleneck Evolution Guide

## 0. Live Scalability Status & Readiness Tracker
> **Last Status Update:** Milestone 6 (Phase 6 Complete — OpenTelemetry, Prometheus/Grafana & Containerized Benchmarks Verified)  
> **Current Active Tier:** **Tier 1 (Chaos- & Telemetry-Verified Resilient Stack: Zero Loss & Zero Duplicates Across All 5 Failure Modes)**  
> **Empirically Verified Throughput:** **`8,877 events/sec`** (`BatchSize=500`, `4` relay workers; `p50=20.31 ms`, `p95=23.83 ms`, `p99=72.85 ms` sequential end-to-end latency on AMD Ryzen 3 7320U / WSL2 Docker)

### Component Scalability Status Matrix
| Layer | Current Architecture Status | Active Scale Tier | Bottleneck at Current Tier | Next Required Upgrade |
|---|---|---|---|---|
| **Outbox Storage** | **Implemented:** Single PostgreSQL table (`outbox_events`) with UUIDv7 append-only PK & partial indexes (`pending`, `inflight`, `published`) | Tier 1 ($1\text{k}-10\text{k}\text{ ops/sec}$) | Buffer pool lock contention on single table under $>10\text{k}$ concurrent writes | Declarative date partitioning (Tier 2) |
| **Relay Dispatcher** | **Implemented:** Concurrent worker pool via `FOR UPDATE SKIP LOCKED`, stale `IN_FLIGHT` lease reaper, & exponential backoff (`pkg/relay`) | Tier 1 ($1\text{k}-10\text{k}\text{ ops/sec}$) | Constant read polling queries against primary DB | WAL Logical Replication / CDC stream (Tier 3) |
| **Outbox Cleanup** | **Implemented:** Periodic bounded-batch `DELETE` sweeper (`pkg/relay/cleaner.go`) | Tier 1 ($1\text{k}-10\text{k}\text{ ops/sec}$) | High dead-tuple churn starves PostgreSQL autovacuum | $O(1)$ Partition Drop (`DROP TABLE`) (Tier 2) |
| **Consumer Dedup** | **Implemented:** PostgreSQL `INSERT ... ON CONFLICT (key, handler_name) DO NOTHING` (`pkg/consumer`) + bounded TTL pruning (`PruneExpired`) | Tier 1 ($1\text{k}-10\text{k}\text{ ops/sec}$) | 1 DB write/check on *every* incoming message | Redis Bloom Filter / In-memory LRU (Tier 3) |
| **Message Ordering** | **Implemented:** Kafka `&kafka.Hash{}` partition key on `aggregate_id`; best-effort across multi-worker pools by default, strict causal ordering opt-in via `relay.WithStrictAggregateOrdering(true)` | Tier 1 ($1\text{k}-10\text{k}\text{ ops/sec}$) | Skewed traffic from enterprise/hot tenants (or head-of-line blocking in strict mode) | Virtual compound partition keys (Tier 4) |
| **Wire Protocol** | **Implemented:** Canonical `event.Envelope` (`json.RawMessage` payload + JSON serializer so Kafka messages remain human-readable JSON, not base64) | Tier 1 ($1\text{k}-10\text{k}\text{ ops/sec}$) | Go reflection CPU overhead during JSON serialization | Protobuf v3 binary zero-copy buffers via custom envelope + `BYTEA` schema (Tier 4) |

---

## 1. The Scaling Reality: Where v1 Breaks Under Load

The v1 baseline architecture (`SELECT ... FOR UPDATE SKIP LOCKED` + JSON serialization + PostgreSQL deduplication) is robust and battle-tested for standard enterprise workloads up to **5,000 – 10,000 events/second**. 

Beyond this threshold, distributed physical bottlenecks emerge across the database engine, broker partitions, and CPU cycles:

```mermaid
flowchart TD
    subgraph Bottlenecks["Critical Scaling Bottlenecks Beyond 10k ops/sec"]
        B1["1. Database IOPS & Lock Contention<br/>(SKIP LOCKED scans saturate buffer pool)"]
        B2["2. Table & Index Bloat<br/>(Autovacuum starved by DELETE dead tuples)"]
        B3["3. Consumer Write Amplification<br/>(Postgres hit on EVERY incoming message)"]
        B4["4. Kafka Hot Partitioning<br/>(Uneven aggregate_id traffic skew)"]
        B5["5. Serialization CPU Tax<br/>(Go JSON reflection overhead)"]
    end
```

---

## 2. Scale Tier Matrix: Bottlenecks & Required Architectural Evolutions

| Scale Tier | Throughput Target | Primary Bottleneck in v1 | Required System Design Evolution |
|---|---|---|---|
| **Tier 1 (Current)** | $1\text{k} - 10\text{k}\text{ events/sec}$ | None. Architecture operates within nominal parameters. | Baseline v1: `pgx` + PostgreSQL `SKIP LOCKED` + `segmentio/kafka-go`. |
| **Tier 2** | $10\text{k} - 50\text{k}\text{ events/sec}$ | Outbox table dead-tuple bloat; `DELETE` queries degrade autovacuum and saturate disk IOPS. | **Declarative Table Partitioning:** Swap `DELETE` for $O(1)$ partition drops. |
| **Tier 3** | $50\text{k} - 200\text{k}\text{ events/sec}$ | Polling read overhead on primary DB; Consumer DB saturated by dedup index writes. | **WAL Logical Decoding (CDC)** replaces polling; **Redis Bloom Filter** front-line deduplication. |
| **Tier 4** | $200\text{k} - 1\text{M}+\text{ events/sec}$ | Single PostgreSQL node write bottleneck; Kafka partition skew; JSON reflection CPU saturation. | **Sharded Outbox Tables**; **Compound Virtual Partitioning**; **Protobuf / Avro** zero-copy binary encoding. |

---

## 3. In-Depth System Design Improvements for High Scale

### 3.1 Producer Storage: From Polling to WAL-Tailed CDC (Tier 3+)
* **The Bottleneck:** Polling with `SELECT ... FOR UPDATE SKIP LOCKED` issues repeated read queries against the primary database. Under 50,000 writes/sec, this triggers high lock manager churn, cache eviction in PostgreSQL shared buffers, and duplicate WAL generation for status updates (`PENDING` $\rightarrow$ `PUBLISHED`).
* **The Improvement:** Replace the application-level polling loop with **PostgreSQL Logical Replication Decoding** (`pgoutput` via replication slots):
  ```
  Postgres Write Transaction -> Write-Ahead Log (WAL) -> Logical Replication Stream -> DualGuard CDC Daemon -> Kafka
  ```
* **System Design Trade-off:**
  - *Gain:* Zero polling queries against PostgreSQL; latency drops from polling interval ($250\text{ms}$) to sub-second streaming ($<10\text{ms}$).
  - *Cost:* Operating a replication slot requires strict monitoring; an unconsumed slot will retain WAL files on disk indefinitely, risking server disk exhaustion.

---

### 3.2 Outbox Table Maintenance: $O(1)$ Partition Truncation (Tier 2+)
* **The Bottleneck:** Executing `DELETE FROM outbox_events WHERE published_at < NOW() - INTERVAL '24h'` generates millions of dead tuples. PostgreSQL autovacuum cannot keep up with high write/delete churn, resulting in bloated indexes and sequential scan degradation.
* **The Improvement:** Partition the `outbox_events` table by time range (e.g., hourly or daily):
  ```sql
  CREATE TABLE outbox_events (
      id UUID NOT NULL,
      aggregate_id VARCHAR(255) NOT NULL,
      payload BYTEA NOT NULL,
      created_at TIMESTAMPTZ NOT NULL,
      PRIMARY KEY (id, created_at)
  ) PARTITION BY RANGE (created_at);
  ```
* **The Compaction Routine:** Instead of `DELETE`, drop the oldest partition instantly via an $O(1)$ DDL operation:
  ```sql
  DROP TABLE outbox_events_y2026_m11_d18_h01;
  ```
  This incurs zero disk IOPS and leaves zero dead tuples.

---

### 3.3 Consumer Deduplication: Multi-Tiered Deduplication (Tier 3+)
* **The Bottleneck:** In v1, the consumer queries and writes to PostgreSQL (`idempotency_keys`) for *every single incoming Kafka message*. At 100,000 events/sec, PostgreSQL becomes a write bottleneck on B-tree index insertion.
* **The Improvement:** Implement a 3-tier caching hierarchy for deduplication:

```mermaid
flowchart TD
    MSG["Incoming Message (Event ID)"] --> L1{"Tier 1: In-Memory LRU Cache<br/>(Local Pod Memory, 50k keys)"}
    L1 -- "Hit" --> DROP1["Drop Duplicate (0ms)"]
    L1 -- "Miss" --> L2{"Tier 2: Redis Cluster<br/>(Bloom Filter + SETNX with TTL)"}
    L2 -- "Hit" --> DROP2["Drop Duplicate (<1ms)"]
    L2 -- "Miss" --> L3["Tier 3: PostgreSQL<br/>(Transactional INSERT with unique constraint)"]
    L3 --> EXEC["Execute Handler & Commit Tx"]
```

1. **Tier 1 (Pod-Local LRU):** Filters out immediate rapid-fire redeliveries in $<1\mu\text{s}$.
2. **Tier 2 (Redis Bloom Filter / Distributed Cache):** Filters out $99.9\%$ of redeliveries without touching relational disk.
3. **Tier 3 (PostgreSQL):** Authoritative durability fallback executed *inside* the business transaction only when Tier 2 permits.

---

### 3.4 Message Broker: Hot-Key Mitigation via Virtual Partitioning (Tier 4)
* **The Bottleneck:** Partitioning messages by `aggregate_id` guarantees strict ordering for a single entity (e.g., `customer_id`). However, if an enterprise tenant or celebrity account generates 40% of the platform's traffic, that specific Kafka partition saturates, exhausting the dedicated consumer worker while other workers sit idle.
* **The Improvement: Virtual Partition Keying**
  - For normal entities: Key = `aggregate_id` (routed to standard partition).
  - For hot entities: Key = `aggregate_id + "#" + random_int(0, N)` (spreads load across $N$ virtual partitions).
  - Consumer sub-reorders events within a local window buffer before applying state transitions.

---

### 3.5 Serialization: Binary Zero-Copy Protocol (Tier 4)
* **The Bottleneck:** Go's standard `encoding/json` uses runtime reflection and allocates hundreds of bytes per struct field, saturating garbage collection (GC) at $>100\text{k}\text{ ops/sec}$.
* **The Improvement:**
  - Transition the `payload` from JSON to **Protocol Buffers v3 (Protobuf)** or **Apache Avro**.
  - Pass byte slices (`[]byte`) directly from database cursor memory to Kafka socket buffers without heap reallocation.

---

## 4. Measured Phase 6 Benchmarks (`make bench`)

Executed inside WSL2 Docker against isolated `postgres:16-alpine` and `apache/kafka:3.8.1` containers (`cd apps && go test -tags=integration -run=^$ -bench=. -benchtime=10s -v ./benchmarks/...` on AMD Ryzen 3 7320U, Linux amd64):

| Benchmark | Sample Count (`b.N`) | Measured Performance | Notes |
|---|---|---|---|
| `BenchmarkEndToEndLatency_P99` | `483` | `45.61 events/sec` (`p50=20.31 ms`, `p95=23.83 ms`, `p99=72.85 ms`) | Synchronous 1-by-1 `POST -> Outbox -> Relay -> Kafka -> Consumer` round-trip |
| `BenchmarkOutboxThroughput_Batch50` | `90,438` | `2,600 events/sec` (`384,542 ns/op`) | 4 relay workers, `BatchSize=50`, `PollInterval=2ms` |
| `BenchmarkOutboxThroughput_Batch100` | `169,112` | `3,682 events/sec` (`271,568 ns/op`) | 4 relay workers, `BatchSize=100`, `PollInterval=2ms` (+41.6% vs Batch50) |
| `BenchmarkOutboxThroughput_Batch500` | `312,880` | `8,877 events/sec` (`112,648 ns/op`) | 4 relay workers, `BatchSize=500`, `PollInterval=2ms` (3.4x Batch50; Tier 1 envelope validated) |

---

## 5. Key Questions & Defenses for System Design Interviews

### Q1: "Why not use Kafka Transactions instead of an Outbox Table?"
> **Defense:** *"Kafka transactions (Chandy-Lamport snapshotting) coordinate atomicity across Kafka topics and Kafka consumer offsets, but they cannot span heterogeneous storage engines like PostgreSQL. To coordinate an atomic commit between Postgres and Kafka without an Outbox, you must use Two-Phase Commit (XA/2PC), which introduces blocking locks and couples our database write availability to Kafka uptime. The outbox pattern preserves local database autonomy."*

### Q2: "What happens when your relay is lagging by 500,000 events?"
> **Defense:** *"In v1, we scale the relay horizontally using `SELECT ... FOR UPDATE SKIP LOCKED`, allowing $N$ worker goroutines to drain independent row slices concurrently without lock contention. At extreme scale (Tier 3), we switch from polling to PostgreSQL WAL Logical Decoding, bypassing SQL query execution entirely and streaming events from the append-only log at wire speed."*

### Q3: "How do you guarantee ordering if multiple relay workers poll in parallel?"
> **Defense:** *"Strict total ordering across the entire system is physically impossible at scale and unnecessary. We route messages by `hash(aggregate_id) % num_partitions` so events for one aggregate share a Kafka partition. By default (`StrictAggregateOrdering=false`), parallel `SKIP LOCKED` workers prioritize throughput, meaning ordering per aggregate is **best-effort** because adjacent workers or backed-off retries can overtake an earlier row. When strict causal ordering per aggregate is required, callers enable `relay.WithStrictAggregateOrdering(true)`, which gates `ClaimBatch` with a `NOT EXISTS` check against any earlier `PENDING` or `IN_FLIGHT` row for the same `(aggregate_type, aggregate_id)`—trading single-aggregate head-of-line blocking for strict ordering even under multi-worker polling and transient retries."*
