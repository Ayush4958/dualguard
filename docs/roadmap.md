# DualGuard: Implementation Roadmap

## Phase 1: Foundation, Event Envelope & Outbox Writer
- **Scope:** Initialize the Go module, Docker Compose infrastructure (PostgreSQL, Kafka), and outbox table migrations. Define the canonical `event.Envelope` (`pkg/event`) with UUIDv7 IDs, JSON serialization, and W3C trace headers, alongside the `WithTransaction` API for atomic `pgx` commits.
- **Deliverable:** `pkg/event` and `pkg/outbox` packages with integration tests verifying atomic multi-statement database commits.

---

## Phase 2: Polling Relay Engine & Table Compaction
- **Scope:** Build the background relay querying pending events via `SELECT ... FOR UPDATE SKIP LOCKED` and batch-publishing to Kafka by aggregate key. Include exponential backoff retries, broker ACK handling, and an asynchronous table cleaner/retention worker to prune processed rows and prevent table bloat.
- **Deliverable:** `pkg/relay` worker engine supporting concurrent goroutines and automated outbox table maintenance.

---

## Phase 3: Idempotent Consumer SDK
- **Scope:** Build a Kafka consumer wrapper backed by a PostgreSQL deduplication table. Intercept incoming messages, skip previously processed event IDs, and execute user handlers within the same transaction that records the message ID.
- **Deliverable:** `pkg/consumer` SDK guaranteeing exactly-once side-effect processing despite network redeliveries.

---

## Phase 4: Reference Applications (Naive vs. Resilient)
- **Scope:** Build two minimal order-and-shipping services: a naive implementation performing sequential DB-write followed by Kafka-publish, and an outbox-backed implementation using the DualGuard library.
- **Deliverable:** Runnable `apps/demo/naive`, `apps/demo/order-service`, and `apps/demo/shipping-service` binaries acting as controlled test fixtures.

---

## Phase 5: Chaos Testing Harness & Consistency Auditor
- **Scope:** Integrate Shopify Toxiproxy to inject TCP packet drops, latency, and sudden broker outages, paired with SIGKILL process terminations. Build an auditor that mathematically reconciles total committed orders against total unique processed shipments.
- **Deliverable:** Automated `apps/chaos/` test suite generating side-by-side consistency discrepancy reports proving naive failure and outbox recovery.

---

## Phase 6: Telemetry, Benchmarking & Documentation
- **Scope:** Add OpenTelemetry trace context propagation across the outbox-to-consumer boundary and expose Prometheus metrics (`outbox_lag`, `publish_latency`, `dedup_hits`). Run throughput benchmarks (1,000–10,000 events/sec) and compile final documentation.
- **Deliverable:** Pre-configured Grafana dashboard JSONs, benchmark suite (`apps/benchmarks/`), and API usage guides.
