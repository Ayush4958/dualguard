# DualGuard: Project Overview

## 1. Problem Statement: The Distributed Dual-Write Dilemma

Modern backend architectures enforce decoupling by splitting monolithic workflows into asynchronous, event-driven components. A service must frequently execute two actions within a single business operation:
1. Mutate internal state inside a local relational database (e.g., insert an `orders` record).
2. Emit a domain event to an external message broker (e.g., publish `OrderPlaced` to Kafka).

### The Inherent Flaw

Relational databases and message brokers are heterogeneous distributed systems. They do not share a transaction coordinator or distributed log. Wrapping both operations in a unified ACID transaction requires blocking Two-Phase Commit (2PC) protocols, which introduce distributed lock contention, catastrophic availability coupling, and extreme latency degradation.

Without 2PC, naive sequential execution exposes critical failure states:
- **Crash after DB commit, before broker publish:** The database mutation commits, but the application crashes or suffers network failure before publishing the event. Downstream systems (fulfillment, billing, notifications) are never notified. Data silently drifts.
- **Publish before DB commit:** The event publishes to Kafka, but the database transaction subsequently fails (constraint violation, connection drop, timeout). Downstream consumers process actions for an entity that does not exist in the primary datastore (ghost state).
- **Network timeout ambiguity:** The producer dispatches the event, but the TCP connection drops before receiving the broker's acknowledgment. The producer cannot determine whether the broker accepted the write, risking message loss if unhandled or message duplication if retried naively.

---

## 2. The Solution: DualGuard

DualGuard is a specialized Go library and verification framework implementing the **Transactional Outbox** and **Idempotent Consumer** patterns with provable delivery guarantees.

### Core Mechanics

1. **Transactional Outbox Writer:**
   - Instead of publishing directly to Kafka, the producer inserts an outbox event into an `outbox_events` table inside the *exact same* local ACID transaction as the business entity update.
   - Either both the business write and the outbox event persist, or neither does. Local consistency is preserved atomically.

2. **Asynchronous Polling Relay / Dispatcher:**
   - A dedicated background worker process continuously batches and reads unpublished events using non-blocking row-level locks (`SELECT ... FOR UPDATE SKIP LOCKED`).
   - The relay dispatches batches to Kafka with at-least-once delivery guarantees and marks them as published upon broker acknowledgment.

3. **Idempotent Consumer Engine:**
   - Because at-least-once delivery introduces duplicates (network retries, relay crashes mid-batch), DualGuard supplies a consumer-side deduplication engine.
   - Incoming message identifiers are verified and stored within the consumer's persistence layer, preventing duplicate side-effects.

---

## 3. What Sets DualGuard Apart: The Differentiator

Most existing outbox implementations stop at application code or abstract blog posts. DualGuard is built around **verifiable correctness under simulated chaos**:

| Dimension | Conventional Ecosystem / Tutorials | DualGuard |
|---|---|---|
| **Ecosystem Focus** | Heavily concentrated in Java (`Debezium`, `Eventuate`) and .NET (`MassTransit`, `CAP`). Go implementations are fragmented and unmaintained. | Native, zero-CGo Go 1.22+ library with idiomatic context propagation and minimal API surface. |
| **Verification Strategy** | "Trust the pattern" — unit tests with mocked databases and mocks of Kafka. | **Live Chaos Testing Harness:** Runs real PostgreSQL and Kafka instances; injects network partitions, process kills, and TCP resets. |
| **Baseline Proof** | Assumes the failure mode is obvious. | Ships an identical **Naive Dual-Write implementation** subjected to the same chaos tests, proving event loss in production metrics side-by-side. |
| **Auditing & Metrics** | Passive log output. | Automated **Consistency Auditor** generating deterministic reconciliations (Events Committed vs. Events Outboxed vs. Events Processed vs. Duplicates Trapped). |
