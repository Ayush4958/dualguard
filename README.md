# DualGuard

A Go library and chaos-testing framework solving the **Distributed Dual-Write Problem** between PostgreSQL and Apache Kafka using the **Transactional Outbox** and **Idempotent Consumer** patterns.

---

## Why DualGuard?

When a backend service updates PostgreSQL and publishes a domain event to Kafka in two separate steps, a crash or network drop between them leaves the system permanently inconsistent:

- **Crash after DB commit, before publish:** The record exists in PostgreSQL, but downstream services never receive the event.
- **Publish before DB commit:** Downstream services act on an event whose database transaction later rolled back (ghost state).
- **Two-Phase Commit (2PC):** Solves atomicity by coupling database availability to broker uptime and holding distributed locks across network round-trips.

DualGuard eliminates dual-writes by staging events inside the **exact same PostgreSQL ACID transaction** as the business mutation, draining them asynchronously with non-blocking row locks (`FOR UPDATE SKIP LOCKED`), deduplicating redeliveries at the consumer, and verifying zero event loss with automated chaos tests.

---

## How DualGuard Solves It

1. **Atomic Save (`pkg/outbox`):** Your service writes the business row and the event into an `outbox_events` table in the same PostgreSQL transaction. Both succeed or fail together.
2. **Reliable Relay (`pkg/relay`):** Background workers pick up pending rows without blocking each other (`FOR UPDATE SKIP LOCKED`), push them to Kafka, retry on failures, recover crashed leases, and clean up published rows.
3. **Deduplicated Consumer (`pkg/consumer`):** Before running your consumer handler, DualGuard claims the event ID in an `idempotency_keys` table inside the same database transaction—so duplicate Kafka deliveries are safely skipped.
4. **Proven Under Failure (`apps/chaos/`, `apps/internal/telemetry/`, `apps/benchmarks/`):** Verified with zero lost or duplicated orders across `SIGKILL` crashes, broker blackouts, and network partitions, alongside OpenTelemetry tracing, Prometheus/Grafana dashboards, and containerized benchmarks.

---

## Install

- **Go SDK (`Go 1.26+`, PostgreSQL + `pgx/v5`, Kafka + `segmentio/kafka-go`):**
  ```bash
  # Pin main commit pre-release, or @v0.1.0 once tagged
  go get github.com/Ayush4958/dualguard@main
  ```
  Bootstrap schemas with `outbox.EnsureSchema` / `consumer.EnsureSchema` or the embedded `outbox.Migrations` / `consumer.Migrations` SQL files—see [Quickstart & API Usage](docs/quickstart.md#5-library-usage-pkgevent-pkgoutbox-pkgrelay-pkgconsumer).
- **Standalone Sidecar / Non-Go Services:** Run `apps/cmd/relay` (or the `ghcr.io/ayush4958/dualguard-relay` container image on tagged releases) alongside your PostgreSQL `outbox_events` inserts—see the [Standalone Relay Sidecar Guide](docs/sidecar.md).

---

## Architecture & Documentation

- [Quickstart & API Usage](docs/quickstart.md)
- [Standalone Relay Sidecar Guide](docs/sidecar.md)
- [Project Overview & Differentiators](docs/intro.md)
- [Tech Stack & Trade-Off Analysis](docs/tech-stack.md)
- [High-Scale Evolution & Bottlenecks](docs/scalability.md)
- [Repository Structure](docs/structure.md)
- [Changelog](CHANGELOG.md)

---

## License

Licensed under the [MIT License](LICENSE).
