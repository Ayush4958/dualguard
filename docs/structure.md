# DualGuard: Repository & Directory Structure

DualGuard uses a two-module Go layout:
- **Root module (`go.mod`, Go `1.26.0`):** Pure public Go SDK (`pkg/{event,outbox,relay,consumer}`).
- **Apps module (`apps/go.mod`, Go `1.26.0`):** Standalone relay sidecar, reference demo apps, chaos suite, telemetry, benchmarks, scripts, and Docker-backed integration tests (`replace github.com/Ayush4958/dualguard => ..`).

```
dualguard/
├── .github/
│   └── workflows/
│       ├── ci.yml
│       └── release.yml
├── .gitignore
├── CHANGELOG.md
├── LICENSE
├── Makefile
├── README.md
├── go.mod
├── go.sum
│
├── apps/
│   ├── go.mod
│   ├── go.sum
│   ├── benchmarks/
│   │   ├── bench_suite_test.go
│   │   ├── latency_test.go
│   │   └── throughput_test.go
│   ├── chaos/
│   │   ├── auditor/
│   │   │   ├── auditor_test.go
│   │   │   ├── consistency_checker.go
│   │   │   └── report.go
│   │   ├── harness/
│   │   │   ├── harness_test.go
│   │   │   ├── kafka_inspector.go
│   │   │   ├── process.go
│   │   │   └── toxiproxy.go
│   │   ├── results/
│   │   │   └── .gitkeep
│   │   └── scenarios/
│   │       ├── broker_unavailable_test.go
│   │       ├── crash_after_db_write_test.go
│   │       ├── duplicate_delivery_test.go
│   │       ├── network_partition_test.go
│   │       ├── relay_crash_recovery_test.go
│   │       └── suite_test.go
│   ├── cmd/
│   │   └── relay/
│   │       ├── main.go
│   │       └── main_test.go
│   ├── demo/
│   │   ├── internal/
│   │   │   └── demokit/
│   │   │       ├── domain.go
│   │   │       ├── domain_test.go
│   │   │       ├── http.go
│   │   │       ├── kafka.go
│   │   │       └── schema.go
│   │   ├── naive/
│   │   │   ├── main.go
│   │   │   └── main_test.go
│   │   ├── order-service/
│   │   │   ├── handler.go
│   │   │   ├── handler_test.go
│   │   │   ├── main.go
│   │   │   └── model.go
│   │   └── shipping-service/
│   │       ├── handler.go
│   │       ├── handler_test.go
│   │       ├── main.go
│   │       └── model.go
│   ├── integration/
│   │   ├── consumer/
│   │   │   └── idempotent_integration_test.go
│   │   ├── outbox/
│   │   │   └── writer_integration_test.go
│   │   └── relay/
│   │       └── relay_integration_test.go
│   ├── internal/
│   │   ├── telemetry/
│   │   │   ├── metrics.go
│   │   │   ├── telemetry_test.go
│   │   │   └── tracing.go
│   │   └── testinfra/
│   │       └── kafka.go
│   └── scripts/
│       ├── load_gen.go
│       ├── seed_outbox.go
│       └── test-consumer/
│           └── main.go
│
├── deployments/
│   ├── Dockerfile
│   ├── docker-compose.yml
│   ├── postgres/
│   │   └── init.sql
│   ├── grafana/
│   │   ├── dashboards/
│   │   │   ├── chaos-test.json
│   │   │   └── consistency.json
│   │   └── provisioning/
│   │       ├── dashboards/
│   │       │   └── default.yml
│   │       └── datasources/
│   │           └── default.yml
│   └── prometheus/
│       └── prometheus.yml
│
├── docs/
│   ├── intro.md
│   ├── prd.md
│   ├── quickstart.md
│   ├── roadmap.md
│   ├── scalability.md
│   ├── sidecar.md
│   ├── structure.md
│   ├── tech-stack.md
│   └── phases/
│       ├── explanation/
│       │   ├── phase-1.md
│       │   ├── phase-2.md
│       │   ├── phase-3.md
│       │   ├── phase-4.md
│       │   ├── phase-5.md
│       │   └── phase-6.md
│       ├── phase-1-outbox-writer.md
│       ├── phase-2-relay-engine.md
│       ├── phase-3-idempotent-consumer.md
│       ├── phase-4-reference-apps.md
│       ├── phase-5-chaos-auditor.md
│       ├── phase-6-telemetry-benchmarks.md
│       └── plans/
│           ├── phase-1-plan.md
│           ├── phase-2-plan.md
│           ├── phase-3-plan.md
│           ├── phase-4-plan.md
│           ├── phase-5-plan.md
│           └── phase-6-plan.md
│
└── pkg/
    ├── consumer/
    │   ├── migrations/
    │   │   ├── 000001_create_idempotency_keys.down.sql
    │   │   └── 000001_create_idempotency_keys.up.sql
    │   ├── dedup_store.go
    │   ├── example_test.go
    │   ├── handler.go
    │   ├── idempotent.go
    │   ├── idempotent_unit_test.go
    │   ├── migrations.go
    │   ├── observer.go
    │   ├── options.go
    │   └── trace.go
    ├── event/
    │   ├── envelope.go
    │   ├── envelope_test.go
    │   └── serializer.go
    ├── outbox/
    │   ├── migrations/
    │   │   ├── 000001_create_outbox_table.down.sql
    │   │   ├── 000001_create_outbox_table.up.sql
    │   │   ├── 000002_add_relay_columns_and_indexes.down.sql
    │   │   ├── 000002_add_relay_columns_and_indexes.up.sql
    │   │   ├── 000003_add_claim_token_and_indexes.down.sql
    │   │   └── 000003_add_claim_token_and_indexes.up.sql
    │   ├── example_test.go
    │   ├── migrations.go
    │   ├── options.go
    │   ├── trace.go
    │   ├── writer.go
    │   └── writer_unit_test.go
    └── relay/
        ├── cleaner.go
        ├── example_test.go
        ├── marker.go
        ├── observer.go
        ├── options.go
        ├── poller.go
        ├── publisher.go
        ├── relay.go
        ├── relay_unit_test.go
        └── trace.go
```

---

## Component Breakdown & File Types

### Root Configuration
| File | Type | Purpose |
|---|---|---|
| `go.mod` / `go.sum` | Go Module Metadata | Minimal Go `1.26.0` SDK dependency graph (`uuid`, `pgx/v5`, `kafka-go`, `otel`, `otel/trace`). |
| `Makefile` | Build Automation | One-command orchestration across root SDK and `apps/` (`make test`, `make test-integration`, `make demo-up`, `make bench`). |
| `README.md` | Markdown Documentation | Project overview, install instructions, and documentation index. |
| `CHANGELOG.md` | Markdown Documentation | Release notes and pre-`v1.0.0` SemVer compatibility policy. |
| `LICENSE` | Plain Text | MIT open-source license. |
| `.github/workflows/ci.yml` | GitHub Actions YAML | Go `1.26.x`/`1.27.x` SDK matrix, `apps/` build/vet/unit/integration tests, and `govulncheck`. |
| `.github/workflows/release.yml` | GitHub Actions YAML | Tag-triggered (`v*`) verification across both modules and multi-arch GHCR push for `apps/cmd/relay`. |
| `.gitignore` | Git Config | Ignores local bin outputs, `go.work`, and generated chaos/benchmark results under `apps/`. |

---

### `pkg/` — Public Reusable Library (Root Module, Go `1.26.0`)
Exported packages designed for external import via `github.com/Ayush4958/dualguard/pkg/...`.

| Path | Type | Purpose |
|---|---|---|
| `pkg/event/envelope.go` | Go Source | Defines canonical `event.Envelope` (UUIDv7, `json.RawMessage` payload for readable JSON in Kafka, headers). |
| `pkg/event/serializer.go` | Go Source | Payload serialization interfaces and JSON encoder/decoder. |
| `pkg/outbox/writer.go` | Go Source | Fail-fast outbox enlistment API (`NewWriter` returning `(Writer, error)`, `WithTransaction`, `Enqueue`). |
| `pkg/outbox/trace.go` | Go Source | Clones caller headers and injects active W3C `traceparent` context cleanly before JSONB write. |
| `pkg/outbox/options.go` | Go Source | Configuration types (table name, batch limits, poll timeouts). |
| `pkg/outbox/migrations.go` | Go Source | Embeds `Migrations` (`embed.FS`) and exposes idempotent `EnsureSchema(ctx, pool, opts...)`. |
| `pkg/outbox/example_test.go` | Go Source | Compile-verified GoDoc examples for `EnsureSchema` and `WithTransaction`/`Enqueue`. |
| `pkg/outbox/writer_unit_test.go` | Go Source | Fast unit tests checking validation, defaults, and guard conditions (no Docker). |
| `pkg/outbox/migrations/*.sql` | Raw SQL | Versioned DDL migrations defining `outbox_events` and index optimization. |
| `pkg/consumer/idempotent.go` | Go Source | Concrete `*Consumer` Kafka loop (`FetchMessage`, error-returning `Register`, transactional `Claim`, post-tx `CommitMessages`). |
| `pkg/consumer/observer.go` | Go Source | Decoupled consumer lifecycle callbacks (`OnProcessed`, `OnDedupHit`, `OnError`) and `WithObserver`. |
| `pkg/consumer/trace.go` | Go Source | Extracts W3C traceparent from Kafka/Envelope headers into `consumer.process` spans (scope `"dualguard/consumer"`). |
| `pkg/consumer/dedup_store.go` | Go Source | PostgreSQL deduplication store (`INSERT ... ON CONFLICT DO NOTHING` + `PruneExpired`). |
| `pkg/consumer/handler.go` | Go Source | User business logic (`HandlerFunc`) and poison-pill (`DeadLetterHandler`) signatures. |
| `pkg/consumer/options.go` | Go Source | Consumer config, validation, functional options, and SQL identifier sanitization. |
| `pkg/consumer/migrations.go` | Go Source | Embeds `Migrations` (`embed.FS`) and exposes idempotent `EnsureSchema(ctx, pool, opts...)`. |
| `pkg/consumer/example_test.go` | Go Source | Compile-verified GoDoc example for `EnsureSchema`, `consumer.New`, and `Register`. |
| `pkg/consumer/idempotent_unit_test.go` | Go Source | Fast unit tests covering deduplication, rollback, retry, unknown events, and DLQ (no Docker). |
| `pkg/consumer/migrations/*.sql` | Raw SQL | Versioned DDL creating `idempotency_keys` (`(key, handler_name)` PK) and expiration index. |
| `pkg/relay/options.go` | Go Source | Relay config, validation, functional options, and SQL identifier sanitization. |
| `pkg/relay/observer.go` | Go Source | Decoupled relay metrics callbacks (`OnPublishBatch`, `OnEventPublished`, `OnEventFailed`, `OnStaleReclaim`). |
| `pkg/relay/trace.go` | Go Source | Producer `relay.publish_batch` OTel span linking batched outbox event trace contexts (scope `"dualguard/relay"`). |
| `pkg/relay/poller.go` | Go Source | Non-blocking batch polling (`FOR UPDATE SKIP LOCKED`) and stale `IN_FLIGHT` lease reaper. |
| `pkg/relay/publisher.go` | Go Source | Kafka batch dispatcher (`&kafka.Hash{}`, `RequireAll`, `kafka.WriteErrors` mapping). |
| `pkg/relay/marker.go` | Go Source | Updates outbox rows to `PUBLISHED`, schedules exponential backoff retries, or marks `FAILED` with `claim_token` fencing. |
| `pkg/relay/cleaner.go` | Go Source | Bounded-batch background sweeper purging expired `PUBLISHED` rows. |
| `pkg/relay/relay.go` | Go Source | Master coordinator managing worker pool, reaper, cleaner, and graceful shutdown. |
| `pkg/relay/example_test.go` | Go Source | Compile-verified GoDoc examples for `relay.New` and `WithStrictAggregateOrdering`. |
| `pkg/relay/relay_unit_test.go` | Go Source | Fast unit tests for config, backoff math, partial batch errors, and shutdown (no Docker). |

---

### `apps/` — Sidecar, Demos, Chaos, Telemetry, Benchmarks & Integration Tests (Go `1.26.0`)
| Path | Type | Purpose |
|---|---|---|
| `apps/go.mod` / `apps/go.sum` | Go Module Metadata | Non-SDK module (`testcontainers-go`, `toxiproxy/v2`, `prometheus/client_golang`, `otlptracegrpc`, `grpc`). |
| `apps/cmd/relay/main.go` | Go Binary Entry | Standalone outbox relay sidecar with CLI/env config, TLS/SASL, `--ensure-schema`, OTel, `/metrics` (`:9091`), and shutdown. |
| `apps/cmd/relay/main_test.go` | Go Source | Unit tests verifying `/metrics`, `/healthz`, and CLI helpers. |
| `apps/internal/telemetry/*` | Go Internal Package | Global W3C propagator, OTLP/gRPC Jaeger exporter (`InitTracing`), `HTTPMiddleware`, and Prometheus collectors. |
| `apps/internal/testinfra/kafka.go` | Go Test Infra (`//go:build integration`) | Shared `apache/kafka:3.8.1` KRaft Testcontainer helper with readiness checks. |
| `apps/integration/outbox/writer_integration_test.go` | Go Source (`//go:build integration`) | Containerized PostgreSQL integration tests proving atomic commit, rollback, and schema upgrades using embedded `outbox.Migrations`. |
| `apps/integration/relay/relay_integration_test.go` | Go Source (`//go:build integration`) | Containerized Postgres + Kafka tests (E2E, 8-worker concurrency, strict ordering, crash recovery, compaction). |
| `apps/integration/consumer/idempotent_integration_test.go` | Go Source (`//go:build integration`) | Containerized Postgres + Kafka tests (E2E Phase 1→2→3, duplicate race, rollback recovery). |
| `apps/demo/internal/demokit/*` | Go Internal Package | Shared domain models, `amount`/`total_amount` parser, idempotent DDL helpers, and Kafka topic readiness checks. |
| `apps/demo/naive/*` | Go Binary Entry / Tests | Broken sequential dual-write baseline (`:8082`) with `CHAOS_DELAY_MS`, `CHAOS_CRASH_EVERY_N`, and `CHAOS_DROP_RATE` fault hooks. |
| `apps/demo/order-service/*` | Go Binary Entry / Handlers | Resilient producer HTTP API (`:8081`) inserting orders and outbox records atomically with embedded `pkg/relay`. |
| `apps/demo/shipping-service/*` | Go Binary Entry / Handlers | Resilient consumer service (`:8083`) processing shipments via `pkg/consumer` deduplication. |
| `apps/chaos/harness/*` | Go Source | Direct `net/http` Toxiproxy admin controller (`DisableKeepAlives: true` + EOF retry), subprocess `SIGKILL` lifecycle controller, and Kafka inspector. |
| `apps/chaos/scenarios/*_test.go` | Go Integration Tests | Five side-by-side failure scenarios comparing Naive Dual-Write divergence vs. DualGuard zero-loss recovery. |
| `apps/chaos/auditor/*` | Go Source | Mode-aware, set-exact reconciliation engine and report writer (`apps/chaos/results/`). |
| `apps/benchmarks/*` | Go Benchmark (`//go:build integration`) | Containerized `Batch50/100/500` throughput and `p50`/`p95`/`p99` latency benchmarks. |
| `apps/scripts/seed_outbox.go` | Go Script | CLI seeder inserting synthetic `PENDING` outbox events via `pkg/outbox`. |
| `apps/scripts/load_gen.go` | Go Script | Standalone concurrent HTTP load generator (`--url`, `--naive-url`, `--rate`, `--duration`). |
| `apps/scripts/test-consumer/main.go` | Go Script | Test consumer & duplicate-event producer verifying idempotency end-to-end. |

---

### `deployments/` — Local Environment & Observability
| Path | Type | Purpose |
|---|---|---|
| `deployments/Dockerfile` | Dockerfile (Multi-stage) | Two-module static Alpine builder (`WORKDIR /src/apps`, `ARG TARGET_PKG`, non-root `USER dualguard`). |
| `deployments/docker-compose.yml` | Docker Compose (YAML) | Spins up PostgreSQL 16, Kafka 3.8 KRaft, `order-service`, `shipping-service`, `naive-service`, optional `toxiproxy` and telemetry profiles. |
| `deployments/postgres/init.sql` | SQL Init Script | Initializes both `dualguard` (resilient) and `dualguard_naive` (naive baseline) databases. |
| `deployments/prometheus/prometheus.yml` | Prometheus Config (YAML) | Scrape jobs for order-service, shipping-service, and relay metrics. |
| `deployments/grafana/dashboards/*.json` | Grafana JSON | Pre-configured dashboards: outbox lag, throughput, and live chaos telemetry. |
| `deployments/grafana/provisioning/*/*.yml` | Grafana Config (YAML) | Auto-provisions Prometheus datasource and dashboard configurations on boot. |

---

### `docs/` — Specifications & Architecture
| Path | Type | Purpose |
|---|---|---|
| `docs/intro.md` | Markdown | Problem statement, DualGuard solution, and competitive differentiators. |
| `docs/quickstart.md` | Markdown | Prerequisites, Docker/observability quickstart, chaos/benchmark commands, and Go API examples. |
| `docs/sidecar.md` | Markdown | Standalone `apps/cmd/relay` sidecar guide, PostgreSQL `outbox_events` insert contract, wire schema, and TLS/SASL flags. |
| `docs/tech-stack.md` | Markdown | Technology matrix, rejected alternatives, and architectural justification. |
| `docs/prd.md` | Markdown | Product requirements, functional/non-functional criteria, acceptance metrics. |
| `docs/roadmap.md` | Markdown | Sequential 6-phase development milestones and deliverables. |
| `docs/scalability.md` | Markdown | High-scale bottleneck analysis, tiered evolution (1k to 1M ops/sec), and interview defenses. |
| `docs/phases/phase-*.md` | Markdown | Deep-dive phase specifications (Problem, Solution, Deliverables, HLD, LLD, Verification). |
| `docs/phases/plans/` | Markdown | Concrete step-by-step implementation plans per phase. |
| `docs/phases/explanation/` | Markdown | Architectural explanations of what was built, why it is needed, and technical inner mechanics. |
| `docs/structure.md` | Markdown | Complete directory tree, component categorization, and file type index. |
