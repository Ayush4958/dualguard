# Changelog

All notable changes to DualGuard are documented in this file.

The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

> **Pre-`v1.0.0` compatibility policy:** While DualGuard is on `v0.x.y`, minor releases (`v0.x.0`) may include breaking API changes as external adoption validates the SDK contract. Patch releases (`v0.x.y`) are limited to bug fixes, security updates, and documentation.

## [Unreleased] — `v0.1.0` Candidate

### Added
- **Two-module Go workspace split (Phase C):** Isolated the public SDK (`pkg/{event,outbox,relay,consumer}`) at the root `github.com/Ayush4958/dualguard` module on **Go `1.26.0`**, keeping only `google/uuid`, `jackc/pgx/v5`, `segmentio/kafka-go`, `go.opentelemetry.io/otel`, and `go.opentelemetry.io/otel/trace` as direct dependencies. Moved `cmd/`, `demo/`, `chaos/`, `benchmarks/`, `scripts/`, `internal/{telemetry,testinfra}`, and Docker-backed integration tests (`apps/integration/{outbox,relay,consumer}`) into `apps/` (`module github.com/Ayush4958/dualguard/apps`, Go `1.26.0`, `replace github.com/Ayush4958/dualguard => ..`).
- **Embedded migrations and `EnsureSchema` (Phase B):** `pkg/outbox` and `pkg/consumer` embed versioned SQL migrations (`Migrations embed.FS`) and provide advisory-locked, idempotent `EnsureSchema(ctx, pool, opts...)` with custom table name support and legacy index cleanup.
- **Standalone relay sidecar CLI (`apps/cmd/relay`) & container release pipeline (Phase B):** Added `--table`, `--ensure-schema`, `--strict-ordering`, `--version`, `--kafka-tls`, and `--kafka-sasl-{mechanism,user,pass}` flags/env vars, a multi-arch non-root Alpine image (`deployments/Dockerfile`), and `.github/workflows/release.yml` publishing `ghcr.io/ayush4958/dualguard-relay` on `v*` tags.
- **Compile-verified GoDoc examples & docs (Phases A–C):** Added `example_test.go` in `pkg/{outbox,relay,consumer}`, `docs/quickstart.md`, and `docs/sidecar.md`.
- **CI hardening & dependency CVE patching (Phase C):** Upgraded `go.opentelemetry.io/otel*` to `v1.47.0` (`GO-2026-6974`, `GO-2026-6975`, `GO-2026-6505`), `github.com/klauspost/compress` to `v1.20.2` (`GO-2026-6865`), `google.golang.org/grpc` in `apps/` to `v1.83.2` (`GO-2026-6348`, `GO-2026-6061`), and `golang.org/x/net` in `apps/` to `v0.64.0` (`GO-2026-7052`). Added a Go `1.26.x` + `1.27.x` SDK matrix (`GOTOOLCHAIN=local`), separate `apps/` build/vet/unit/integration job, and `govulncheck` across both modules in `.github/workflows/ci.yml`.
- **Core platform (Phases 1–6):** Canonical `pkg/event` envelope (`UUIDv7`, `json.RawMessage`), transactional `pkg/outbox` writer, `FOR UPDATE SKIP LOCKED` `pkg/relay` engine with fenced leases and bounded cleanup, deduplicating `pkg/consumer` runtime, reference demo apps (`apps/demo/{order-service,shipping-service,naive}`), Toxiproxy chaos suite and set-exact consistency auditor (`apps/chaos/`), OpenTelemetry + Prometheus/Grafana observability (`apps/internal/telemetry/`), and containerized benchmarks (`apps/benchmarks/`).

### Changed
- **Public SDK module path & package exposure (Phase A):** Published `github.com/Ayush4958/dualguard` and moved the relay engine from `internal/relay` to `pkg/relay`.
- **Wire payload format (SDK hardening):** Changed `event.Envelope.Payload` to `json.RawMessage` with `json.Valid` enforcement so Kafka values contain readable JSON instead of base64 bytes.
- **Fencing & ordering safety (SDK hardening):** Added migration `000003` (`claim_token`), fenced `relay.Marker` transitions (`MarkPublished`/`MarkFailed`/`ReleaseClaims`), graceful shutdown lease release without burning retries, and opt-in `WithStrictAggregateOrdering`.
- **Production-safe defaults & fail-fast APIs (SDK hardening):** Defaulted `AllowAutoTopicCreation` to `false`; returned explicit errors from `outbox.NewWriter`, `relay.New`, `consumer.New` (returning concrete `*consumer.Consumer`), `consumer.Register`, and invalid `With*` options; added `WithKafkaTransport`, `WithKafkaDialer`, `WithStartOffset`, and `WithSerializer`; enforced `FOR UPDATE SKIP LOCKED` in cleanup/pruning and `Begin`/`Commit` timeouts; rolled back duplicate consumer transactions before committing Kafka offsets.
- **Chaos baseline report clarity (Phase C):** Annotated naive baseline `STATUS: FAILED` reports with `— expected for naive baseline` while preserving the `FAILED` marker for automated assertions.
- **Telemetry tracer scope stability (Phase C):** Documented `"dualguard/relay"` and `"dualguard/consumer"` as stable OpenTelemetry instrumentation scope names.
- **Embedded migrations in integration/benchmark harnesses (Phase C):** Switched `apps/integration/*` and `apps/benchmarks` to read SQL from `outbox.Migrations` and `consumer.Migrations` instead of relative filesystem paths.

### Fixed
- **Toxiproxy admin client `EOF` race (`apps/chaos/harness`):** Replaced `toxiproxy/v2/client`'s default keep-alive `http.Client` (whose `90s` idle timeout exceeded the Toxiproxy server's `60s` `IdleTimeout` and leaked non-2xx response bodies) with a dedicated `DisableKeepAlives: true` client, explicit body draining/closing, and bounded `EOF` retry (`DELETE` + `POST` on `replaceToxic`).
