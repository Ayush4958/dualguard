# Phase 6: Implementation Plan

## Overview
Phase 6 delivers end-to-end **Observability, Performance Benchmarking & Final Documentation**:
1. **Distributed Tracing & Prometheus Metrics (`internal/telemetry/`):** W3C Trace Context propagation (`traceparent`) across HTTP → PostgreSQL `outbox_events.headers` → Kafka record headers → Idempotent Consumer, paired with Prometheus metrics (`dualguard_outbox_lag_total`, `dualguard_relay_publish_duration_seconds`, `dualguard_consumer_dedup_hits_total`, `dualguard_consumer_processing_latency_seconds`).
2. **Service Instrumentation & Live Load Generator (`cmd/relay/`, `demo/`, `scripts/load_gen.go`):** Exposes `/metrics` across `order-service` (`:8081`), `naive-service` (`:8082`), `shipping-service` (`:8083`), and standalone `cmd/relay` (`:9091`), plus a rate-limited CLI load generator.
3. **Observability Infrastructure (`deployments/`):** Prometheus scrape config, Grafana auto-provisioned datasource + **Consistency & Lag** / **Chaos & Divergence** dashboards, and Jaeger OTLP trace collection under a clean Compose `telemetry` profile.
4. **Throughput & Latency Benchmarks (`benchmarks/`):** Containerized benchmarks measuring batch throughput (`50`, `100`, `500`) and end-to-end commit-to-consumer P50/P95/P99 latency.

---

## Key Architectural Decisions & Fixes Over Initial Phase 6 Spec
Reviewing `docs/phases/phase-6-telemetry-benchmarks.md` against Phases 1–5 identifies five concrete gaps addressed by this plan:

1. **Metric Name Unification (`dualguard_*`):**
   - `phase-6-telemetry-benchmarks.md` Section 2 lists `outbox_lag_total` / `relay_publish_duration_seconds` / `consumer_dedup_hits_total`, whereas Section 6.2 LLD uses `dualguard_outbox_lag_total` / `dualguard_relay_publish_duration_seconds` / `dualguard_consumer_dedup_hits_total`. Mixing prefixes would leave Grafana panels empty.
   - **Fix:** Standardize exclusively on `dualguard_*` across `internal/telemetry/metrics.go`, both Grafana dashboard JSON files, and docs.
2. **Global W3C Propagator + Non-Mutating Auto-Injection Without Coupling `pkg/*` to Prometheus:**
   - Default OpenTelemetry `otel.GetTextMapPropagator()` is a no-op unless explicitly configured, so `InjectTraceHeaders` silently writes nothing unless `InitTracing` registers `propagation.TraceContext{}` + `Baggage{}`. Also `map[string]string` injection panics if `Headers == nil`.
   - **Fix:** `internal/telemetry.InitTracing(...)` configures both the `TracerProvider` (OTLP gRPC when endpoint configured, local SDK provider otherwise) and global W3C propagator, and guards against `nil` maps. `pkg/outbox` injects W3C context cleanly into a copied map during `Enqueue`, `internal/relay` extracts/links trace context and accepts an optional `Observer` (`WithObserver`), and `pkg/consumer` extracts parent trace context from `env.Headers` (falling back to Kafka `msg.Headers`) and invokes an optional `Observer` (`WithObserver`)—keeping public `pkg/*` libraries decoupled from Prometheus singletons.
3. **Real Outbox Lag Poller & Service `/metrics` Wiring:**
   - `OutboxLag` requires active SQL polling rather than per-batch estimates alone, and `cmd/relay` currently has no HTTP server for Prometheus scraping.
   - **Fix:** Implement `telemetry.StartOutboxLagCollector(...)` polling `PENDING`/`IN_FLIGHT`/`FAILED` counts + oldest pending event age (`dualguard_outbox_oldest_pending_seconds`), expose `/metrics` on `order-service`, `shipping-service`, `naive-service`, and `cmd/relay` (`--metrics-addr`, default `:9091`), and add `dualguard_naive_orders_total` + `dualguard_naive_publish_failures_total` so Grafana visually contrasts naive divergence.
4. **Profile-Isolated Compose Observability & Missing `scripts/load_gen.go`:**
   - Keeping `make up` lean (`postgres` + `kafka`) preserves fast Phases 1–5 integration loops while `make telemetry-up` starts `prometheus` (`:9090`), `grafana` (`:3000`), `jaeger` (`:16686`, OTLP `:4317`), and the instrumented demo services scraping Docker service DNS targets directly (`order-service:8081`, `shipping-service:8083`, `naive-service:8082`).
   - Add the missing `scripts/load_gen.go` referenced in Section 4 (`go run ./scripts/load_gen.go --rate=500`).
5. **Fast Zero-Docker `make test` Preserved via `//go:build integration` Benchmarks:**
   - Placing Testcontainers benchmark setup in unconditional `TestMain` inside `benchmarks/` would force Docker startup on every `go test ./...` unit test run.
   - **Fix:** Gate `benchmarks/` Testcontainers setup behind `//go:build integration` (supporting external `BENCH_DATABASE_URL`/`BENCH_KAFKA_BROKERS` override when already running), keeping `make test` completely Docker-free while `make bench` runs full end-to-end throughput & latency benchmarks.

---

## Implementation Steps

### Step 1: OTel/Prometheus Dependencies & Decoupled Observer Hooks

**What to do:**
- Add `github.com/prometheus/client_golang/prometheus`, `go.opentelemetry.io/otel/sdk`, `go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracegrpc` (pinning `GOTOOLCHAIN=go1.26.0` so `go 1.26.0` stays pinned).
- Update `pkg/outbox/writer.go`: inject active W3C trace context (`otel.GetTextMapPropagator().Inject(ctx, propagation.MapCarrier(headers))`) into a cloned `headers` map inside `Enqueue` when active trace context exists.
- Add `Observer` interface & `WithObserver(Observer)` option in `internal/relay/` (`OnPublishBatch(duration, publishedCount, failedCount)`, `OnStaleReclaim(count)`), plus `relay.publish` trace span linking/extracting envelope trace headers.
- Add `Observer` interface & `WithObserver(Observer)` option in `pkg/consumer/` (`OnProcessed(eventType, e2eLatency)`, `OnDedupHit(eventType)`, `OnError(eventType)`), plus W3C trace extraction from `env.Headers` (falling back to Kafka `msg.Headers`) starting `consumer.process` span around `executeInTransaction`.

**Done when:**
- `go build ./...` and existing `-race` unit tests across `pkg/*` and `internal/relay` pass without behavior regressions.

---

### Step 2: Telemetry Package (`internal/telemetry/`)

**What to do:**
- `internal/telemetry/tracing.go`:
  - `TracingConfig` (`ServiceName`, `OTLPEndpoint`, `SampleRatio`, `Insecure`), `InitTracing(ctx, cfg) (shutdown func(context.Context) error, err error)` registering global `TracerProvider` and W3C `TraceContext` + `Baggage` propagator.
  - Nil-safe `InjectTraceHeaders(ctx, headers)`, `ExtractTraceHeaders(ctx, headers)`, and `Tracer()`.
- `internal/telemetry/metrics.go`:
  - Isolated `prometheus.Registry` or default-compatible registration exposing canonical metrics:
    - `dualguard_outbox_lag_total` (Gauge, label `status`: `PENDING`, `IN_FLIGHT`, `FAILED`)
    - `dualguard_outbox_oldest_pending_seconds` (Gauge)
    - `dualguard_relay_publish_duration_seconds` (Histogram)
    - `dualguard_relay_events_published_total` (Counter)
    - `dualguard_relay_events_failed_total` (Counter)
    - `dualguard_relay_stale_reclaimed_total` (Counter)
    - `dualguard_consumer_dedup_hits_total` (Counter)
    - `dualguard_consumer_events_processed_total` (Counter)
    - `dualguard_consumer_processing_latency_seconds` (Histogram)
    - `dualguard_naive_orders_total` (Counter, label `outcome`: `published`, `publish_failed`, `dropped`)
  - `MetricsHandler() http.Handler`, `StartOutboxLagCollector(...)`, `NewRelayObserver()`, and `NewConsumerObserver()`.
- `internal/telemetry/telemetry_test.go`:
  - Unit tests verifying: W3C `traceparent` round-trip (`InjectTraceHeaders` → `ExtractTraceHeaders` preserving trace ID), nil-map guard, Prometheus counter/histogram updates, and `/metrics` HTTP scrape formatting.

**Done when:**
- `go test -v -race -count=1 ./internal/telemetry/...` passes without Docker.

---

### Step 3: Wire Telemetry Into Services & Load Generator (`cmd/relay/`, `demo/`, `scripts/`)

**What to do:**
- Wire `InitTracing`, `/metrics` HTTP endpoint, `Metrics` observers, and HTTP span middleware cleanly into:
  - `demo/order-service/` (`:8081/metrics`, incoming/outgoing HTTP trace spans, `telemetry.NewRelayObserver`, `StartOutboxLagCollector`).
  - `demo/shipping-service/` (`:8083/metrics`, `telemetry.NewConsumerObserver`, consumer `env.Headers` trace linking).
  - `demo/naive/` (`:8082/metrics`, recording `dualguard_naive_orders_total{outcome=...}` and `dualguard_consumer_events_processed_total` parity).
  - `cmd/relay/main.go` (`--metrics-addr` / `METRICS_ADDR` default `:9091`, `/metrics` + `/healthz`, `InitTracing`, `NewRelayObserver`, `StartOutboxLagCollector`).
- Create `scripts/load_gen.go`: rate-limited HTTP load generator (`--url`, `--naive-url`, `--rate`, `--duration`, `--concurrency`) printing summary throughput/failure stats for live Grafana and chaos runs.

**Done when:**
- `go build ./...` compiles all binaries cleanly (`CGO_ENABLED=0` static Alpine build compatible).

---

### Step 4: Observability Stack, Grafana Dashboards & Makefile Targets (`deployments/`, `Makefile`)

**What to do:**
- `deployments/prometheus/prometheus.yml`: scrapes `order-service:8081`, `shipping-service:8083`, `naive-service:8082` on a `5s` interval.
- `deployments/grafana/provisioning/datasources/default.yml`: provisions Prometheus datasource (`uid: dualguard-prom`, URL `http://prometheus:9090`, `isDefault: true`).
- `deployments/grafana/provisioning/dashboards/default.yml`: auto-loads `/var/lib/grafana/dashboards`.
- `deployments/grafana/dashboards/consistency.json`: **DualGuard: Consistency & Lag** dashboard querying `dualguard_outbox_lag_total`, `dualguard_outbox_oldest_pending_seconds`, `dualguard_relay_events_published_total`, `dualguard_consumer_events_processed_total`, `dualguard_consumer_processing_latency_seconds`, and `dualguard_consumer_dedup_hits_total`.
- `deployments/grafana/dashboards/chaos-test.json`: **DualGuard: Chaos & Divergence** dashboard contrasting `dualguard_relay_events_failed_total`, `dualguard_relay_stale_reclaimed_total`, `dualguard_consumer_dedup_hits_total`, `dualguard_outbox_lag_total`, and `dualguard_naive_orders_total` failure rates.
- Update `deployments/docker-compose.yml`: add `prometheus` (`prom/prometheus:v2.55.1`, `:9090`), `grafana` (`grafana/grafana:11.3.0`, `:3000`), and `jaeger` (`jaegertracing/all-in-one:1.62.0`, `:16686` UI + `:4317` OTLP gRPC) under `profiles: ["telemetry"]`, and pass optional `OTEL_EXPORTER_OTLP_ENDPOINT` to demo services (`jaeger:4317` default in telemetry stack, empty no-op otherwise).
- Update `Makefile`: add `telemetry-up`, `telemetry-down`, and `bench`.

**Done when:**
- `docker compose -f deployments/docker-compose.yml --profile telemetry config` validates cleanly; `make telemetry-up` brings up healthy services + Prometheus + Grafana + Jaeger, `/metrics` endpoints scrape green, Grafana dashboards provision cleanly, and `make telemetry-down` cleans up.

---

### Step 5: Throughput & Latency Benchmark Suite (`benchmarks/`)

**What to do:**
- `benchmarks/bench_suite_test.go` (`//go:build integration`): `TestMain` booting shared `postgres:16-alpine` + `apache/kafka:3.8.1` (or attaching to `BENCH_DATABASE_URL` + `BENCH_KAFKA_BROKERS` if provided) cleanly once.
- `benchmarks/throughput_test.go` (`//go:build integration`):
  - `BenchmarkOutboxThroughput_Batch50`, `BenchmarkOutboxThroughput_Batch100`, `BenchmarkOutboxThroughput_Batch500` writing & draining outbox batches via `pkg/outbox` + `internal/relay`, reporting sustained `events/sec`.
- `benchmarks/latency_test.go` (`//go:build integration`):
  - `BenchmarkEndToEndLatency_P99` measuring end-to-end commit-to-consumer handler completion latency across events and reporting `p50_ms`, `p95_ms`, and `p99_ms` via `b.ReportMetric`.

**Done when:**
- `make bench` completes cleanly in WSL2 printing real `events/sec` and P50/P95/P99 latency metrics, while `make test` remains fast and Docker-free.

---

### Step 6: End-to-End Verification & Final Documentation Sync

**What to do:**
- Run `go build ./...`, `go test -v -race -count=1 ./...`, `go test -v -race -tags=integration -p 1 -count=1 ./internal/telemetry/... ./pkg/... ./internal/relay/...`, live telemetry Compose smoke check (Prometheus + Grafana + Jaeger + `/metrics` + `load_gen.go`), and `make bench`.
- Sync final project docs with empirically observed values:
  - `README.md` (mark Phase 6 **Complete & Verified**, document `make telemetry-up`, `make bench`, Grafana `:3000`, Prometheus `:9090`, Jaeger `:16686`).
  - `docs/structure.md` (add `internal/telemetry/telemetry_test.go`, `benchmarks/bench_suite_test.go`, `scripts/load_gen.go`, `docs/phases/plans/phase-6-plan.md`).
  - `docs/scalability.md` (update Milestone 6 status tracker with real measured `events/sec` throughput and P50/P95/P99 latency).
  - `docs/phases/explanation/phase-6.md` (document architecture, verification results, and metric/trace data flows accurately).

**Done when:**
- All unit, integration, telemetry Compose, and benchmark checks pass after final code edits, and all documentation is complete and accurate.

---

## Implementation Order & Dependency Chain

```mermaid
flowchart TD
    S1["Step 1: OTel/Prometheus Deps &<br/>Outbox/Relay/Consumer Observers"] --> S2["Step 2: internal/telemetry<br/>(Tracing, Metrics & Tests)"]
    S2 --> S3["Step 3: Wire /metrics + Tracing<br/>& scripts/load_gen.go"]
    S3 --> S4["Step 4: Prometheus, Grafana Dashboards<br/>& Compose telemetry profile"]
    S1 --> S5["Step 5: Containerized Throughput<br/>& P99 Latency Benchmarks"]
    S4 --> S6["Step 6: Telemetry Smoke Run,<br/>Benchmarks & Docs Sync"]
    S5 --> S6
```

---

## Phase 6 Completion Checklist

| # | Criterion | Verification Command |
|---|---|---|
| 1 | Codebase compiles cleanly (`CGO_ENABLED=0`) & unit suite passes with `-race` | `go build ./... && go test -v -race -count=1 ./...` |
| 2 | `internal/telemetry` W3C propagation & Prometheus metric tests pass | `go test -v -race -count=1 ./internal/telemetry/...` |
| 3 | Telemetry stack (`order-service`, `shipping-service`, `naive-service`, `prometheus`, `grafana`, `jaeger`) boots healthy and scrapes `/metrics` | `make telemetry-up` + `/metrics` & Grafana health check |
| 4 | End-to-end throughput (`Batch50/100/500`) & P50/P95/P99 latency benchmarks pass and print metrics | `make bench` |
| 5 | `README.md`, `docs/structure.md`, `docs/scalability.md`, and `docs/phases/explanation/phase-6.md` synced | Manual inspection |
