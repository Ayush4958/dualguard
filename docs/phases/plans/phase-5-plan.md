# Phase 5: Implementation Plan

## Overview
Phase 5 builds DualGuard's automated **Chaos Testing Harness & Consistency Auditor** (`chaos/`) to subject both the **Resilient Outbox** stack (`demo/order-service`, `cmd/relay`, `demo/shipping-service`) and the **Naive Dual-Write** baseline (`demo/naive`) to reproducible network faults, broker blackouts, process crashes (`SIGKILL`), and forced redeliveries—mathematically auditing whether any event loss or duplicate execution occurred.

---

## Key Architectural Decisions & Fixes Over Initial Phase 5 Spec
Reviewing `docs/phases/phase-5-chaos-auditor.md` alongside the existing Phase 1–4 codebase identifies seven critical engineering gaps addressed by this plan:

1. **Preventing Kafka Metadata Bypass of Toxiproxy (`ADVERTISED_LISTENERS`):**
   - If Kafka advertises `localhost:9092` or `kafka:29092`, `kafka-go` only connects to Toxiproxy for the initial bootstrap `Metadata` lookup and sends all subsequent `Produce`, `Fetch`, and `JoinGroup` RPCs directly to Kafka—silently bypassing TCP toxics.
   - **Fix:** In the chaos test network (`suite_test.go`), boot Shopify Toxiproxy (`ghcr.io/shopify/toxiproxy:2.9.0`) first on a shared Docker network, read its host-mapped proxy port (`P_KF`), create a proxy forwarding `0.0.0.0:19092 -> kafka:29092`, and then start Kafka advertising `PLAINTEXT://kafka:29092,EXTERNAL://127.0.0.1:<P_KF>`. Kafka's internal quorum stays direct on `kafka:29092` while 100% of host service traffic is forced through Toxiproxy.
2. **Valid Shopify Toxiproxy v2 TCP Toxic Primitives (`toxiproxy.go`):**
   - Shopify Toxiproxy operates on TCP streams (`net.Conn`) rather than raw IP/UDP packets and has no `"packet_drop"` toxic type (using it fails with HTTP `400`).
   - **Fix:** Model network faults using valid Toxiproxy v2 toxics: `bandwidth` (`rate: 0` for broker blackhole), `latency` (`latency`, `jitter` for high latency spikes), `reset_peer` / `timeout` with `toxicity: 0.35` (for 35% stochastic connection drops), and `limit_data` (for partial-write stalls).
3. **Mode-Aware & Set-Exact Consistency Reconciliation (`consistency_checker.go`):**
   - `phase-5-chaos-auditor.md` LLD queries `outbox_events` and `idempotency_keys` unconditionally and computes `orders - COUNT(shipments)`. That breaks on `dualguard_naive` (SQLSTATE `42P01`: neither table exists) and produces false passes if 1 lost order is masked by 1 duplicate shipment (`1 - 1 == 0`). Also, `COUNT(*) FROM idempotency_keys` measures *unique* claimed events (`1,000` even when `0` duplicates occurred), not suppressed duplicate deliveries.
   - **Fix:** Support `TargetMode` (`ModeResilient` vs `ModeNaive`), compute `UniqueShipments` (`COUNT(DISTINCT order_id)`), `TotalShipments`, set-level `MissingOrderIDs`, and `DuplicateShipments = TotalShipments - UniqueShipments`. Derive `DuplicatesSuppressed` accurately from Kafka topic deliveries (`TotalMessagesDelivered - UniqueIdempotencyKeys`) rather than counting unique rows in `idempotency_keys`.
4. **Compiled Binary Subprocess Control for Clean `SIGKILL` (`process.go`):**
   - Killing a `go run ...` command sends `SIGKILL` to the `go` toolchain wrapper while leaving the child HTTP/relay binary alive holding TCP ports.
   - **Fix:** Pre-compile static/local binaries once per test run (`order-service`, `shipping-service`, `naive`, `cmd/relay`) into a temporary bin directory, launch them directly via `exec.Cmd`, and execute portable `os.Process.Kill()` (`SIGKILL`) + `Wait()` teardown cleanly across both Linux/WSL2 and Windows.
5. **Relay Reaper & Retry Tunability Under Chaos (`cmd/relay/main.go`, `demo/order-service/main.go`):**
   - `cmd/relay` currently hardcodes `DefaultClaimTimeout` (`30s`) and `DefaultMaxRetries` (`10`) without CLI/env overrides, forcing crash-recovery tests with abandoned `PROCESSING` locks to stall unnecessarily.
   - **Fix:** Expose optional `--claim-timeout` / `CLAIM_TIMEOUT` and `--max-retries` / `RELAY_MAX_RETRIES` flags cleanly in `cmd/relay/main.go` and `demo/order-service/main.go` while keeping existing production defaults intact.
6. **Clean Offset-Reset Mechanism for Forced Redelivery (`kafka_inspector.go` + `duplicate_delivery_test.go`):**
   - After consumer processes cleanly stop and close their consumer group reader (`LeaveGroup`), `KafkaInspector` deletes/resets the consumer group offsets (`DeleteGroups` / `OffsetCommit` to offset `0`), so restarting both `shipping-service` and `naive` replays every prior message in Kafka.
7. **Fast Shared-Cluster Integration Execution + Full-Scale CLI Targets:**
   - Booting separate Docker container triads per scenario would take 15–20+ minutes. `chaos/scenarios/suite_test.go` uses a single `TestMain` managing one shared `postgres:16-alpine` + `apache/kafka:3.8.1` + `toxiproxy` network, resetting DB tables, Kafka topics, and Toxiproxy toxics between scenarios. Load counts and outage windows default to fast deterministic CI sizes (env-overridable via `CHAOS_ORDERS` and `CHAOS_OUTAGE_DURATION`) while `make chaos-naive` and `make chaos-outbox` run full balance-sheet comparisons and save JSON/text artifacts to `chaos/results/`.

---

## Implementation Steps

### Step 1: Dependencies, Relay/Service Chaos Flags & Infra Targets

**What to do:**
- Add `github.com/Shopify/toxiproxy/v2` to `go.mod` via `go get github.com/Shopify/toxiproxy/v2/client`.
- Expose optional `--claim-timeout` (`CLAIM_TIMEOUT`), `--max-retries` (`RELAY_MAX_RETRIES`), `--base-backoff` (`RELAY_BASE_BACKOFF`), and `--publish-timeout` (`RELAY_PUBLISH_TIMEOUT`) flags in `cmd/relay/main.go`, and optional `RELAY_MAX_RETRIES` in `demo/order-service/main.go`, preserving all `internal/relay` defaults.
- Add optional `toxiproxy` service under `profiles: ["chaos"]` in `deployments/docker-compose.yml` (ports `8474`, `15432`, `19092`) and add `chaos-up`, `chaos-naive`, `chaos-outbox`, and `test-chaos` targets in `Makefile`.

**Done when:**
- `go build ./...` compiles cleanly with zero CGo (`CGO_ENABLED=0`) and default `make up` / `make demo-up` remain unaffected.

---

### Step 2: Chaos Harness Package (`chaos/harness/`)

**What to do:**
- `chaos/harness/toxiproxy.go`:
  - `ProxyController` wrapping `toxiproxy.Client` (`NewProxyController(adminURL)`).
  - Helpers to register/reset proxies (`EnsureProxy(name, listen, upstream)`), cleanly toggle toxics (`InjectBlackhole`, `InjectLatencySpike(latencyMs, jitterMs, toxicity)`, `InjectResetPeer(timeoutMs, toxicity)`, `InjectLimitData(bytes, toxicity)`), and `ClearAllToxics()`.
- `chaos/harness/process.go`:
  - `ProcessController` and `ManagedProcess` wrapping `exec.Cmd` on compiled binary paths (plus `BuildBinary(ctx, pkgPath, outPath)` helper):
    - Captures stdout/stderr in thread-safe ring/bytes buffers for failure diagnostics.
    - Supports `Start()`, `Kill()` (`SIGKILL` / `os.Kill`), `StopGraceful(timeout)` (`os.Interrupt` -> fallback `Kill`), `Wait()`, `Restart()`, and `WaitHealthy(ctx, healthURL, timeout)`.
- `chaos/harness/kafka_inspector.go`:
  - `KafkaInspector` using `github.com/segmentio/kafka-go` directly against broker or proxy endpoints:
    - `TopicStats(ctx, topic)` (per-partition earliest/latest offsets and total message count).
    - `CountMessages(ctx, topic)` and `ListEventIDs(ctx, topic)` (for exact audit reconciliation).
    - `ResetGroupOffsets(ctx, groupID, topic)` (resets group offsets via `DeleteGroups` / `OffsetCommit` when group is empty).
- `chaos/harness/harness_test.go`:
  - Fast unit tests (no Docker): `httptest.NewServer` verifying Toxiproxy REST calls (`EnsureProxy`, `InjectBlackhole`, `InjectLatencySpike`, `InjectResetPeer`, `ClearAllToxics`), and a real helper subprocess test exercising `BuildBinary` / `Start` / abrupt `Kill()` cleanly.

**Done when:**
- `go test -v -race -count=1 ./chaos/harness/...` passes without Docker.

---

### Step 3: Consistency Auditor & Reporting (`chaos/auditor/`)

**What to do:**
- `chaos/auditor/consistency_checker.go`:
  - Define `TargetMode` (`ModeResilient`, `ModeNaive`), `AuditConfig`, and `AuditRecord`:
    - `Scenario`, `TargetArchitecture`, `StartedAt`, `DurationMs`
    - `CommittedOrders`, `OutboxEventsStaged`, `OutboxEventsDrained`, `OutboxEventsFailed`
    - `KafkaMessagesObserved`
    - `UniqueShipments`, `TotalShipments`, `DuplicatesSuppressed`, `DuplicateShipments`
    - `MissingOrderIDs`, `Discrepancy` (`int64(len(MissingOrderIDs)) + DuplicateShipments`), `Passed bool`
  - Implement `Auditor.RunAudit(ctx)` handling both DBs on the same or separate Postgres pools:
    - Queries committed `orders` IDs and consumer `shipments` (`order_id`, row counts).
    - Computes exact set diff (`MissingOrderIDs`, `UniqueShipments`, `DuplicateShipments`).
    - In `ModeResilient`: queries `outbox_events` (`total`, `PUBLISHED`, `FAILED`) and `idempotency_keys`; reconciles Kafka observations vs unique keys.
    - Passes iff `len(MissingOrderIDs) == 0 && DuplicateShipments == 0 && (ModeNaive || OutboxEventsStaged == CommittedOrders)`.
  - Add `WaitUntilConsistent(ctx, timeout)` polling helper so resilient recovery scenarios wait deterministically for eventual convergence without brittle fixed `time.Sleep` calls.
- `chaos/auditor/report.go`:
  - `FormatTerminalReport(rec *AuditRecord) string` producing the structured consistency balance sheet box (matching Section 4 output layout cleanly for both Naive and DualGuard targets).
  - `WriteReportArtifacts(dir string, rec *AuditRecord) (jsonPath, txtPath string, err error)` writing timestamped JSON and ASCII reports to `chaos/results/`.
- `chaos/auditor/auditor_test.go`:
  - Fast unit tests covering: exact pass (`0` discrepancy), silent dual-write loss (`MissingOrderIDs > 0`), masked-count bug defense (`1 lost + 1 duplicate` must report `Discrepancy == 2, Passed == false`, NOT `0`), terminal formatting, and JSON/text artifact output.

**Done when:**
- `go test -v -race -count=1 ./chaos/auditor/...` passes without Docker.

---

### Step 4: Shared Chaos Integration Infrastructure (`chaos/scenarios/suite_test.go`)

**What to do:**
- Create `chaos/scenarios/suite_test.go` (`//go:build integration`):
  - `TestMain` boots one Docker network (`testcontainers/network`) containing:
    1. `postgres:16-alpine` (alias `postgres`, initialized with `dualguard` + `dualguard_naive` databases).
    2. `ghcr.io/shopify/toxiproxy:2.9.0` (exposing `8474`, `15432`, `19092`), immediately configuring proxies `pg-proxy` (`0.0.0.0:15432 -> postgres:5432`) and `kafka-proxy` (`0.0.0.0:19092 -> kafka:29092`).
    3. `apache/kafka:3.8.1` (alias `kafka`, configured with `KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://kafka:29092,EXTERNAL://127.0.0.1:<P_KF>`).
  - Builds binaries once into `tDir` (`order-service`, `shipping-service`, `naive`, `cmd-relay`).
  - Exposes scenario helpers: `setupCleanScenario(t)`, `seedOrdersViaHTTP(ctx, baseURL, n)`, `CHAOS_ORDERS` / `CHAOS_OUTAGE_DURATION` env knobs, and `recordScenarioResult(t, rec)` (logs terminal balance sheet + writes `chaos/results/*.json` & `*.txt`).

**Done when:**
- Shared harness boots cleanly, verified via Toxiproxy TCP routing (`127.0.0.1:<P_KF>` carries real Kafka RPCs).

---

### Step 5: Side-by-Side Chaos Scenarios (`chaos/scenarios/*_test.go`)

**What to do:**
Implement all 5 `//go:build integration` scenario files (running **both Naive Baseline** and **DualGuard Outbox** targets per failure mode where applicable):
1. `crash_after_db_write_test.go`:
   - **Naive (`TestChaos_CrashAfterDBWrite_Naive`):** Starts `naive` with `CHAOS_DELAY_MS` / `CHAOS_CRASH_EVERY_N` under concurrent/sequential order traffic (and direct `ProcessController.Kill()`), restarts crashed processes, runs `Auditor`: asserts naive suffers lost orders (`MissingOrderIDs > 0`, `Passed == false`).
   - **DualGuard (`TestChaos_CrashAfterDBWrite_Outbox`):** Runs `order-service` + `shipping-service`, sends orders while repeatedly terminating (`SIGKILL`) and restarting `order-service` mid-load: asserts every acknowledged order + committed DB row finishes with `Discrepancy == 0, Passed == true`.
2. `broker_unavailable_test.go`:
   - **Naive (`TestChaos_BrokerUnavailable_Naive`):** Injects `blackhole` on `kafka-proxy` for outage window (`default 12s`, `30s` with `CHAOS_OUTAGE_DURATION=30s`) while sending orders to `:8082`: commits fail publish, leaving orphaned DB orders (`Discrepancy > 0, Passed == false`).
   - **DualGuard (`TestChaos_BrokerUnavailable_Outbox`):** Cuts TCP traffic to Kafka (`blackhole`) under load, verifies `orders` & `outbox_events` keep committing locally, removes `blackhole`, and confirms relay exponential backoff drains all queued events to `shipping-service` (`Discrepancy == 0, Passed == true`).
3. `network_partition_test.go`:
   - **Naive & DualGuard (`TestChaos_NetworkPartition_NaiveVsOutbox`):** Injects Toxiproxy `latency` (`800ms` + `1200ms` jitter) combined with `reset_peer` (`toxicity: 0.35` = 35% connection drops) against `kafka-proxy` while streaming orders, clears toxics, and audits: naive shows permanent event drops/duplicates (`Passed == false`), while DualGuard converges to `Discrepancy == 0, Passed == true`.
4. `relay_crash_recovery_test.go`:
   - **DualGuard (`TestChaos_RelayCrashRecovery`):** Runs `order-service` (`ENABLE_RELAY=false`), `shipping-service`, and standalone `cmd/relay` (`CLAIM_TIMEOUT=2s`) through `kafka-proxy` with latency injection (`150ms`), sends batch of orders, delivers `SIGKILL` to `cmd/relay` mid-batch (`PROCESSING`/`PENDING` rows remaining), restarts `cmd/relay`, waits for reaper + worker pool recovery, and confirms `Discrepancy == 0, Passed == true` (including idempotent handling if any pre-ACK row redelivers).
5. `duplicate_delivery_test.go`:
   - **Naive vs DualGuard (`TestChaos_DuplicateDelivery_NaiveVsOutbox`):** Runs normal batches on both stacks, stops consumers cleanly, calls `KafkaInspector.ResetGroupOffsets` to replay topics from offset `0`, restarts consumers: asserts `Naive` executes duplicate shipments (`DuplicateShipments == N, Passed == false`), while `DualGuard` traps 100% of replayed events (`DuplicateShipments == 0, MissingOrderIDs == 0, DuplicatesSuppressed >= N, Passed == true`).

**Done when:**
- `go test -v -race -tags=integration -p 1 -count=1 ./chaos/scenarios/...` passes with all DualGuard assertions hitting `Discrepancy == 0` and all Naive assertions proving non-zero state divergence/duplication, writing reports to `chaos/results/`.

---

### Step 6: Verification, CLI Balance Sheets & Documentation Sync

**What to do:**
- Run fast unit tests across all packages (`go test -v -race -count=1 ./...`) and integration suite (`go test -v -race -tags=integration -p 1 -count=1 ./chaos/...`).
- Execute `make chaos-naive` and `make chaos-outbox` verifying readable terminal balance sheets and JSON report artifacts in `chaos/results/`.
- Update `README.md`, `docs/structure.md`, `docs/scalability.md`, and populate `docs/phases/explanation/phase-5.md`.

**Done when:**
- All unit tests, chaos integration tests, and `make chaos-*` runs succeed cleanly, and Phase 5 docs accurately reflect verified code and outputs.

---

## Implementation Order & Dependency Chain

```mermaid
flowchart TD
    S1["Step 1: toxiproxy/v2 Dep, Relay Flags<br/>& Compose Chaos Profile"] --> S2["Step 2: Chaos Harness<br/>(toxiproxy, process, kafka_inspector)"]
    S1 --> S3["Step 3: Consistency Auditor<br/>& Report Formatter"]
    S2 --> S4["Step 4: Shared Chaos Suite<br/>(TestMain Network + Binaries)"]
    S3 --> S4
    S4 --> S5["Step 5: 5 Side-by-Side<br/>Chaos Scenarios"]
    S5 --> S6["Step 6: CLI Verification &<br/>Docs / Explanation Sync"]
```

---

## Phase 5 Completion Checklist

| # | Criterion | Verification Command |
|---|---|---|
| 1 | `chaos/harness`, `chaos/auditor`, and `cmd/relay` changes compile & pass `-race` unit tests | `go test -v -race -count=1 ./chaos/harness/... ./chaos/auditor/...` |
| 2 | Full codebase compiles with zero CGo (`CGO_ENABLED=0`) | `go build ./...` |
| 3 | All 5 side-by-side chaos scenarios pass (`//go:build integration`) proving Naive loss/duplication vs DualGuard `Discrepancy == 0` | `go test -v -race -tags=integration -p 1 -count=1 ./chaos/scenarios/...` |
| 4 | `make chaos-naive` & `make chaos-outbox` output balance sheets and write JSON artifacts to `chaos/results/` | `make chaos-naive` / `make chaos-outbox` |
| 5 | `README.md`, `docs/structure.md`, `docs/scalability.md`, and `docs/phases/explanation/phase-5.md` synced | Manual inspection |
