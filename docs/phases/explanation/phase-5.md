# Phase 5 Explanation: Chaos Testing Harness & Consistency Auditor

## 1. What Was Built
1. **Chaos Harness (`chaos/harness/`):**
   - `toxiproxy.go`: `ProxyController` and `ChaosProxy` wrapping `github.com/Shopify/toxiproxy/v2/client` (`v2.12.0`) to provision proxies and toggle `bandwidth` (bidirectional `InjectBlackhole`), `latency`, `reset_peer`, `timeout`, and `limit_data` TCP toxics plus `Disable`/`Enable` socket severance.
   - `process.go`: `BuildBinary`, `ManagedProcess`, and `ProcessController` compiling standalone OS binaries upfront and providing portable `Start`, abrupt `Kill()` (`SIGKILL`), graceful `Stop`, `Restart`, health polling, and thread-safe stdout/stderr log capture.
   - `kafka_inspector.go`: `KafkaInspector` ensuring partition leadership, reading partition first/last offsets (`CountMessages`), reading `event.Envelope` payloads (`ReadAllEnvelopes`), and resetting consumer group offsets via `DeleteGroups` (`ResetGroupOffsets`).
   - `harness_test.go`: Fast unit tests verifying Toxiproxy REST API calls against `httptest.NewServer` and real subprocess termination.
2. **Consistency Auditor & Reporting (`chaos/auditor/`):**
   - `consistency_checker.go`: Mode-aware (`ModeResilient` vs. `ModeNaive`), set-exact reconciliation engine (`ReconcileSnapshot`, `Auditor.RunAudit`, `Auditor.WaitUntilConsistent`) tracking `MissingOrderIDs`, `DuplicateShipments`, `PhantomOrderIDs`, `OutboxEventsStaged`/`Drained`/`Failed`, `IdempotencyKeysCount`, and Kafka-observed `DuplicatesSuppressed`.
   - `report.go`: ASCII consistency balance sheet renderer (`FormatTerminalReport`) and JSON/text artifact writer (`WriteReportArtifacts` $\rightarrow$ `chaos/results/`).
   - `auditor_test.go`: Unit tests validating set reconciliation, masked loss+duplicate detection, outbox staging checks, and report serialization.
3. **Side-by-Side Chaos Scenarios (`chaos/scenarios/`):**
   - `suite_test.go`: Shared `TestMain` orchestrating `postgres:16-alpine` (`dualguard` + `dualguard_naive`), `ghcr.io/shopify/toxiproxy:2.12.0`, and `apache/kafka:3.8.1` on one Docker network and pre-building `order-service`, `shipping-service`, `naive`, and `cmd/relay`.
   - `crash_after_db_write_test.go`: Abrupt crashes after commit (`CHAOS_CRASH_EVERY_N=3` on Naive vs. periodic + mid-burst `SIGKILL` on DualGuard `order-service`).
   - `broker_unavailable_test.go`: Complete Kafka TCP severance via Toxiproxy `Disable()`/`Enable()` under live order load.
   - `network_partition_test.go`: High latency jitter (`1800ms` $\pm$ `1200ms`), `limit_data` connection churn (`700B`), and `35%` delayed `reset_peer` drops (`1500ms`).
   - `relay_crash_recovery_test.go`: Abrupt `SIGKILL` of standalone `cmd/relay` mid-batch followed by restart and `CLAIM_TIMEOUT=2s` lease reclamation.
   - `duplicate_delivery_test.go`: Consumer group offset rewind (`ResetGroupOffsets`) plus injected duplicate Kafka messages against both Naive and DualGuard consumers.
4. **Resilience & Configuration Hardening (`pkg/consumer/`, `cmd/relay/`, `demo/order-service/`):**
   - `pkg/consumer/idempotent.go`: Reconnects `kafka.Reader` automatically across transient `io.EOF`/broker-drop failures while `ctx.Err() == nil` and tolerates post-DB-commit offset-commit failures because `idempotency_keys` traps subsequent redeliveries.
   - `cmd/relay/main.go` & `demo/order-service/main.go`: Added optional `--claim-timeout`/`CLAIM_TIMEOUT`, `--publish-timeout`/`RELAY_PUBLISH_TIMEOUT`, `--max-retries`/`RELAY_MAX_RETRIES`, and backoff flags for chaos tuning.
   - `deployments/docker-compose.yml` & `Makefile`: Added optional `toxiproxy` (`chaos` profile) and `make chaos-up`, `make test-chaos`, `make chaos-naive`, and `make chaos-outbox`.

---

## 2. Why It Is Needed
Architectural claims without fault-injection evidence miss real distributed failure modes:
1. **Kafka Metadata Bypass Risk:** Simply placing a proxy in front of Kafka fails if `ADVERTISED_LISTENERS` returns a direct address (`localhost:9092` or `kafka:29092`); real clients jump past the proxy after bootstrap.
2. **Naive Subtraction Masks Bugs:** Computing `orders - COUNT(shipments)` returns a false `Discrepancy = 0` when 1 lost order is masked by 1 duplicate shipment; set-exact per-order reconciliation eliminates this blind spot.
3. **Consumer Outage Resilience Gap Found by Chaos:** Chaos testing exposed that `segmentio/kafka-go`'s `FetchMessage` returned `io.EOF` during abrupt broker severance, causing `pkg/consumer` to exit cleanly instead of reconnecting—now fixed and regression-tested.

---

## 3. How It Works Technically Under the Hood

### 3.1 Multi-Listener Kafka + Toxiproxy Routing (`suite_test.go`)
Kafka binds two separate plaintext listeners inside the Docker network:
- `PLAINTEXT://kafka:29092` for internal broker/controller traffic.
- `TOXIPROXY://127.0.0.1:<proxyPort>` (`kafka:29093`) targeted as upstream by Toxiproxy `0.0.0.0:19092`.

When host binaries connect to `127.0.0.1:<proxyPort>`, Toxiproxy routes into `kafka:29093`, causing Kafka to advertise `127.0.0.1:<proxyPort>` in every `Metadata` response so 100% of `Produce`, `Fetch`, `JoinGroup`, and `OffsetCommit` RPCs pass through active Toxiproxy toxics.

### 3.2 Empirical Chaos Audit Results (`go test -race -tags=integration ./chaos/...`)
| Scenario | Architecture | Orders Committed | Unique Shipments | Duplicates / Lost | Discrepancy | Outcome |
|---|---|---|---|---|---|---|
| **Crash-After-Commit** | Naive Dual-Write | `15` | `10` | `5` lost | `5` | Diverged (expected) |
| **Crash-After-Commit** | DualGuard Outbox | `20` | `20` | `0` lost (`1` dup suppressed) | `0` | Passed |
| **Broker-Unavailable** | Naive Dual-Write | `9` | `3` | `6` lost | `6` | Diverged (expected) |
| **Broker-Unavailable** | DualGuard Outbox | `18` | `18` | `0` lost (`36` dups suppressed) | `0` | Passed |
| **Network-Partition** | Naive Dual-Write | `23` | `3` | `20` lost | `20` | Diverged (expected) |
| **Network-Partition** | DualGuard Outbox | `23` | `23` | `0` lost (`3` dups suppressed) | `0` | Passed |
| **Relay-Crash-Recovery** | DualGuard Outbox | `50` | `50` | Killed at `10/50`, `0` lost | `0` | Passed |
| **Duplicate-Delivery** | Naive Dual-Write | `15` | `15` (`30` rows) | `15` duplicate rows | `15` | Diverged (expected) |
| **Duplicate-Delivery** | DualGuard Outbox | `15` | `15` (`15` rows) | `0` dups (`5` topic dups suppressed) | `0` | Passed |
