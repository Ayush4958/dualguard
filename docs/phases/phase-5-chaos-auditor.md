# Phase 5: Chaos Testing Harness & Consistency Auditor

## 1. Problem Statement
In distributed systems, architectural patterns are frequently described without empirical proof. Without reproducible, automated failure injection:
1. Subtle race conditions and split-brain states remain undetected until production incidents.
2. An interviewer cannot distinguish between theoretical knowledge and a battle-tested implementation.
3. System engineers have no mathematical mechanism to audit whether state divergence occurred after a network hiccup or crash.

Phase 5 delivers an automated **Chaos Engineering Suite and Consistency Auditor** that subjects both naive and resilient implementations to identical destructive failures and programmatically validates their consistency boundaries.

---

## 2. Technical Solution
1. **Dynamic Fault Injection (`chaos/harness/toxiproxy.go`):** Wraps Shopify Toxiproxy to manipulate network traffic between application nodes, PostgreSQL, and Kafka. Dynamically injects toxics:
   - `latency`: Simulates downstream socket degradation (500ms–3000ms).
   - `reset_peer`: Simulates abrupt TCP connection reset mid-dispatch.
   - `limit_data`: Simulates partial writes and TCP stream stalls.
2. **Process Lifecycle Controller (`chaos/harness/process.go`):** Executes sudden OS process terminations (`SIGKILL`) at critical checkpoints (e.g., immediately after `pgx.Tx.Commit()` completes).
3. **Consistency Auditor (`chaos/auditor`):** A verification engine that connects directly to PostgreSQL producer databases, Kafka brokers, and consumer databases. It evaluates the mathematical invariant:
   $$\text{Discrepancy} = \text{Committed Orders} - \text{Unique Consumer Shipments}$$
   Asserts $\text{Discrepancy} = 0$ for DualGuard and documents the exact loss margin in the naive baseline.

---

## 3. Deliverables
- `chaos/harness/toxiproxy.go`: Toxiproxy Go client wrapper for creating and toggling network toxics.
- `chaos/harness/process.go`: Subprocess supervisor for deterministic `SIGKILL` and restart loops.
- `chaos/harness/kafka_inspector.go`: Direct Kafka topic inspector reading partition offsets and raw message counts.
- `chaos/scenarios/crash_after_db_write_test.go`: Kills producer immediately after DB commit.
- `chaos/scenarios/broker_unavailable_test.go`: Cuts all TCP traffic to Kafka for 30 seconds under load.
- `chaos/scenarios/network_partition_test.go`: Injects 35% packet drops and 1200ms latency jitter.
- `chaos/scenarios/relay_crash_recovery_test.go`: Kills relay mid-batch and restarts it to test redelivery handling.
- `chaos/scenarios/duplicate_delivery_test.go`: Resets Kafka consumer offsets to force duplicate deliveries.
- `chaos/auditor/consistency_checker.go`: Reconciles entity counts across services.
- `chaos/auditor/report.go`: Formats terminal balance sheets and exports structured JSON reports to `chaos/results/`.

---

## 4. Manual Verification & Testing Expectations
To verify Phase 5 manually:
1. Boot infrastructure with Toxiproxy enabled:
   ```bash
   make up
   ```
2. **Execute Naive Chaos Run:**
   ```bash
   make chaos-naive
   ```
   **Console Output:**
   ```
   ═══════════════════════════════════════════════════════
     CONSISTENCY AUDIT REPORT — Scenario: Crash-After-Commit
   ═══════════════════════════════════════════════════════
     Target Architecture:   NAIVE DUAL-WRITE
     Orders Committed:      1,000
     Outbox Events:         N/A (Direct Publish)
     Shipments Processed:   982   <-- [18 LOST EVENTS]
     Duplicate Executions:  0
     Discrepancy Score:     18
     STATUS:                ❌ FAILED (State Divergence Detected)
   ═══════════════════════════════════════════════════════
   ```
3. **Execute DualGuard Resilient Chaos Run:**
   ```bash
   make chaos-outbox
   ```
   **Console Output:**
   ```
   ═══════════════════════════════════════════════════════
     CONSISTENCY AUDIT REPORT — Scenario: Crash-After-Commit
   ═══════════════════════════════════════════════════════
     Target Architecture:   DUALGUARD OUTBOX
     Orders Committed:      1,000
     Outbox Events Staged:  1,000
     Outbox Events Drained: 1,000
     Shipments Processed:   1,000 <-- [ZERO DATA LOSS]
     Duplicates Suppressed: 34    <-- [Caught by Idempotent SDK]
     Discrepancy Score:     0
     STATUS:                ✅ PASSED (Consistent State Maintained)
   ═══════════════════════════════════════════════════════
   ```

---

## 5. High-Level Design (HLD)

```mermaid
flowchart TD
    subgraph TestController["Chaos Test Harness (chaos/)"]
        SCN["Scenario Runner"]
        TPC["Toxiproxy Controller"]
        PK["Process Killer (SIGKILL)"]
        AUD["Consistency Auditor"]
    end

    subgraph NetworkProxy["Transport Layer (Toxiproxy)"]
        TP_PG["Postgres Proxy (Port 5433)"]
        TP_KF["Kafka Proxy (Port 9093)"]
    end

    subgraph TargetFleet["Target Services"]
        OS["Order Service"]
        RL["Relay Worker"]
        SS["Shipping Service"]
    end

    subgraph DataStorage["State Verification Targets"]
        P_DB[("Producer Postgres")]
        C_DB[("Consumer Postgres")]
        K_TOPIC["Kafka Topic Offsets"]
    end

    SCN -->|"1. Inject Latency/Packet Drop"| TPC
    TPC -->|"TCP Toxics"| NetworkProxy
    SCN -->|"2. Kill Target Process"| PK
    PK -->|"kill -9 PID"| TargetFleet
    OS --> TP_PG --> P_DB
    RL --> TP_KF --> K_TOPIC
    SS --> TP_KF

    SCN -->|"3. Trigger Audit Reconcile"| AUD
    AUD -->|"Query Committed Rows"| P_DB
    AUD -->|"Query Consumed Records"| C_DB
    AUD -->|"Inspect Raw Offsets"| K_TOPIC
    AUD -->|"4. Print Balance Sheet"| RPT["Terminal Report & JSON Artifact"]
```

---

## 6. Low-Level Design (LLD) & Future Scalability

### 6.1 Toxiproxy Toxic Injections
```go
package harness

import "github.com/Shopify/toxiproxy/v2/client"

type ChaosProxy struct {
    client *toxiproxy.Client
    proxy  *toxiproxy.Proxy
}

func (cp *ChaosProxy) InjectBlackhole() error {
    _, err := cp.proxy.AddToxic("blackhole", "bandwidth", "downstream", 1.0, toxiproxy.Attributes{
        "rate": 0, // 0 KB/s: drops all packets
    })
    return err
}

func (cp *ChaosProxy) InjectLatencySpike(latencyMs int, jitterMs int) error {
    _, err := cp.proxy.AddToxic("latency_spike", "latency", "downstream", 1.0, toxiproxy.Attributes{
        "latency": latencyMs,
        "jitter":  jitterMs,
    })
    return err
}
```

### 6.2 Auditor Mathematical Reconciliation
```go
type AuditRecord struct {
    CommittedOrders     int64 `json:"committed_orders"`
    OutboxEventsStaged  int64 `json:"outbox_events_staged"`
    OutboxEventsDrained int64 `json:"outbox_events_drained"`
    ShipmentsCreated    int64 `json:"shipments_created"`
    DuplicatesTrapped   int64 `json:"duplicates_trapped"`
    Discrepancy         int64 `json:"discrepancy"`
    Passed              bool  `json:"passed"`
}

func (a *Auditor) RunAudit(ctx context.Context) (*AuditRecord, error) {
    orders := a.queryCount(ctx, a.producerDB, "SELECT COUNT(*) FROM orders")
    staged := a.queryCount(ctx, a.producerDB, "SELECT COUNT(*) FROM outbox_events")
    drained := a.queryCount(ctx, a.producerDB, "SELECT COUNT(*) FROM outbox_events WHERE status = 'PUBLISHED'")
    shipments := a.queryCount(ctx, a.consumerDB, "SELECT COUNT(*) FROM shipments")
    trapped := a.queryCount(ctx, a.consumerDB, "SELECT COUNT(*) FROM idempotency_keys")

    discrepancy := orders - shipments
    return &AuditRecord{
        CommittedOrders:     orders,
        OutboxEventsStaged:  staged,
        OutboxEventsDrained: drained,
        ShipmentsCreated:    shipments,
        DuplicatesTrapped:   trapped,
        Discrepancy:         discrepancy,
        Passed:              discrepancy == 0,
    }, nil
}
```

### 6.3 Scalability & Evolution Hooks
- **Seed-Driven Deterministic Replay:** By recording network injection timestamps and pseudorandom seeds, every failure scenario is fully reproducible in continuous integration (CI) environments without flaky test passes.
- **Jepsen-Style Verification Integration:** The auditor interface is structured to export transaction logs into formal linearizability checkers (e.g., Elle or Jepsen history checkers) to verify per-entity causal ordering.
