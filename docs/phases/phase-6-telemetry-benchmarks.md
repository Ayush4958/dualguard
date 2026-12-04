# Phase 6: Telemetry, Benchmarking & Documentation

## 1. Problem Statement
Distributed consistency systems operate asynchronously across process boundaries. In production:
1. Operators cannot diagnose where latency accumulates (database transaction vs. outbox polling delay vs. Kafka transit vs. consumer execution).
2. Undetected relay stalls cause silent outbox queue pileups without triggering operational alerts.
3. System evaluators require concrete throughput and latency profiles to understand the performance trade-offs of the Outbox pattern under sustained load.

---

## 2. Technical Solution
1. **Distributed Tracing (`internal/telemetry/tracing.go`):** Instruments the end-to-end pipeline using the OpenTelemetry Go SDK. Injects W3C Trace Context (`traceparent`) into the outbox event's `headers` JSONB column upon creation, propagates it through Kafka record headers during relay dispatch, and extracts it within the idempotent consumer to assemble a single unified distributed trace span.
2. **Prometheus Metrics Engine (`internal/telemetry/metrics.go`):** Exposes Prometheus scraping endpoints tracking critical operational indicators:
   - `outbox_lag_total`: Gauge tracking total un-published records currently pending in PostgreSQL.
   - `relay_publish_duration_seconds`: Histogram measuring Kafka batch dispatch duration.
   - `consumer_dedup_hits_total`: Counter tracking duplicate events trapped and suppressed.
   - `consumer_processing_latency_seconds`: End-to-end latency histogram from DB commit to consumer ACK.
3. **Automated Grafana Dashboards:** Ships with pre-configured dashboard JSON files mounted via Docker Compose provisioning.
4. **Performance Benchmark Suite (`benchmarks/`):** Go benchmark harness measuring sustained events/second throughput and P50/P95/P99 latency across various batch sizes ($50, 100, 500$).

---

## 3. Deliverables
- `internal/telemetry/tracing.go`: OpenTelemetry tracer initialization and W3C context injector/extractor.
- `internal/telemetry/metrics.go`: Prometheus metric registrations and HTTP `/metrics` handler.
- `deployments/prometheus/prometheus.yml`: Prometheus scrape configurations for all services.
- `deployments/grafana/dashboards/consistency.json`: Real-time operational dashboard (outbox lag, throughput, dedup rate).
- `deployments/grafana/dashboards/chaos-test.json`: Dedicated chaos testing view tracking failure spikes and recovery curves.
- `deployments/grafana/provisioning/*`: Automated datasource and dashboard mounting configs.
- `benchmarks/throughput_test.go`: Sustained load throughput benchmark.
- `benchmarks/latency_test.go`: End-to-end latency percentile benchmark.

---

## 4. Manual Verification & Testing Expectations
To verify Phase 6 manually:
1. Boot the full telemetry stack:
   ```bash
   make up
   ```
2. Run the automated benchmark suite:
   ```bash
   make bench
   ```
   **Expected Benchmark Output:**
   ```
   goos: linux
   goarch: amd64
   pkg: dualguard/benchmarks
   BenchmarkOutboxThroughput_Batch100-8    10000    114250 ns/op    8752 events/sec    1420 B/op    24 allocs/op
   BenchmarkEndToEndLatency_P99-8         10000    42.18 ms/op (P50: 18.2ms, P95: 38.5ms, P99: 42.1ms)
   PASS
   ```
3. Open Grafana in your browser (`http://localhost:3000`, admin/admin):
   - Navigate to the **DualGuard: Consistency & Lag** dashboard.
   - Run a load script (`go run ./scripts/load_gen.go --rate=500`).
   - Observe the live metrics: **Events Published/s** matches **Events Consumed/s**, and **Outbox Lag** remains near zero ($< 50$ events).
   - Inject a 15-second Kafka pause: observe **Outbox Lag** spike linearly to $\approx 7,500$ events, then drain back to $0$ immediately upon recovery.

---

## 5. High-Level Design (HLD)

```mermaid
flowchart LR
    subgraph DataPath["Application Pipeline"]
        OS["Order Service<br/>(Trace: Span 1)"] -->|"Writes Event + TraceContext"| PG[("Postgres Outbox")]
        PG -->|"Polls Event"| RL["Relay Worker<br/>(Trace: Span 2)"]
        RL -->|"Publishes to Kafka"| KF["Kafka Topic"]
        KF -->|"Consumes & Extracts Context"| CS["Shipping Service<br/>(Trace: Span 3)"]
    end

    subgraph TelemetrySink["Observability Layer"]
        PR["Prometheus Engine"]
        GR["Grafana Dashboards"]
        JAG["Jaeger / OTel Collector"]
    end

    OS -.->|"Push Spans"| JAG
    RL -.->|"Push Spans"| JAG
    CS -.->|"Push Spans"| JAG

    OS -.->|"Scrape /metrics"| PR
    RL -.->|"Scrape /metrics"| PR
    CS -.->|"Scrape /metrics"| PR

    PR --> GR
```

---

## 6. Low-Level Design (LLD) & Future Scalability

### 6.1 OpenTelemetry W3C Header Propagation
```go
package telemetry

import (
    "context"
    "go.opentelemetry.io/otel"
    "go.opentelemetry.io/otel/propagation"
)

// InjectTraceHeaders writes current traceparent into the outbox event headers map
func InjectTraceHeaders(ctx context.Context, headers map[string]string) {
    otel.GetTextMapPropagator().Inject(ctx, propagation.MapCarrier(headers))
}

// ExtractTraceHeaders reconstructs parent context inside the consumer
func ExtractTraceHeaders(ctx context.Context, headers map[string]string) context.Context {
    return otel.GetTextMapPropagator().Extract(ctx, propagation.MapCarrier(headers))
}
```

### 6.2 Prometheus Metrics Schema
```go
package telemetry

import (
    "github.com/prometheus/client_golang/prometheus"
    "github.com/prometheus/client_golang/prometheus/promauto"
)

var (
    OutboxLag = promauto.NewGauge(prometheus.GaugeOpts{
        Name: "dualguard_outbox_lag_total",
        Help: "Total count of pending outbox events waiting to be dispatched",
    })

    RelayPublishDuration = promauto.NewHistogram(prometheus.HistogramOpts{
        Name:    "dualguard_relay_publish_duration_seconds",
        Help:    "Duration of batch publications to Kafka broker",
        Buckets: prometheus.DefBuckets,
    })

    ConsumerDedupHits = promauto.NewCounter(prometheus.CounterOpts{
        Name: "dualguard_consumer_dedup_hits_total",
        Help: "Total number of duplicate events suppressed by idempotent consumer",
    })
)
```

### 6.3 Scalability & Evolution Hooks
- **Adaptive Sampling:** Under production rates of $100,000\text{ req/sec}$, tracing 100% of transactions introduces network and storage overhead. OpenTelemetry SDK supports plugging in **tail-based sampling** or ratio-based head sampling (e.g., sample 1% of normal requests, but 100% of transactions with errors or latency $> 200\text{ms}$).
- **Vector / OTel Collector Fan-Out:** Direct HTTP metric scraping by Prometheus can saturate app instances under thousands of pods. Deploying local OTel Collector sidecars or Vector agents enables push-based metric aggregation via OTLP/gRPC.
