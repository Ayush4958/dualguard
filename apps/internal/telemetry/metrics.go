package telemetry

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/Ayush4958/dualguard/pkg/consumer"
	"github.com/Ayush4958/dualguard/pkg/relay"
)

func sanitizeLagTableName(tableName string) (string, error) {
	if strings.TrimSpace(tableName) == "" {
		return "", fmt.Errorf("telemetry: table name is empty")
	}
	parts := strings.Split(tableName, ".")
	if len(parts) > 2 {
		return "", fmt.Errorf("telemetry: invalid table name %q", tableName)
	}
	for _, part := range parts {
		if strings.TrimSpace(part) == "" {
			return "", fmt.Errorf("telemetry: invalid table name %q", tableName)
		}
	}
	return pgx.Identifier(parts).Sanitize(), nil
}

// Metrics bundles all Prometheus metric families for DualGuard services, relays,
// idempotent consumers, and the naive dual-write comparison baseline.
type Metrics struct {
	registry *prometheus.Registry

	OutboxEnqueuedTotal          *prometheus.CounterVec
	OutboxPublishedTotal         *prometheus.CounterVec
	OutboxFailedTotal            *prometheus.CounterVec
	OutboxLagEvents              *prometheus.GaugeVec
	OutboxOldestPendingAgeSecond prometheus.Gauge
	RelayPublishDuration         prometheus.Histogram
	RelayStaleReclaimedTotal     prometheus.Counter

	ConsumerProcessedTotal *prometheus.CounterVec
	ConsumerDedupHitsTotal *prometheus.CounterVec
	ConsumerErrorsTotal    *prometheus.CounterVec
	EndToEndLatency        *prometheus.HistogramVec

	HTTPRequestsTotal   *prometheus.CounterVec
	HTTPRequestDuration *prometheus.HistogramVec
	NaiveOrdersTotal    *prometheus.CounterVec
}

// NewMetrics constructs an isolated Prometheus Registry pre-registered with
// Go runtime, process, and DualGuard application collectors.
func NewMetrics() (*Metrics, error) {
	return NewMetricsWithRegistry(prometheus.NewRegistry(), true)
}

// MustNewMetrics behaves like NewMetrics and panics if metric registration fails.
func MustNewMetrics() *Metrics {
	m, err := NewMetrics()
	if err != nil {
		panic(fmt.Sprintf("telemetry: init metrics: %v", err))
	}
	return m
}

// NewMetricsWithRegistry registers all DualGuard collectors on the supplied
// registry (adding Go runtime & process collectors when includeRuntime is true).
func NewMetricsWithRegistry(reg *prometheus.Registry, includeRuntime bool) (*Metrics, error) {
	if reg == nil {
		reg = prometheus.NewRegistry()
	}

	m := &Metrics{
		registry: reg,
		OutboxEnqueuedTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "dualguard_outbox_events_enqueued_total",
			Help: "Total domain events atomically staged into the transactional outbox.",
		}, []string{"event_type"}),
		OutboxPublishedTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "dualguard_outbox_events_published_total",
			Help: "Total outbox events published cleanly to Kafka by the relay.",
		}, []string{"event_type"}),
		OutboxFailedTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "dualguard_outbox_events_failed_total",
			Help: "Total outbox publish attempts that failed before Kafka ACK.",
		}, []string{"event_type"}),
		OutboxLagEvents: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "dualguard_outbox_lag_events",
			Help: "Current number of outbox rows partitioned by non-published status.",
		}, []string{"status"}),
		OutboxOldestPendingAgeSecond: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "dualguard_outbox_oldest_pending_age_seconds",
			Help: "Age in seconds of the oldest PENDING outbox event awaiting publish.",
		}),
		RelayPublishDuration: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name:    "dualguard_relay_publish_duration_seconds",
			Help:    "Kafka batch publish duration measured inside the outbox relay.",
			Buckets: []float64{0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5},
		}),
		RelayStaleReclaimedTotal: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "dualguard_relay_stale_reclaimed_total",
			Help: "Total stale IN_FLIGHT outbox leases reclaimed after crash timeouts.",
		}),
		ConsumerProcessedTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "dualguard_consumer_events_processed_total",
			Help: "Total distinct events processed atomically by the idempotent consumer.",
		}, []string{"event_type"}),
		ConsumerDedupHitsTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "dualguard_consumer_dedup_hits_total",
			Help: "Total duplicate Kafka deliveries safely dropped by the idempotency store.",
		}, []string{"event_type"}),
		ConsumerErrorsTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "dualguard_consumer_errors_total",
			Help: "Total consumer message processing failures.",
		}, []string{"event_type"}),
		EndToEndLatency: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "dualguard_e2e_latency_seconds",
			Help:    "End-to-end latency from outbox event creation to committed consumer side effect.",
			Buckets: []float64{0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30},
		}, []string{"event_type"}),
		HTTPRequestsTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "dualguard_http_requests_total",
			Help: "Total HTTP requests handled partitioned by service, method, route, and status.",
		}, []string{"service", "method", "route", "status"}),
		HTTPRequestDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "dualguard_http_request_duration_seconds",
			Help:    "HTTP request handling duration in seconds.",
			Buckets: []float64{0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5},
		}, []string{"service", "method", "route"}),
		NaiveOrdersTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "dualguard_naive_orders_total",
			Help: "Total orders and downstream events processed by the unguarded naive dual-write service.",
		}, []string{"outcome"}),
	}

	cols := []prometheus.Collector{
		m.OutboxEnqueuedTotal,
		m.OutboxPublishedTotal,
		m.OutboxFailedTotal,
		m.OutboxLagEvents,
		m.OutboxOldestPendingAgeSecond,
		m.RelayPublishDuration,
		m.RelayStaleReclaimedTotal,
		m.ConsumerProcessedTotal,
		m.ConsumerDedupHitsTotal,
		m.ConsumerErrorsTotal,
		m.EndToEndLatency,
		m.HTTPRequestsTotal,
		m.HTTPRequestDuration,
		m.NaiveOrdersTotal,
	}
	if includeRuntime {
		cols = append(cols,
			collectors.NewGoCollector(),
			collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
		)
	}

	for _, c := range cols {
		if err := reg.Register(c); err != nil {
			return nil, err
		}
	}
	return m, nil
}

// Registry returns the underlying Prometheus registry.
func (m *Metrics) Registry() *prometheus.Registry {
	return m.registry
}

// Handler returns the HTTP handler serving Prometheus /metrics exposition format.
func (m *Metrics) Handler() http.Handler {
	return promhttp.HandlerFor(m.registry, promhttp.HandlerOpts{
		EnableOpenMetrics: true,
	})
}

// IncOutboxEnqueued increments the enqueued event counter.
func (m *Metrics) IncOutboxEnqueued(eventType string) {
	if m == nil {
		return
	}
	m.OutboxEnqueuedTotal.WithLabelValues(eventType).Inc()
}

// IncNaiveOrder increments the naive baseline outcome counter.
func (m *Metrics) IncNaiveOrder(outcome string) {
	if m == nil {
		return
	}
	m.NaiveOrdersTotal.WithLabelValues(outcome).Inc()
}

// ObserveHTTPRequest records HTTP request count and duration.
func (m *Metrics) ObserveHTTPRequest(service, method, route, status string, d time.Duration) {
	if m == nil {
		return
	}
	m.HTTPRequestsTotal.WithLabelValues(service, method, route, status).Inc()
	m.HTTPRequestDuration.WithLabelValues(service, method, route).Observe(d.Seconds())
}

// NewRelayObserver adapts Prometheus Metrics into a relay.Observer.
func NewRelayObserver(m *Metrics) relay.Observer {
	if m == nil {
		return nil
	}
	return &relayObserver{m: m}
}

type relayObserver struct {
	m *Metrics
}

func (o *relayObserver) OnPublishBatch(duration time.Duration, published int, failed int) {
	if published > 0 || failed > 0 {
		o.m.RelayPublishDuration.Observe(duration.Seconds())
	}
}

func (o *relayObserver) OnEventPublished(eventType string) {
	o.m.OutboxPublishedTotal.WithLabelValues(eventType).Inc()
}

func (o *relayObserver) OnEventFailed(eventType string) {
	o.m.OutboxFailedTotal.WithLabelValues(eventType).Inc()
}

func (o *relayObserver) OnStaleReclaim(count int64) {
	if count > 0 {
		o.m.RelayStaleReclaimedTotal.Add(float64(count))
	}
}

// NewConsumerObserver adapts Prometheus Metrics into a consumer.Observer.
func NewConsumerObserver(m *Metrics) consumer.Observer {
	if m == nil {
		return nil
	}
	return &consumerObserver{m: m}
}

type consumerObserver struct {
	m *Metrics
}

func (o *consumerObserver) OnProcessed(eventType string, e2eLatency time.Duration) {
	o.m.ConsumerProcessedTotal.WithLabelValues(eventType).Inc()
	if e2eLatency > 0 {
		o.m.EndToEndLatency.WithLabelValues(eventType).Observe(e2eLatency.Seconds())
	}
}

func (o *consumerObserver) OnDedupHit(eventType string) {
	o.m.ConsumerDedupHitsTotal.WithLabelValues(eventType).Inc()
}

func (o *consumerObserver) OnError(eventType string) {
	o.m.ConsumerErrorsTotal.WithLabelValues(eventType).Inc()
}

// StartOutboxLagCollector periodically queries outbox queue depths (PENDING, IN_FLIGHT, FAILED)
// and oldest pending event age, keeping Prometheus lag gauges accurate even when queues drain to zero.
func StartOutboxLagCollector(ctx context.Context, pool *pgxpool.Pool, m *Metrics, tableName string, interval time.Duration, logger *slog.Logger) {
	if pool == nil || m == nil {
		return
	}
	if tableName == "" {
		tableName = "outbox_events"
	}
	sanitizedTable, err := sanitizeLagTableName(tableName)
	if err != nil {
		if logger != nil {
			logger.Warn("refusing outbox lag collector with unsafe table name", "table", tableName, "error", err)
		}
		return
	}
	if interval <= 0 {
		interval = 2 * time.Second
	}

	lagQuery := fmt.Sprintf(`
		SELECT status, COUNT(*)::bigint
		FROM %s
		WHERE status IN ('PENDING', 'IN_FLIGHT', 'FAILED')
		GROUP BY status
	`, sanitizedTable)
	ageQuery := fmt.Sprintf(`
		SELECT COALESCE(EXTRACT(EPOCH FROM (NOW() - MIN(created_at))), 0)::float8
		FROM %s
		WHERE status = 'PENDING'
	`, sanitizedTable)

	collect := func() {
		counts := map[string]float64{
			"PENDING":   0,
			"IN_FLIGHT": 0,
			"FAILED":    0,
		}

		lagCtx, lagCancel := context.WithTimeout(ctx, 2*time.Second)
		rows, err := pool.Query(lagCtx, lagQuery)
		if err != nil {
			lagCancel()
			if ctx.Err() == nil && logger != nil {
				logger.Debug("outbox lag query failed", "error", err)
			}
			return
		}
		scanFailed := false
		for rows.Next() {
			var (
				status string
				cnt    int64
			)
			if scanErr := rows.Scan(&status, &cnt); scanErr != nil {
				scanFailed = true
				if ctx.Err() == nil && logger != nil {
					logger.Debug("outbox lag row scan failed", "error", scanErr)
				}
				break
			}
			counts[status] = float64(cnt)
		}
		rowsErr := rows.Err()
		rows.Close()
		lagCancel()
		if rowsErr != nil || scanFailed {
			if rowsErr != nil && ctx.Err() == nil && logger != nil {
				logger.Debug("outbox lag rows iteration failed", "error", rowsErr)
			}
			return
		}

		for status, val := range counts {
			m.OutboxLagEvents.WithLabelValues(status).Set(val)
		}

		ageCtx, ageCancel := context.WithTimeout(ctx, 2*time.Second)
		var oldestAge float64
		err = pool.QueryRow(ageCtx, ageQuery).Scan(&oldestAge)
		ageCancel()
		if err != nil {
			if ctx.Err() == nil && logger != nil {
				logger.Debug("outbox oldest pending age query failed", "error", err)
			}
			return
		}
		if oldestAge < 0 {
			oldestAge = 0
		}
		m.OutboxOldestPendingAgeSecond.Set(oldestAge)
	}

	collect()

	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			collect()
		}
	}
}
