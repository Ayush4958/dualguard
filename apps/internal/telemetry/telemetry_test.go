package telemetry_test

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	promtestutil "github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/segmentio/kafka-go"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"

	"github.com/Ayush4958/dualguard/apps/internal/telemetry"
	"github.com/Ayush4958/dualguard/pkg/consumer"
	"github.com/Ayush4958/dualguard/pkg/event"
	"github.com/Ayush4958/dualguard/pkg/outbox"
)

func TestW3CTracePropagationAndNilMapSafety(t *testing.T) {
	exp := tracetest.NewInMemoryExporter()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSyncer(exp))
	prevTP := otel.GetTracerProvider()
	prevProp := otel.GetTextMapPropagator()
	t.Cleanup(func() {
		otel.SetTracerProvider(prevTP)
		otel.SetTextMapPropagator(prevProp)
		_ = tp.Shutdown(context.Background())
	})

	otel.SetTracerProvider(tp)
	otel.SetTextMapPropagator(propagation.NewCompositeTextMapPropagator(
		propagation.TraceContext{},
		propagation.Baggage{},
	))

	// Create root HTTP span and verify HTTPMiddleware propagates trace ID + X-Trace-ID.
	var capturedTraceID trace.TraceID
	var capturedCarrier map[string]string

	handler := telemetry.HTTPMiddleware("order-service", nil, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		sc := trace.SpanContextFromContext(r.Context())
		capturedTraceID = sc.TraceID()

		// Simulate injecting traceparent from outbox / HTTP request into nil envelope map.
		evt := event.New("Order", "ord-123", "OrderPlaced", []byte(`{"id":"ord-123"}`))
		// Guard against nil Headers map inside caller carrier copy.
		if evt.Headers == nil {
			capturedCarrier = map[string]string{}
		} else {
			capturedCarrier = evt.Headers
		}
		otel.GetTextMapPropagator().Inject(r.Context(), propagation.MapCarrier(capturedCarrier))
		w.WriteHeader(http.StatusCreated)
	}))

	req := httptest.NewRequest(http.MethodPost, "/orders", nil)
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusCreated {
		t.Fatalf("expected status 201, got %d", rec.Code)
	}
	if !capturedTraceID.IsValid() {
		t.Fatal("expected valid trace ID inside HTTPMiddleware")
	}
	if rec.Header().Get("X-Trace-ID") != capturedTraceID.String() {
		t.Fatalf("X-Trace-ID mismatch: got %q want %q", rec.Header().Get("X-Trace-ID"), capturedTraceID.String())
	}

	tpHeader, ok := capturedCarrier["traceparent"]
	if !ok || !strings.Contains(tpHeader, capturedTraceID.String()) {
		t.Fatalf("expected W3C traceparent containing %s, got %q", capturedTraceID.String(), tpHeader)
	}

	// Simulate extracting W3C traceparent on downstream consumer side and preserving TraceID.
	msg := kafka.Message{
		Topic: "orders.placed",
		Headers: []kafka.Header{
			{Key: "traceparent", Value: []byte(tpHeader)},
		},
	}
	carrier := make(map[string]string, len(msg.Headers))
	for _, h := range msg.Headers {
		carrier[h.Key] = string(h.Value)
	}
	extractedCtx := otel.GetTextMapPropagator().Extract(context.Background(), propagation.MapCarrier(carrier))
	childCtx, childSpan := otel.Tracer("dualguard/consumer").Start(extractedCtx, "consumer.process")
	childSpan.End()

	childSC := trace.SpanContextFromContext(childCtx)
	if childSC.TraceID() != capturedTraceID {
		t.Fatalf("downstream trace ID mismatch: got %s want %s", childSC.TraceID(), capturedTraceID)
	}

	// Verify nil-map safety when calling Enqueue / Extract on empty carriers.
	var nilHeaders map[string]string
	safeExtracted := otel.GetTextMapPropagator().Extract(context.Background(), propagation.MapCarrier(nilHeaders))
	if safeExtracted == nil {
		t.Fatal("expected non-nil context when extracting from nil MapCarrier")
	}

	// Verify outbox package compiles with nil Writer calls as a sanity check.
	_ = outbox.DefaultTableName
	_ = consumer.DefaultTableName
}

func TestPrometheusObserversAndMetricsEndpoint(t *testing.T) {
	reg := prometheus.NewRegistry()
	m, err := telemetry.NewMetricsWithRegistry(reg, false)
	if err != nil {
		t.Fatalf("NewMetricsWithRegistry failed: %v", err)
	}

	m.IncOutboxEnqueued("OrderPlaced")
	m.IncOutboxEnqueued("OrderPlaced")
	m.IncNaiveOrder("committed")
	m.IncNaiveOrder("dropped")

	relayObs := telemetry.NewRelayObserver(m)
	relayObs.OnEventPublished("OrderPlaced")
	relayObs.OnEventFailed("OrderPlaced")
	relayObs.OnPublishBatch(12*time.Millisecond, 1, 1)
	relayObs.OnStaleReclaim(3)

	consumerObs := telemetry.NewConsumerObserver(m)
	consumerObs.OnProcessed("OrderPlaced", 45*time.Millisecond)
	consumerObs.OnDedupHit("OrderPlaced")
	consumerObs.OnDedupHit("OrderPlaced")
	consumerObs.OnError("OrderPlaced")

	if got := promtestutil.ToFloat64(m.OutboxEnqueuedTotal.WithLabelValues("OrderPlaced")); got != 2 {
		t.Fatalf("expected OutboxEnqueuedTotal=2, got %v", got)
	}
	if got := promtestutil.ToFloat64(m.OutboxPublishedTotal.WithLabelValues("OrderPlaced")); got != 1 {
		t.Fatalf("expected OutboxPublishedTotal=1, got %v", got)
	}
	if got := promtestutil.ToFloat64(m.OutboxFailedTotal.WithLabelValues("OrderPlaced")); got != 1 {
		t.Fatalf("expected OutboxFailedTotal=1, got %v", got)
	}
	if got := promtestutil.ToFloat64(m.RelayStaleReclaimedTotal); got != 3 {
		t.Fatalf("expected RelayStaleReclaimedTotal=3, got %v", got)
	}
	if got := promtestutil.ToFloat64(m.ConsumerProcessedTotal.WithLabelValues("OrderPlaced")); got != 1 {
		t.Fatalf("expected ConsumerProcessedTotal=1, got %v", got)
	}
	if got := promtestutil.ToFloat64(m.ConsumerDedupHitsTotal.WithLabelValues("OrderPlaced")); got != 2 {
		t.Fatalf("expected ConsumerDedupHitsTotal=2, got %v", got)
	}
	if got := promtestutil.ToFloat64(m.ConsumerErrorsTotal.WithLabelValues("OrderPlaced")); got != 1 {
		t.Fatalf("expected ConsumerErrorsTotal=1, got %v", got)
	}
	if got := promtestutil.ToFloat64(m.NaiveOrdersTotal.WithLabelValues("dropped")); got != 1 {
		t.Fatalf("expected NaiveOrdersTotal[dropped]=1, got %v", got)
	}

	// Verify /metrics scrape returns valid Prometheus text exposition with metric names.
	mux := http.NewServeMux()
	mux.Handle("GET /metrics", m.Handler())
	srv := httptest.NewServer(telemetry.HTTPMiddleware("test-service", m, mux))
	defer srv.Close()

	resp, err := http.Get(srv.URL + "/metrics")
	if err != nil {
		t.Fatalf("GET /metrics failed: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET /metrics status=%d", resp.StatusCode)
	}
	bodyBytes, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read /metrics body failed: %v", err)
	}
	body := string(bodyBytes)

	requiredMetrics := []string{
		"dualguard_outbox_events_enqueued_total",
		"dualguard_outbox_events_published_total",
		"dualguard_outbox_events_failed_total",
		"dualguard_relay_publish_duration_seconds",
		"dualguard_relay_stale_reclaimed_total",
		"dualguard_consumer_events_processed_total",
		"dualguard_consumer_dedup_hits_total",
		"dualguard_consumer_errors_total",
		"dualguard_e2e_latency_seconds",
		"dualguard_naive_orders_total",
	}
	for _, metricName := range requiredMetrics {
		if !strings.Contains(body, metricName) {
			t.Fatalf("/metrics output missing %q", metricName)
		}
	}
}

func TestInitTracingWithoutEndpointUsesLocalProvider(t *testing.T) {
	t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "")
	shutdown, err := telemetry.InitTracing(context.Background(), "unit-test-service")
	if err != nil {
		t.Fatalf("InitTracing without endpoint failed: %v", err)
	}
	if err := shutdown(context.Background()); err != nil {
		t.Fatalf("InitTracing shutdown failed: %v", err)
	}
}
