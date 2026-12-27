package main

import (
	"context"
	"crypto/tls"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/Ayush4958/dualguard/apps/internal/telemetry"
)

func TestNewMetricsHandler_MetricsAndHealthz(t *testing.T) {
	reg := prometheus.NewRegistry()
	m, err := telemetry.NewMetricsWithRegistry(reg, false)
	if err != nil {
		t.Fatalf("NewMetricsWithRegistry: %v", err)
	}

	obs := telemetry.NewRelayObserver(m)
	obs.OnEventPublished("OrderPlaced")
	obs.OnPublishBatch(5*time.Millisecond, 1, 0)
	obs.OnStaleReclaim(2)

	// Healthy DB ping returns 200 ok.
	healthySrv := httptest.NewServer(newMetricsHandler(m, func(context.Context) error { return nil }))
	defer healthySrv.Close()

	resp, err := http.Get(healthySrv.URL + "/healthz")
	if err != nil {
		t.Fatalf("GET /healthz failed: %v", err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK || string(body) != "ok" {
		t.Fatalf("expected 200 ok, got status=%d body=%q", resp.StatusCode, string(body))
	}

	// Scrape /metrics and confirm relay metrics exist.
	mResp, err := http.Get(healthySrv.URL + "/metrics")
	if err != nil {
		t.Fatalf("GET /metrics failed: %v", err)
	}
	mBody, _ := io.ReadAll(mResp.Body)
	mResp.Body.Close()
	if mResp.StatusCode != http.StatusOK {
		t.Fatalf("GET /metrics status=%d", mResp.StatusCode)
	}
	text := string(mBody)
	for _, metric := range []string{
		"dualguard_outbox_events_published_total",
		"dualguard_relay_publish_duration_seconds",
		"dualguard_relay_stale_reclaimed_total",
	} {
		if !strings.Contains(text, metric) {
			t.Fatalf("/metrics missing %q", metric)
		}
	}

	// Unhealthy DB ping returns 503 Service Unavailable.
	unhealthySrv := httptest.NewServer(newMetricsHandler(m, func(context.Context) error { return errors.New("db down") }))
	defer unhealthySrv.Close()

	uResp, err := http.Get(unhealthySrv.URL + "/healthz")
	if err != nil {
		t.Fatalf("GET /healthz failed: %v", err)
	}
	uResp.Body.Close()
	if uResp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("expected 503 on failing ping, got %d", uResp.StatusCode)
	}
}

func TestRelayCLIHelpers(t *testing.T) {
	parts := splitCSV(" kafka-1:9092 , , kafka-2:9092 ")
	if len(parts) != 2 || parts[0] != "kafka-1:9092" || parts[1] != "kafka-2:9092" {
		t.Fatalf("unexpected splitCSV result: %#v", parts)
	}

	t.Setenv("TEST_RELAY_STR", "custom")
	t.Setenv("TEST_RELAY_INT", "42")
	t.Setenv("TEST_RELAY_DUR", "250ms")

	if got := envOr("TEST_RELAY_STR", "fallback"); got != "custom" {
		t.Fatalf("envOr=%q", got)
	}
	if got := envOr("TEST_RELAY_UNSET", "fallback"); got != "fallback" {
		t.Fatalf("envOr unset=%q", got)
	}
	if got := envIntOr("TEST_RELAY_INT", 5); got != 42 {
		t.Fatalf("envIntOr=%d", got)
	}
	if got := envDurationOr("TEST_RELAY_DUR", time.Second); got != 250*time.Millisecond {
		t.Fatalf("envDurationOr=%s", got)
	}

	t.Setenv("TEST_RELAY_BOOL_TRUE", "true")
	t.Setenv("TEST_RELAY_BOOL_ONE", "1")
	t.Setenv("TEST_RELAY_BOOL_BAD", "notabool")
	if !envBoolOr("TEST_RELAY_BOOL_TRUE", false) || !envBoolOr("TEST_RELAY_BOOL_ONE", false) {
		t.Fatal("expected envBoolOr to parse true and 1")
	}
	if envBoolOr("TEST_RELAY_BOOL_BAD", true) != true {
		t.Fatal("expected envBoolOr invalid value to keep fallback")
	}
}

func TestBuildKafkaTransport(t *testing.T) {
	tr, err := buildKafkaTransport(false, "", "", "")
	if err != nil || tr != nil {
		t.Fatalf("expected (nil, nil) when TLS/SASL disabled, got tr=%v err=%v", tr, err)
	}

	tr, err = buildKafkaTransport(true, "scram-sha-256", "alice", "secret")
	if err != nil || tr == nil || tr.TLS == nil || tr.TLS.MinVersion != tls.VersionTLS12 || tr.SASL == nil {
		t.Fatalf("expected TLS 1.2 + SCRAM-SHA-256 transport, got tr=%#v err=%v", tr, err)
	}

	tr, err = buildKafkaTransport(false, "PLAIN", "bob", "pw")
	if err != nil || tr == nil || tr.TLS != nil || tr.SASL == nil {
		t.Fatalf("expected SASL_PLAINTEXT transport, got tr=%#v err=%v", tr, err)
	}

	tr, err = buildKafkaTransport(false, "SCRAM-SHA-512", "bob", "pw")
	if err != nil || tr == nil || tr.SASL == nil {
		t.Fatalf("expected SCRAM-SHA-512 transport, got tr=%#v err=%v", tr, err)
	}

	for _, tc := range []struct {
		name string
		mech string
		user string
		pass string
	}{
		{"creds without mechanism", "", "user", "pass"},
		{"missing password", "PLAIN", "user", ""},
		{"missing username", "SCRAM-SHA-256", " ", "pass"},
		{"unsupported mechanism", "GSSAPI", "user", "pass"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := buildKafkaTransport(true, tc.mech, tc.user, tc.pass); err == nil {
				t.Fatalf("expected error for %s", tc.name)
			}
		})
	}
}
