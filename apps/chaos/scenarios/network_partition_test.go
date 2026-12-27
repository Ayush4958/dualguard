//go:build integration

package scenarios_test

import (
	"context"
	"fmt"
	"net/http"
	"testing"
	"time"

	"github.com/Ayush4958/dualguard/apps/chaos/harness"
)

func TestChaos_NetworkPartition_Naive(t *testing.T) {
	resetScenarioState(t)

	pc := harness.NewProcessController()
	t.Cleanup(pc.KillAll)

	topic := uniqueTopic("orders.naive.partition")
	group := uniqueTopic("naive-part-grp")
	if err := suite.inspector.EnsureTopic(context.Background(), topic, 3); err != nil {
		t.Fatalf("ensure naive topic: %v", err)
	}

	proc, baseURL := startNaiveService(t, pc, topic, group)
	startedAt := time.Now().UTC()
	client := &http.Client{Timeout: 5 * time.Second}

	for i := 0; i < 3; i++ {
		if _, err := postOrderHTTP(context.Background(), client, baseURL, fmt.Sprintf("warm-%d", i), 20.0); err != nil {
			t.Fatalf("warm order %d: %v", i, err)
		}
	}
	waitUntilShipmentCount(t, suite.directNaivePool, 3, 20*time.Second)

	// Force fresh TCP handshake/teardown across orders while injecting 1800ms+1200ms jitter and 35% reset drops.
	if err := suite.kafkaProxy.InjectLimitData(700, 1.0); err != nil {
		t.Fatalf("inject limit_data: %v", err)
	}
	if err := suite.kafkaProxy.InjectLatencySpike(1800, 1200, 1.0); err != nil {
		t.Fatalf("inject latency: %v", err)
	}
	if err := suite.kafkaProxy.InjectResetPeer(1500, 0.35); err != nil {
		t.Fatalf("inject 35%% reset_peer drops: %v", err)
	}

	total := envIntOr("CHAOS_ORDERS", 20)
	degradedClient := &http.Client{Timeout: 4 * time.Second}
	for i := 0; i < total; i++ {
		_, _ = postOrderHTTP(context.Background(), degradedClient, baseURL, fmt.Sprintf("part-%d", i), 45.0)
	}

	if err := suite.proxies.ResetAll(); err != nil {
		t.Logf("diag on naive reset: %s", suite.proxies.ClearToxicsDiagnostic())
	}
	time.Sleep(2 * time.Second)
	_ = proc.Stop(3 * time.Second)

	aud := newNaiveAuditor(t, "Network-Partition", topic, startedAt)
	rec, err := aud.RunAudit(context.Background())
	if err != nil {
		t.Fatalf("run naive partition audit: %v", err)
	}
	recordAuditReport(t, rec)

	if rec.Discrepancy == 0 || rec.Passed {
		t.Fatalf("expected naive partition run to show divergence, got %+v", rec)
	}
}

func TestChaos_NetworkPartition_Outbox(t *testing.T) {
	resetScenarioState(t)

	pc := harness.NewProcessController()
	t.Cleanup(pc.KillAll)

	topic := uniqueTopic("orders.outbox.partition")
	group := uniqueTopic("ship-part-grp")
	if err := suite.inspector.EnsureTopic(context.Background(), topic, 3); err != nil {
		t.Fatalf("ensure outbox topic: %v", err)
	}

	orderProc, orderURL := startOrderService(t, pc, topic, true,
		"RELAY_PUBLISH_TIMEOUT=3s",
		"RELAY_MAX_RETRIES=25",
		"RELAY_BASE_BACKOFF=200ms",
		"RELAY_MAX_BACKOFF=2s",
	)
	shipProc, _ := startShippingService(t, pc, topic, group)
	startedAt := time.Now().UTC()
	client := &http.Client{Timeout: 5 * time.Second}

	for i := 0; i < 3; i++ {
		if _, err := postOrderHTTP(context.Background(), client, orderURL, fmt.Sprintf("warm-%d", i), 20.0); err != nil {
			t.Fatalf("warm order %d: %v", i, err)
		}
	}
	waitUntilShipmentCount(t, suite.directResilientPool, 3, 25*time.Second)

	// Apply identical partition toxics (limit_data forces connection churn + 1800ms latency jitter + 35% resets).
	if err := suite.kafkaProxy.InjectLimitData(700, 1.0); err != nil {
		t.Fatalf("inject limit_data: %v", err)
	}
	if err := suite.kafkaProxy.InjectLatencySpike(1800, 1200, 1.0); err != nil {
		t.Fatalf("inject latency: %v", err)
	}
	if err := suite.kafkaProxy.InjectResetPeer(1500, 0.35); err != nil {
		t.Fatalf("inject 35%% reset_peer drops: %v", err)
	}

	total := envIntOr("CHAOS_ORDERS", 20)
	for i := 0; i < total; i++ {
		if _, err := postOrderHTTP(context.Background(), client, orderURL, fmt.Sprintf("part-%d", i), 45.0); err != nil {
			t.Fatalf("order %d failed during Kafka network partition: %v", i, err)
		}
	}

	time.Sleep(3 * time.Second)
	if err := suite.kafkaProxy.ClearToxics(); err != nil {
		t.Fatalf("clear toxics (%s): %v", suite.proxies.ClearToxicsDiagnostic(), err)
	}

	aud := newResilientAuditor(t, "Network-Partition", topic, startedAt)
	rec, err := aud.WaitUntilConsistent(context.Background(), 60*time.Second)
	recordAuditReport(t, rec)
	_ = orderProc.Stop(3 * time.Second)
	_ = shipProc.Stop(3 * time.Second)

	if err != nil || !rec.Passed || rec.Discrepancy != 0 {
		t.Fatalf("resilient outbox failed under network partition (err=%v): %+v", err, rec)
	}
	if rec.CommittedOrders != int64(3+total) {
		t.Fatalf("expected %d committed orders, got %d", 3+total, rec.CommittedOrders)
	}
}
