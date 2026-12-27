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

func TestChaos_BrokerUnavailable_Naive(t *testing.T) {
	resetScenarioState(t)

	pc := harness.NewProcessController()
	t.Cleanup(pc.KillAll)

	topic := uniqueTopic("orders.naive.blackout")
	group := uniqueTopic("naive-blackout-grp")
	if err := suite.inspector.EnsureTopic(context.Background(), topic, 3); err != nil {
		t.Fatalf("ensure topic: %v", err)
	}

	proc, baseURL := startNaiveService(t, pc, topic, group)
	startedAt := time.Now().UTC()
	client := &http.Client{Timeout: 5 * time.Second}

	// Warm up consumer attachment with 3 normal orders.
	for i := 0; i < 3; i++ {
		if _, err := postOrderHTTP(context.Background(), client, baseURL, fmt.Sprintf("warm-%d", i), 50.0); err != nil {
			t.Fatalf("warm-up order %d failed: %v", i, err)
		}
	}
	waitUntilShipmentCount(t, suite.directNaivePool, 3, 20*time.Second)

	// Cut all TCP traffic through Toxiproxy to Kafka (closes active sockets + refuses new ones).
	if err := suite.kafkaProxy.Disable(); err != nil {
		t.Fatalf("disable kafka proxy: %v", err)
	}

	for i := 0; i < 6; i++ {
		_, _ = postOrderHTTP(context.Background(), client, baseURL, fmt.Sprintf("blackhole-%d", i), 80.0)
	}

	if err := suite.kafkaProxy.Enable(); err != nil {
		t.Fatalf("re-enable kafka proxy: %v", err)
	}
	time.Sleep(1500 * time.Millisecond)
	_ = proc.Stop(3 * time.Second)

	aud := newNaiveAuditor(t, "Broker-Unavailable", topic, startedAt)
	rec, err := aud.RunAudit(context.Background())
	if err != nil {
		t.Fatalf("run audit: %v", err)
	}
	recordAuditReport(t, rec)

	if rec.CommittedOrders < 6 || len(rec.MissingOrderIDs) == 0 || rec.Passed {
		t.Fatalf("expected naive blackout to lose committed orders, got %+v", rec)
	}
}

func TestChaos_BrokerUnavailable_Outbox(t *testing.T) {
	resetScenarioState(t)

	pc := harness.NewProcessController()
	t.Cleanup(pc.KillAll)

	topic := uniqueTopic("orders.outbox.blackout")
	group := uniqueTopic("ship-blackout-grp")
	if err := suite.inspector.EnsureTopic(context.Background(), topic, 3); err != nil {
		t.Fatalf("ensure topic: %v", err)
	}

	orderProc, orderURL := startOrderService(t, pc, topic, true,
		"RELAY_PUBLISH_TIMEOUT=2s",
		"RELAY_MAX_RETRIES=25",
		"RELAY_BASE_BACKOFF=250ms",
		"RELAY_MAX_BACKOFF=2s",
	)
	shipProc, _ := startShippingService(t, pc, topic, group)
	startedAt := time.Now().UTC()
	client := &http.Client{Timeout: 5 * time.Second}

	const warmOrders = 3
	for i := 0; i < warmOrders; i++ {
		if _, err := postOrderHTTP(context.Background(), client, orderURL, fmt.Sprintf("warm-%d", i), 50.0); err != nil {
			t.Fatalf("warm-up order %d failed: %v", i, err)
		}
	}
	waitUntilShipmentCount(t, suite.directResilientPool, warmOrders, 25*time.Second)

	// Sever TCP traffic to Kafka across the outage window (default 10s, or CHAOS_OUTAGE_DURATION=30s).
	outageDur := envDurationOr("CHAOS_OUTAGE_DURATION", 10*time.Second)
	if err := suite.kafkaProxy.Disable(); err != nil {
		t.Fatalf("disable kafka proxy: %v", err)
	}
	outageStart := time.Now()

	duringOutage := envIntOr("CHAOS_ORDERS", 15)
	for i := 0; i < duringOutage; i++ {
		if _, err := postOrderHTTP(context.Background(), client, orderURL, fmt.Sprintf("outage-%d", i), 125.0); err != nil {
			t.Fatalf("order-service failed during Kafka blackout (outbox should decouple commits!): %v", err)
		}
	}

	if elapsed := time.Since(outageStart); elapsed < outageDur {
		time.Sleep(outageDur - elapsed)
	}

	// Verify local DB stayed 100% available while downstream shipments stayed frozen at warmOrders.
	var ordersCount, unpubCount, shipmentsMid int64
	_ = suite.directResilientPool.QueryRow(context.Background(), "SELECT COUNT(*) FROM orders").Scan(&ordersCount)
	_ = suite.directResilientPool.QueryRow(context.Background(), "SELECT COUNT(*) FROM outbox_events WHERE status != 'PUBLISHED'").Scan(&unpubCount)
	_ = suite.directResilientPool.QueryRow(context.Background(), "SELECT COUNT(*) FROM shipments").Scan(&shipmentsMid)
	t.Logf("mid-blackout state: orders=%d unpublished_outbox=%d shipments=%d", ordersCount, unpubCount, shipmentsMid)
	if ordersCount != int64(warmOrders+duringOutage) || unpubCount == 0 || shipmentsMid != warmOrders {
		t.Fatalf("unexpected mid-blackout state: orders=%d unpub=%d shipments=%d", ordersCount, unpubCount, shipmentsMid)
	}

	// Heal the Kafka TCP outage and wait for automatic exponential-backoff recovery.
	if err := suite.kafkaProxy.Enable(); err != nil {
		t.Fatalf("re-enable kafka proxy: %v", err)
	}

	aud := newResilientAuditor(t, "Broker-Unavailable", topic, startedAt)
	rec, err := aud.WaitUntilConsistent(context.Background(), 60*time.Second)
	recordAuditReport(t, rec)
	_ = orderProc.Stop(3 * time.Second)
	_ = shipProc.Stop(3 * time.Second)

	if err != nil || !rec.Passed || rec.Discrepancy != 0 {
		t.Fatalf("outbox pipeline failed to recover cleanly after Kafka blackout (err=%v): %+v", err, rec)
	}
}
