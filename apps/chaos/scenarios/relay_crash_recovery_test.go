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

func TestChaos_RelayCrashRecovery_Outbox(t *testing.T) {
	resetScenarioState(t)

	pc := harness.NewProcessController()
	t.Cleanup(pc.KillAll)

	topic := uniqueTopic("orders.outbox.relaycrash")
	group := uniqueTopic("ship-relaycrash-grp")
	if err := suite.inspector.EnsureTopic(context.Background(), topic, 3); err != nil {
		t.Fatalf("ensure topic: %v", err)
	}

	// Start order-service with embedded relay disabled so standalone cmd/relay owns draining.
	orderProc, orderURL := startOrderService(t, pc, topic, false)
	shipProc, _ := startShippingService(t, pc, topic, group)
	startedAt := time.Now().UTC()

	total := envIntOr("CHAOS_ORDERS", 50)
	if total < 30 {
		total = 30
	}
	client := &http.Client{Timeout: 5 * time.Second}
	for i := 0; i < total; i++ {
		if _, err := postOrderHTTP(context.Background(), client, orderURL, fmt.Sprintf("relay-cust-%d", i), 60.0); err != nil {
			t.Fatalf("stage order %d: %v", i, err)
		}
	}

	// Pace Kafka batches slightly so SIGKILL strikes while batches are mid-drain.
	if err := suite.kafkaProxy.InjectLatencySpike(80, 20, 1.0); err != nil {
		t.Fatalf("inject latency spike: %v", err)
	}

	relayProc := startRelayBinary(t, pc, topic)
	waitUntilOutboxStatusCount(t, suite.directResilientPool, "PUBLISHED", 10, 20*time.Second)

	// Kill standalone cmd/relay abruptly mid-batch!
	if err := relayProc.Kill(); err != nil {
		t.Fatalf("kill cmd/relay mid-batch: %v", err)
	}

	var publishedAtCrash int64
	_ = suite.directResilientPool.QueryRow(context.Background(), "SELECT COUNT(*) FROM outbox_events WHERE status = 'PUBLISHED'").Scan(&publishedAtCrash)
	t.Logf("killed cmd/relay mid-drain at published=%d/%d", publishedAtCrash, total)

	if err := suite.kafkaProxy.ClearToxics(); err != nil {
		t.Fatalf("clear toxics: %v", err)
	}

	// Restart cmd/relay cleanly; expired CLAIM_TIMEOUT=2s locks are reclaimed automatically.
	if err := relayProc.Start(); err != nil {
		t.Fatalf("restart cmd/relay: %v", err)
	}

	aud := newResilientAuditor(t, "Relay-Crash-Recovery", topic, startedAt)
	rec, err := aud.WaitUntilConsistent(context.Background(), 45*time.Second)
	recordAuditReport(t, rec)

	_ = relayProc.Stop(3 * time.Second)
	_ = orderProc.Stop(3 * time.Second)
	_ = shipProc.Stop(3 * time.Second)

	if err != nil || !rec.Passed || rec.Discrepancy != 0 {
		t.Fatalf("relay crash recovery failed consistency check (err=%v): %+v", err, rec)
	}
	if rec.CommittedOrders != int64(total) {
		t.Fatalf("expected %d committed orders, got %d", total, rec.CommittedOrders)
	}
}
