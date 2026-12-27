//go:build integration

package scenarios_test

import (
	"context"
	"fmt"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/Ayush4958/dualguard/apps/chaos/harness"
)

func TestChaos_CrashAfterDBWrite_Naive(t *testing.T) {
	resetScenarioState(t)

	pc := harness.NewProcessController()
	t.Cleanup(pc.KillAll)

	topic := uniqueTopic("orders.naive.crash")
	group := uniqueTopic("naive-crash-grp")
	if err := suite.inspector.EnsureTopic(context.Background(), topic, 3); err != nil {
		t.Fatalf("ensure naive topic: %v", err)
	}

	// Separate consumer stays running while crashing naive producer restarts repeatedly,
	// avoiding stacked 30s Kafka SessionTimeout rebalances from dead single-process members.
	consumerProc, _ := startNaiveService(t, pc, topic, group, "WITH_CONSUMER=true")
	proc, baseURL := startNaiveService(t, pc, topic, group,
		"WITH_CONSUMER=false",
		"CHAOS_DELAY_MS=25",
		"CHAOS_CRASH_EVERY_N=3",
	)
	startedAt := time.Now().UTC()

	total := envIntOr("CHAOS_ORDERS", 15)
	client := &http.Client{Timeout: 5 * time.Second}
	crashes := 0

	for i := 0; i < total; i++ {
		_, err := postOrderHTTP(context.Background(), client, baseURL, fmt.Sprintf("naive-cust-%d", i), 42.50)
		if err != nil {
			// Every 3rd order commits to DB and calls os.Exit(1) before Kafka publish.
			waitCtx, waitCancel := context.WithTimeout(context.Background(), 5*time.Second)
			waitErr := proc.WaitExit(waitCtx)
			waitCancel()
			if proc.IsRunning() {
				t.Fatalf("naive order #%d failed (%v) while process remained alive (waitErr=%v):\n%s", i, err, waitErr, proc.Logs())
			}
			crashes++
			if err := proc.Start(); err != nil {
				t.Fatalf("restart naive after crash #%d: %v", crashes, err)
			}
			if err := proc.WaitHealthy(context.Background(), baseURL+"/healthz", 15*time.Second); err != nil {
				t.Fatalf("naive unhealthy after crash #%d: %v", crashes, err)
			}
		}
	}

	published := int64(total - crashes)
	if published > 0 {
		waitUntilShipmentCount(t, suite.directNaivePool, published, 25*time.Second)
	}
	_ = proc.Stop(3 * time.Second)
	_ = consumerProc.Stop(3 * time.Second)

	aud := newNaiveAuditor(t, "Crash-After-Commit", topic, startedAt)
	rec, err := aud.RunAudit(context.Background())
	if err != nil {
		t.Fatalf("run naive audit: %v", err)
	}
	recordAuditReport(t, rec)

	if rec.CommittedOrders < int64(total) {
		t.Fatalf("expected >= %d committed naive orders, got %d", total, rec.CommittedOrders)
	}
	if len(rec.MissingOrderIDs) == 0 || rec.Discrepancy == 0 || rec.Passed {
		t.Fatalf("expected naive crash scenario to lose events and fail audit, got %+v", rec)
	}
}

func TestChaos_CrashAfterDBWrite_Outbox(t *testing.T) {
	resetScenarioState(t)

	pc := harness.NewProcessController()
	t.Cleanup(pc.KillAll)

	topic := uniqueTopic("orders.outbox.crash")
	group := uniqueTopic("ship-crash-grp")
	if err := suite.inspector.EnsureTopic(context.Background(), topic, 3); err != nil {
		t.Fatalf("ensure resilient topic: %v", err)
	}

	orderProc, orderURL := startOrderService(t, pc, topic, true,
		"CLAIM_TIMEOUT=5s",
	)
	shipProc, _ := startShippingService(t, pc, topic, group)
	startedAt := time.Now().UTC()

	total := envIntOr("CHAOS_ORDERS", 18)
	client := &http.Client{Timeout: 5 * time.Second}

	for i := 0; i < total; i++ {
		if _, err := postOrderHTTP(context.Background(), client, orderURL, fmt.Sprintf("res-cust-%d", i), 99.95); err != nil {
			t.Fatalf("post order #%d failed: %v", i, err)
		}

		// Periodically SIGKILL order-service right after HTTP 201 commit response.
		if (i+1)%6 == 0 {
			if err := orderProc.Kill(); err != nil {
				t.Fatalf("SIGKILL order-service: %v", err)
			}
			if err := orderProc.Start(); err != nil {
				t.Fatalf("restart order-service: %v", err)
			}
			if err := orderProc.WaitHealthy(context.Background(), orderURL+"/healthz", 15*time.Second); err != nil {
				t.Fatalf("order-service unhealthy after SIGKILL: %v", err)
			}
		}
	}

	// Also inject an abrupt SIGKILL mid-burst during concurrent HTTP writes.
	var wg sync.WaitGroup
	for j := 0; j < 6; j++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			_, _ = postOrderHTTP(context.Background(), client, orderURL, fmt.Sprintf("burst-%d", idx), 25.00)
		}(j)
	}
	time.Sleep(15 * time.Millisecond)
	_ = orderProc.Kill()
	wg.Wait()

	if err := orderProc.Start(); err != nil {
		t.Fatalf("restart order-service after burst kill: %v", err)
	}
	if err := orderProc.WaitHealthy(context.Background(), orderURL+"/healthz", 15*time.Second); err != nil {
		t.Fatalf("order-service unhealthy after burst kill: %v", err)
	}

	aud := newResilientAuditor(t, "Crash-After-Commit", topic, startedAt)
	rec, err := aud.WaitUntilConsistent(context.Background(), 45*time.Second)
	recordAuditReport(t, rec)
	_ = orderProc.Stop(3 * time.Second)
	_ = shipProc.Stop(3 * time.Second)

	if err != nil || !rec.Passed || rec.Discrepancy != 0 {
		t.Fatalf("resilient outbox failed consistency after SIGKILL crashes (err=%v): %+v\n--- order-service logs ---\n%s\n--- shipping-service logs ---\n%s",
			err, rec, orderProc.Logs(), shipProc.Logs())
	}
	if rec.CommittedOrders < int64(total) {
		t.Fatalf("expected >= %d committed orders, got %d", total, rec.CommittedOrders)
	}
}
