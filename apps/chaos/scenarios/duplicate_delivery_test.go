//go:build integration

package scenarios_test

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/segmentio/kafka-go"

	"github.com/Ayush4958/dualguard/apps/chaos/harness"
)

func TestChaos_DuplicateDelivery_Outbox(t *testing.T) {
	resetScenarioState(t)

	pc := harness.NewProcessController()
	t.Cleanup(pc.KillAll)

	topic := uniqueTopic("orders.outbox.dup")
	group := uniqueTopic("ship-dup-outbox")
	if err := suite.inspector.EnsureTopic(context.Background(), topic, 3); err != nil {
		t.Fatalf("ensure outbox dup topic: %v", err)
	}

	orderProc, orderURL := startOrderService(t, pc, topic, true)
	shipProc, shipURL := startShippingService(t, pc, topic, group)
	startedAt := time.Now().UTC()
	client := &http.Client{Timeout: 5 * time.Second}

	total := envIntOr("CHAOS_ORDERS", 15)
	for i := 0; i < total; i++ {
		if _, err := postOrderHTTP(context.Background(), client, orderURL, fmt.Sprintf("dup-cust-%d", i), 35.0); err != nil {
			t.Fatalf("order %d: %v", i, err)
		}
	}

	aud := newResilientAuditor(t, "Duplicate-Delivery", topic, startedAt)
	if _, err := aud.WaitUntilConsistent(context.Background(), 30*time.Second); err != nil {
		t.Fatalf("initial delivery wait failed: %v", err)
	}

	// Stop shipping-service cleanly so consumer group enters Empty state, rewind offsets, and append extra duplicates.
	_ = shipProc.Stop(5 * time.Second)
	if err := suite.inspector.ResetGroupOffsets(context.Background(), group); err != nil {
		t.Fatalf("reset outbox group offsets: %v", err)
	}

	envs, err := suite.inspector.ReadAllEnvelopes(context.Background(), topic)
	if err != nil || len(envs) == 0 {
		t.Fatalf("read envelopes for duplicate injection (len=%d): %v", len(envs), err)
	}
	dupLimit := 5
	if len(envs) < dupLimit {
		dupLimit = len(envs)
	}
	w := &kafka.Writer{
		Addr:         kafka.TCP(suite.kafkaProxyAddr),
		Topic:        topic,
		Balancer:     &kafka.Hash{},
		RequiredAcks: kafka.RequireAll,
	}
	var dupMsgs []kafka.Message
	for _, env := range envs[:dupLimit] {
		b, _ := json.Marshal(env)
		dupMsgs = append(dupMsgs, kafka.Message{Key: []byte(env.AggregateID), Value: b})
	}
	if err := w.WriteMessages(context.Background(), dupMsgs...); err != nil {
		_ = w.Close()
		t.Fatalf("inject duplicate Kafka messages: %v", err)
	}
	_ = w.Close()

	// Restart shipping-service; replays every prior offset plus injected duplicates.
	if err := shipProc.Start(); err != nil {
		t.Fatalf("restart shipping-service: %v", err)
	}
	if err := shipProc.WaitHealthy(context.Background(), shipURL+"/healthz", 15*time.Second); err != nil {
		t.Fatalf("shipping-service unhealthy on replay restart: %v", err)
	}

	expectedDupLogs := total + dupLimit
	deadline := time.Now().Add(25 * time.Second)
	for time.Now().Before(deadline) {
		if strings.Count(shipProc.Logs(), "duplicate event detected") >= expectedDupLogs {
			break
		}
		time.Sleep(150 * time.Millisecond)
	}

	rec, err := aud.RunAudit(context.Background())
	recordAuditReport(t, rec)
	_ = orderProc.Stop(3 * time.Second)
	_ = shipProc.Stop(3 * time.Second)

	if err != nil || !rec.Passed || rec.Discrepancy != 0 {
		t.Fatalf("expected zero duplicate shipments under replay (err=%v): %+v", err, rec)
	}
	if rec.DuplicatesSuppressed < int64(dupLimit) {
		t.Fatalf("expected >= %d duplicates suppressed metric, got %d", dupLimit, rec.DuplicatesSuppressed)
	}
	if dupLogs := strings.Count(shipProc.Logs(), "duplicate event detected"); dupLogs < expectedDupLogs {
		t.Fatalf("expected >= %d duplicate suppression log lines, got %d", expectedDupLogs, dupLogs)
	}
}

func TestChaos_DuplicateDelivery_Naive(t *testing.T) {
	resetScenarioState(t)

	pc := harness.NewProcessController()
	t.Cleanup(pc.KillAll)

	topic := uniqueTopic("orders.naive.dup")
	group := uniqueTopic("naive-dup-grp")
	if err := suite.inspector.EnsureTopic(context.Background(), topic, 3); err != nil {
		t.Fatalf("ensure naive dup topic: %v", err)
	}

	proc, baseURL := startNaiveService(t, pc, topic, group)
	startedAt := time.Now().UTC()
	client := &http.Client{Timeout: 5 * time.Second}

	total := envIntOr("CHAOS_ORDERS", 15)
	for i := 0; i < total; i++ {
		if _, err := postOrderHTTP(context.Background(), client, baseURL, fmt.Sprintf("ndup-cust-%d", i), 35.0); err != nil {
			t.Fatalf("naive order %d: %v", i, err)
		}
	}
	waitUntilShipmentCount(t, suite.directNaivePool, int64(total), 25*time.Second)

	_ = proc.Stop(5 * time.Second)
	if err := suite.inspector.ResetGroupOffsets(context.Background(), group); err != nil {
		t.Fatalf("reset naive group offsets: %v", err)
	}

	if err := proc.Start(); err != nil {
		t.Fatalf("restart naive for duplicate replay: %v", err)
	}
	if err := proc.WaitHealthy(context.Background(), baseURL+"/healthz", 15*time.Second); err != nil {
		t.Fatalf("naive unhealthy on replay restart: %v", err)
	}

	waitUntilShipmentCount(t, suite.directNaivePool, int64(total*2), 25*time.Second)
	_ = proc.Stop(3 * time.Second)

	aud := newNaiveAuditor(t, "Duplicate-Delivery", topic, startedAt)
	rec, err := aud.RunAudit(context.Background())
	if err != nil {
		t.Fatalf("run naive dup audit: %v", err)
	}
	recordAuditReport(t, rec)

	if rec.DuplicateShipments < int64(total) || rec.Discrepancy == 0 || rec.Passed {
		t.Fatalf("expected naive consumer to create duplicate shipments on replay, got %+v", rec)
	}
}
