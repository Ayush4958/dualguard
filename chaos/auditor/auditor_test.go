package auditor

import (
	"encoding/json"
	"os"
	"strings"
	"testing"
	"time"
)

func TestReconcileSnapshot_ResilientAndNaiveInvariants(t *testing.T) {
	now := time.Now().UTC()

	t.Run("resilient exact pass with suppressed redeliveries", func(t *testing.T) {
		rec := ReconcileSnapshot("Relay-Crash", ModeResilient, now, now.Add(2*time.Second), Snapshot{
			CommittedOrderIDs:       []string{"o1", "o2", "o3"},
			ShipmentCountsByOrderID: map[string]int64{"o1": 1, "o2": 1, "o3": 1},
			OutboxStaged:            3,
			OutboxDrained:           3,
			OutboxFailed:            0,
			IdempotencyKeysCount:    3,
			KafkaMessagesObserved:   5,
		})
		if !rec.Passed || rec.Discrepancy != 0 {
			t.Fatalf("expected clean pass, got %+v", rec)
		}
		if rec.DuplicatesSuppressed != 2 {
			t.Fatalf("expected 2 suppressed duplicates, got %d", rec.DuplicatesSuppressed)
		}
	})

	t.Run("naive lost and duplicated orders must not cancel each other", func(t *testing.T) {
		// o1 committed with 0 shipments (lost), o2 committed with 2 shipments (duplicated):
		// naive subtraction orders(2)-totalShipments(2) == 0 would false-pass!
		rec := ReconcileSnapshot("Network-Partition", ModeNaive, now, now.Add(time.Second), Snapshot{
			CommittedOrderIDs:       []string{"o1", "o2"},
			ShipmentCountsByOrderID: map[string]int64{"o2": 2},
		})
		if rec.Passed {
			t.Fatalf("expected fail when lost and duplicated orders mask row count")
		}
		if rec.Discrepancy != 2 || len(rec.MissingOrderIDs) != 1 || rec.DuplicateShipments != 1 {
			t.Fatalf("unexpected discrepancy breakdown: %+v", rec)
		}
	})

	t.Run("resilient fails if outbox has pending or failed rows despite shipments", func(t *testing.T) {
		rec := ReconcileSnapshot("Stuck-Outbox", ModeResilient, now, now.Add(time.Second), Snapshot{
			CommittedOrderIDs:       []string{"o1"},
			ShipmentCountsByOrderID: map[string]int64{"o1": 1},
			OutboxStaged:            1,
			OutboxDrained:           0,
			OutboxFailed:            1,
			IdempotencyKeysCount:    1,
		})
		if rec.Passed {
			t.Fatalf("expected resilient audit failure on non-zero OutboxFailed")
		}
	})
}

func TestReportFormattingAndArtifacts(t *testing.T) {
	now := time.Now().UTC()
	rec := ReconcileSnapshot("Crash-After-Commit", ModeNaive, now, now.Add(1500*time.Millisecond), Snapshot{
		CommittedOrderIDs:       []string{"o1", "o2", "o3"},
		ShipmentCountsByOrderID: map[string]int64{"o1": 1, "o2": 1},
		KafkaMessagesObserved:   2,
	})

	out := FormatTerminalReport(rec)
	for _, substr := range []string{
		"CONSISTENCY AUDIT REPORT",
		"NAIVE DUAL-WRITE",
		"Orders Committed:      3",
		"Missing Shipments:     1",
		"Discrepancy Score:     1",
		"FAILED",
	} {
		if !strings.Contains(out, substr) {
			t.Fatalf("terminal report missing %q:\n%s", substr, out)
		}
	}

	dir := t.TempDir()
	jsonPath, txtPath, err := WriteReportArtifacts(dir, rec)
	if err != nil {
		t.Fatalf("WriteReportArtifacts: %v", err)
	}

	rawJSON, err := os.ReadFile(jsonPath)
	if err != nil {
		t.Fatalf("read json artifact: %v", err)
	}
	var decoded AuditRecord
	if err := json.Unmarshal(rawJSON, &decoded); err != nil {
		t.Fatalf("unmarshal json artifact: %v", err)
	}
	if decoded.Discrepancy != 1 || decoded.Passed {
		t.Fatalf("unexpected decoded JSON artifact: %+v", decoded)
	}
	if _, err := os.Stat(txtPath); err != nil {
		t.Fatalf("stat txt artifact: %v", err)
	}
}
