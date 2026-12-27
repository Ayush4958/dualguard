package auditor

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

// FormatTerminalReport renders rec as an ASCII consistency balance sheet.
func FormatTerminalReport(rec *AuditRecord) string {
	if rec == nil {
		return ""
	}

	var b strings.Builder
	divider := "═══════════════════════════════════════════════════════════════"
	b.WriteString(divider + "\n")
	fmt.Fprintf(&b, "  CONSISTENCY AUDIT REPORT — Scenario: %s\n", rec.Scenario)
	b.WriteString(divider + "\n")
	fmt.Fprintf(&b, "  Target Architecture:   %s\n", rec.TargetArchitecture)
	fmt.Fprintf(&b, "  Duration:              %s\n", rec.CompletedAt.Sub(rec.StartedAt).Round(1e6))
	fmt.Fprintf(&b, "  Orders Committed:      %d\n", rec.CommittedOrders)

	if rec.TargetArchitecture == ModeResilient {
		fmt.Fprintf(&b, "  Outbox Events Staged:  %d\n", rec.OutboxEventsStaged)
		fmt.Fprintf(&b, "  Outbox Events Drained: %d (Failed: %d)\n", rec.OutboxEventsDrained, rec.OutboxEventsFailed)
	} else {
		b.WriteString("  Outbox Events:         N/A (Direct Publish)\n")
	}

	fmt.Fprintf(&b, "  Kafka Messages Read:   %d\n", rec.KafkaMessagesObserved)
	fmt.Fprintf(&b, "  Unique Shipments:      %d (Total Rows: %d)\n", rec.UniqueShipments, rec.TotalShipments)
	fmt.Fprintf(&b, "  Duplicate Executions:  %d\n", rec.DuplicateShipments)

	if rec.TargetArchitecture == ModeResilient {
		fmt.Fprintf(&b, "  Duplicates Suppressed: %d (Idempotency Keys: %d)\n", rec.DuplicatesSuppressed, rec.IdempotencyKeysCount)
	}

	if len(rec.MissingOrderIDs) > 0 {
		fmt.Fprintf(&b, "  Missing Shipments:     %d (lost events)\n", len(rec.MissingOrderIDs))
	}
	if len(rec.PhantomOrderIDs) > 0 {
		fmt.Fprintf(&b, "  Phantom Shipments:     %d\n", len(rec.PhantomOrderIDs))
	}

	fmt.Fprintf(&b, "  Discrepancy Score:     %d\n", rec.Discrepancy)
	if rec.Passed {
		b.WriteString("  STATUS:                PASSED (Consistent State Maintained)\n")
	} else if rec.TargetArchitecture != ModeResilient {
		b.WriteString("  STATUS:                FAILED (State Divergence Detected — expected for naive baseline)\n")
	} else {
		b.WriteString("  STATUS:                FAILED (State Divergence Detected)\n")
	}
	b.WriteString(divider + "\n")
	return b.String()
}

// WriteReportArtifacts serializes rec into both JSON and terminal report text
// files inside dir, returning their paths.
func WriteReportArtifacts(dir string, rec *AuditRecord) (jsonPath, txtPath string, err error) {
	if rec == nil {
		return "", "", fmt.Errorf("auditor: nil audit record")
	}
	if strings.TrimSpace(dir) == "" {
		return "", "", fmt.Errorf("auditor: artifact directory is empty")
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return "", "", fmt.Errorf("auditor: create results dir %q: %w", dir, err)
	}

	base := fmt.Sprintf("%s-%s-%s",
		sanitizeSlug(rec.Scenario),
		sanitizeSlug(string(rec.TargetArchitecture)),
		rec.CompletedAt.UTC().Format("20060102-150405.000"),
	)

	jsonBytes, err := json.MarshalIndent(rec, "", "  ")
	if err != nil {
		return "", "", fmt.Errorf("auditor: marshal json report: %w", err)
	}

	jsonPath = filepath.Join(dir, base+".json")
	if err := os.WriteFile(jsonPath, append(jsonBytes, '\n'), 0o644); err != nil {
		return "", "", fmt.Errorf("auditor: write json artifact %q: %w", jsonPath, err)
	}

	txtPath = filepath.Join(dir, base+".txt")
	if err := os.WriteFile(txtPath, []byte(FormatTerminalReport(rec)), 0o644); err != nil {
		return "", "", fmt.Errorf("auditor: write text artifact %q: %w", txtPath, err)
	}

	return jsonPath, txtPath, nil
}

func sanitizeSlug(s string) string {
	s = strings.ToLower(strings.TrimSpace(s))
	var b strings.Builder
	prevDash := false
	for _, r := range s {
		if (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') {
			b.WriteRune(r)
			prevDash = false
		} else if !prevDash {
			b.WriteByte('-')
			prevDash = true
		}
	}
	out := strings.Trim(b.String(), "-")
	if out == "" {
		return "report"
	}
	return out
}
