// Package auditor mathematically reconciles committed orders, outbox rows,
// Kafka topic deliveries, and consumer shipments across chaos scenarios.
package auditor

import (
	"context"
	"fmt"
	"sort"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Ayush4958/dualguard/apps/chaos/harness"
)

// TargetMode identifies which consistency guarantees apply to an audit run.
type TargetMode string

const (
	ModeResilient TargetMode = "DUALGUARD OUTBOX"
	ModeNaive     TargetMode = "NAIVE DUAL-WRITE"
)

// AuditConfig specifies the scenario metadata, databases, and optional Kafka
// topic endpoints to inspect during reconciliation.
type AuditConfig struct {
	Scenario     string
	Mode         TargetMode
	ProducerDB   *pgxpool.Pool
	ConsumerDB   *pgxpool.Pool
	KafkaBrokers []string
	KafkaTopic   string
	StartedAt    time.Time
}

// Snapshot holds raw entity observations extracted from producer DB, consumer
// DB, and Kafka before reconciliation.
type Snapshot struct {
	CommittedOrderIDs       []string
	ShipmentCountsByOrderID map[string]int64
	OutboxStaged            int64
	OutboxDrained           int64
	OutboxFailed            int64
	IdempotencyKeysCount    int64
	KafkaMessagesObserved   int64
}

// AuditRecord summarizes mathematical invariants across an execution run.
type AuditRecord struct {
	Scenario              string     `json:"scenario"`
	TargetArchitecture    TargetMode `json:"target_architecture"`
	StartedAt             time.Time  `json:"started_at"`
	CompletedAt           time.Time  `json:"completed_at"`
	CommittedOrders       int64      `json:"committed_orders"`
	OutboxEventsStaged    int64      `json:"outbox_events_staged"`
	OutboxEventsDrained   int64      `json:"outbox_events_drained"`
	OutboxEventsFailed    int64      `json:"outbox_events_failed"`
	KafkaMessagesObserved int64      `json:"kafka_messages_observed"`
	IdempotencyKeysCount  int64      `json:"idempotency_keys_count"`
	UniqueShipments       int64      `json:"unique_shipments"`
	TotalShipments        int64      `json:"total_shipments"`
	DuplicateShipments    int64      `json:"duplicate_shipments"`
	DuplicatesSuppressed  int64      `json:"duplicates_suppressed"`
	MissingOrderIDs       []string   `json:"missing_order_ids,omitempty"`
	PhantomOrderIDs       []string   `json:"phantom_order_ids,omitempty"`
	Discrepancy           int64      `json:"discrepancy"`
	Passed                bool       `json:"passed"`
}

// Auditor executes database and Kafka queries to produce AuditRecord reports.
type Auditor struct {
	cfg AuditConfig
}

// New constructs an Auditor after validating required database connections.
func New(cfg AuditConfig) (*Auditor, error) {
	if cfg.ProducerDB == nil {
		return nil, fmt.Errorf("auditor: producer DB pool is nil")
	}
	if cfg.ConsumerDB == nil {
		cfg.ConsumerDB = cfg.ProducerDB
	}
	if cfg.Mode == "" {
		cfg.Mode = ModeResilient
	}
	if cfg.StartedAt.IsZero() {
		cfg.StartedAt = time.Now().UTC()
	}
	return &Auditor{cfg: cfg}, nil
}

// RunAudit queries current state across DBs and Kafka and returns the
// reconciled AuditRecord.
func (a *Auditor) RunAudit(ctx context.Context) (*AuditRecord, error) {
	orderIDs, err := queryCommittedOrderIDs(ctx, a.cfg.ProducerDB)
	if err != nil {
		return nil, err
	}
	shipmentCounts, err := queryShipmentCounts(ctx, a.cfg.ConsumerDB)
	if err != nil {
		return nil, err
	}

	snap := Snapshot{
		CommittedOrderIDs:       orderIDs,
		ShipmentCountsByOrderID: shipmentCounts,
	}

	if a.cfg.Mode == ModeResilient {
		if err := a.cfg.ProducerDB.QueryRow(ctx, `
			SELECT
				COUNT(*),
				COUNT(*) FILTER (WHERE status = 'PUBLISHED'),
				COUNT(*) FILTER (WHERE status = 'FAILED')
			FROM outbox_events
		`).Scan(&snap.OutboxStaged, &snap.OutboxDrained, &snap.OutboxFailed); err != nil {
			return nil, fmt.Errorf("auditor: query outbox_events: %w", err)
		}

		if err := a.cfg.ConsumerDB.QueryRow(ctx, `
			SELECT COUNT(*) FROM idempotency_keys
		`).Scan(&snap.IdempotencyKeysCount); err != nil {
			return nil, fmt.Errorf("auditor: query idempotency_keys: %w", err)
		}
	}

	if len(a.cfg.KafkaBrokers) > 0 && a.cfg.KafkaTopic != "" {
		insp, err := harness.NewKafkaInspector(a.cfg.KafkaBrokers)
		if err != nil {
			return nil, err
		}
		cnt, err := insp.CountMessages(ctx, a.cfg.KafkaTopic)
		if err != nil {
			return nil, fmt.Errorf("auditor: inspect kafka topic %q: %w", a.cfg.KafkaTopic, err)
		}
		snap.KafkaMessagesObserved = cnt
	}

	return ReconcileSnapshot(a.cfg.Scenario, a.cfg.Mode, a.cfg.StartedAt, time.Now().UTC(), snap), nil
}

// WaitUntilConsistent polls RunAudit until Passed == true or timeout expires.
func (a *Auditor) WaitUntilConsistent(ctx context.Context, timeout time.Duration) (*AuditRecord, error) {
	deadline := time.Now().Add(timeout)
	var last *AuditRecord
	for {
		rec, err := a.RunAudit(ctx)
		if err == nil {
			last = rec
			if rec.Passed {
				return rec, nil
			}
		}
		if ctx.Err() != nil {
			return last, ctx.Err()
		}
		if time.Now().After(deadline) {
			if err != nil {
				return last, err
			}
			return last, fmt.Errorf("auditor: timed out after %v waiting for zero discrepancy (discrepancy=%d missing=%d dup=%d staged=%d drained=%d)",
				timeout, last.Discrepancy, len(last.MissingOrderIDs), last.DuplicateShipments, last.OutboxEventsStaged, last.OutboxEventsDrained)
		}
		time.Sleep(150 * time.Millisecond)
	}
}

// ReconcileSnapshot computes set-level integrity invariants from raw observations.
// Separating reconciliation from SQL I/O ensures strict set checks where missing
// orders and duplicate shipments never cancel each other out numerically.
func ReconcileSnapshot(scenario string, mode TargetMode, startedAt, completedAt time.Time, snap Snapshot) *AuditRecord {
	committedSet := make(map[string]struct{}, len(snap.CommittedOrderIDs))
	uniqueOrders := make([]string, 0, len(snap.CommittedOrderIDs))
	for _, id := range snap.CommittedOrderIDs {
		if _, seen := committedSet[id]; !seen {
			committedSet[id] = struct{}{}
			uniqueOrders = append(uniqueOrders, id)
		}
	}

	var (
		missing         []string
		phantom         []string
		uniqueShipments int64
		totalShipments  int64
		dupShipments    int64
	)

	for _, id := range uniqueOrders {
		if snap.ShipmentCountsByOrderID[id] == 0 {
			missing = append(missing, id)
		}
	}
	sort.Strings(missing)

	for orderID, cnt := range snap.ShipmentCountsByOrderID {
		if cnt <= 0 {
			continue
		}
		totalShipments += cnt
		uniqueShipments++
		if cnt > 1 {
			dupShipments += cnt - 1
		}
		if _, ok := committedSet[orderID]; !ok {
			phantom = append(phantom, orderID)
		}
	}
	sort.Strings(phantom)

	var suppressed int64
	if mode == ModeResilient && snap.KafkaMessagesObserved > snap.IdempotencyKeysCount {
		suppressed = snap.KafkaMessagesObserved - snap.IdempotencyKeysCount
	}

	committedCount := int64(len(uniqueOrders))
	discrepancy := int64(len(missing)) + dupShipments + int64(len(phantom))

	passed := discrepancy == 0
	if mode == ModeResilient {
		passed = passed &&
			snap.OutboxStaged == committedCount &&
			snap.OutboxDrained == committedCount &&
			snap.OutboxFailed == 0 &&
			snap.IdempotencyKeysCount == uniqueShipments
	}

	return &AuditRecord{
		Scenario:              scenario,
		TargetArchitecture:    mode,
		StartedAt:             startedAt,
		CompletedAt:           completedAt,
		CommittedOrders:       committedCount,
		OutboxEventsStaged:    snap.OutboxStaged,
		OutboxEventsDrained:   snap.OutboxDrained,
		OutboxEventsFailed:    snap.OutboxFailed,
		KafkaMessagesObserved: snap.KafkaMessagesObserved,
		IdempotencyKeysCount:  snap.IdempotencyKeysCount,
		UniqueShipments:       uniqueShipments,
		TotalShipments:        totalShipments,
		DuplicateShipments:    dupShipments,
		DuplicatesSuppressed:  suppressed,
		MissingOrderIDs:       missing,
		PhantomOrderIDs:       phantom,
		Discrepancy:           discrepancy,
		Passed:                passed,
	}
}

func queryCommittedOrderIDs(ctx context.Context, pool *pgxpool.Pool) ([]string, error) {
	rows, err := pool.Query(ctx, `SELECT id FROM orders ORDER BY created_at ASC, id ASC`)
	if err != nil {
		return nil, fmt.Errorf("auditor: query orders: %w", err)
	}
	defer rows.Close()

	var ids []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, fmt.Errorf("auditor: scan order id: %w", err)
		}
		ids = append(ids, id)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("auditor: iterate orders: %w", err)
	}
	return ids, nil
}

func queryShipmentCounts(ctx context.Context, pool *pgxpool.Pool) (map[string]int64, error) {
	rows, err := pool.Query(ctx, `SELECT order_id, COUNT(*) FROM shipments GROUP BY order_id`)
	if err != nil {
		return nil, fmt.Errorf("auditor: query shipments: %w", err)
	}
	defer rows.Close()

	counts := make(map[string]int64)
	for rows.Next() {
		var orderID string
		var cnt int64
		if err := rows.Scan(&orderID, &cnt); err != nil {
			return nil, fmt.Errorf("auditor: scan shipment count: %w", err)
		}
		counts[orderID] = cnt
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("auditor: iterate shipments: %w", err)
	}
	return counts, nil
}
