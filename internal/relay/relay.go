package relay

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Relay coordinates concurrent outbox polling workers, stale IN_FLIGHT lease
// recovery, Kafka batch publication, status marking, and table compaction.
type Relay struct {
	poller    Poller
	publisher Publisher
	marker    Marker
	cleaner   Cleaner
	cfg       Config
}

// New initializes a production Relay backed by PostgreSQL (pgxpool) and Kafka.
func New(pool *pgxpool.Pool, brokers []string, opts ...Option) (*Relay, error) {
	cfg := DefaultConfig()
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	if err := cfg.Validate(); err != nil {
		return nil, err
	}

	poller, err := NewPoller(pool, cfg.TableName, cfg.QueryTimeout)
	if err != nil {
		return nil, err
	}
	publisher, err := NewKafkaPublisher(brokers, cfg)
	if err != nil {
		return nil, err
	}
	marker, err := NewMarker(pool, cfg)
	if err != nil {
		_ = publisher.Close()
		return nil, err
	}
	cleaner, err := NewCleaner(pool, cfg)
	if err != nil {
		_ = publisher.Close()
		return nil, err
	}

	return NewWithDeps(poller, publisher, marker, cleaner, cfg)
}

// NewWithDeps creates a Relay from injected dependencies (primarily for testing).
func NewWithDeps(poller Poller, publisher Publisher, marker Marker, cleaner Cleaner, cfg Config) (*Relay, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	if poller == nil {
		return nil, fmt.Errorf("relay: poller is nil")
	}
	if publisher == nil {
		return nil, fmt.Errorf("relay: publisher is nil")
	}
	if marker == nil {
		return nil, fmt.Errorf("relay: marker is nil")
	}

	return &Relay{
		poller:    poller,
		publisher: publisher,
		marker:    marker,
		cleaner:   cleaner,
		cfg:       cfg,
	}, nil
}

// Start launches WorkerCount polling goroutines, a stale-lease reaper, and the
// optional background compaction cleaner. It blocks until ctx is canceled, waits
// for in-flight batches to complete status marking, and closes the publisher.
func (r *Relay) Start(ctx context.Context) error {
	var wg sync.WaitGroup

	// Run one immediate stale-lease sweep at startup to recover any rows left
	// IN_FLIGHT by an earlier abrupt process crash.
	if reclaimed, err := r.poller.ReclaimStale(ctx, r.cfg.ClaimTimeout, r.cfg.BatchSize); err != nil && ctx.Err() == nil {
		r.cfg.Logger.Warn("initial stale lease sweep failed", "error", err)
	} else if reclaimed > 0 {
		r.observer().OnStaleReclaim(reclaimed)
		r.cfg.Logger.Info("reclaimed stale in-flight events on startup", "count", reclaimed)
	}

	for i := 0; i < r.cfg.WorkerCount; i++ {
		workerID := i + 1
		wg.Add(1)
		go func() {
			defer wg.Done()
			r.runWorker(ctx, workerID)
		}()
	}

	wg.Add(1)
	go func() {
		defer wg.Done()
		r.runReaper(ctx)
	}()

	if r.cleaner != nil {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_ = r.cleaner.Run(ctx)
		}()
	}

	<-ctx.Done()
	wg.Wait()

	if err := r.publisher.Close(); err != nil {
		return fmt.Errorf("relay: close publisher: %w", err)
	}
	return nil
}

func (r *Relay) runWorker(ctx context.Context, workerID int) {
	for {
		if ctx.Err() != nil {
			return
		}

		drainedFullBatch, hadFailure := r.processOnce(ctx, workerID)
		if ctx.Err() != nil {
			return
		}

		// Drain immediately without sleeping when a full batch succeeded with no errors.
		if drainedFullBatch && !hadFailure {
			continue
		}

		if !sleepWithContext(ctx, r.cfg.PollInterval) {
			return
		}
	}
}

func (r *Relay) processOnce(ctx context.Context, workerID int) (fullBatch bool, hadFailure bool) {
	records, err := r.poller.ClaimBatch(ctx, r.cfg.BatchSize)
	if err != nil {
		if ctx.Err() == nil {
			r.cfg.Logger.Warn("failed to claim outbox batch", "worker_id", workerID, "error", err)
		}
		return false, true
	}
	if len(records) == 0 {
		return false, false
	}

	pubStart := time.Now()
	pubCtx, span := startPublishBatchSpan(ctx, records)
	results, pubErr := r.publisher.PublishBatch(pubCtx, records)
	pubDuration := time.Since(pubStart)

	publishedIDs := make([]uuid.UUID, 0, len(records))
	var failures []FailureUpdate

	if len(results) == len(records) {
		for i, res := range results {
			if res.Err == nil {
				publishedIDs = append(publishedIDs, res.EventID)
				r.observer().OnEventPublished(records[i].Envelope.EventType)
			} else {
				failures = append(failures, FailureUpdate{
					EventID:    res.EventID,
					RetryCount: records[i].RetryCount,
					Err:        res.Err,
				})
				r.observer().OnEventFailed(records[i].Envelope.EventType)
			}
		}
	} else {
		for _, rec := range records {
			failures = append(failures, FailureUpdate{
				EventID:    rec.Envelope.ID,
				RetryCount: rec.RetryCount,
				Err:        pubErr,
			})
			r.observer().OnEventFailed(rec.Envelope.EventType)
		}
	}
	endPublishBatchSpan(span, len(publishedIDs), len(failures), pubErr)
	r.observer().OnPublishBatch(pubDuration, len(publishedIDs), len(failures))

	// Preserve status marking on graceful shutdown so broker-ACKed messages are
	// not needlessly left IN_FLIGHT for redelivery.
	markCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), r.cfg.QueryTimeout)
	defer cancel()

	if len(publishedIDs) > 0 {
		if err := r.marker.MarkPublished(markCtx, publishedIDs); err != nil {
			r.cfg.Logger.Error("failed to mark events published", "worker_id", workerID, "count", len(publishedIDs), "error", err)
		} else {
			r.cfg.Logger.Info("published outbox batch",
				"worker_id", workerID,
				"count", len(publishedIDs),
			)
		}
	}

	if len(failures) > 0 {
		if err := r.marker.MarkFailed(markCtx, failures); err != nil {
			r.cfg.Logger.Error("failed to mark events failed", "worker_id", workerID, "count", len(failures), "error", err)
		} else {
			r.cfg.Logger.Warn("scheduled retry for failed outbox events",
				"worker_id", workerID,
				"count", len(failures),
				"error", pubErr,
			)
		}
	}

	return len(records) == r.cfg.BatchSize, len(failures) > 0
}

func (r *Relay) runReaper(ctx context.Context) {
	interval := r.cfg.ClaimTimeout / 2
	if interval <= 0 {
		interval = time.Second
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			reclaimed, err := r.poller.ReclaimStale(ctx, r.cfg.ClaimTimeout, r.cfg.BatchSize)
			if err != nil {
				if ctx.Err() == nil {
					r.cfg.Logger.Warn("stale lease reaper failed", "error", err)
				}
				continue
			}
			if reclaimed > 0 {
				r.observer().OnStaleReclaim(reclaimed)
				r.cfg.Logger.Warn("reclaimed stale in-flight outbox rows", "count", reclaimed)
			}
		}
	}
}

func sleepWithContext(ctx context.Context, d time.Duration) bool {
	timer := time.NewTimer(d)
	defer timer.Stop()

	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}
