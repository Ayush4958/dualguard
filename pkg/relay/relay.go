package relay

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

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

	poller, err := NewPollerWithConfig(pool, cfg)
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

	// Drain stale IN_FLIGHT leases left behind by an earlier abrupt process crash.
	if reclaimed := r.reclaimAllStale(ctx); reclaimed > 0 {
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

	publishedClaims := make([]ClaimRef, 0, len(records))
	var publishedEventTypes []string
	var releasedClaims []ClaimRef
	var failures []FailureUpdate
	var failedEventTypes []string

	if len(results) == len(records) {
		for i, res := range results {
			claim := ClaimRef{EventID: res.EventID, ClaimToken: records[i].ClaimToken}
			if res.Err == nil {
				publishedClaims = append(publishedClaims, claim)
				publishedEventTypes = append(publishedEventTypes, records[i].Envelope.EventType)
			} else if ctx.Err() != nil && isCancelErr(res.Err) {
				releasedClaims = append(releasedClaims, claim)
			} else {
				failures = append(failures, FailureUpdate{
					EventID:    res.EventID,
					ClaimToken: records[i].ClaimToken,
					RetryCount: records[i].RetryCount,
					Err:        res.Err,
				})
				failedEventTypes = append(failedEventTypes, records[i].Envelope.EventType)
			}
		}
	} else {
		for _, rec := range records {
			if ctx.Err() != nil && (pubErr == nil || isCancelErr(pubErr)) {
				releasedClaims = append(releasedClaims, ClaimRef{
					EventID:    rec.Envelope.ID,
					ClaimToken: rec.ClaimToken,
				})
				continue
			}
			failures = append(failures, FailureUpdate{
				EventID:    rec.Envelope.ID,
				ClaimToken: rec.ClaimToken,
				RetryCount: rec.RetryCount,
				Err:        pubErr,
			})
			failedEventTypes = append(failedEventTypes, rec.Envelope.EventType)
		}
	}
	endPublishBatchSpan(span, len(publishedClaims), len(failures), pubErr)

	// Preserve status marking on graceful shutdown so broker-ACKed messages are
	// not needlessly left IN_FLIGHT for redelivery, while canceled publishes are
	// released back to PENDING without consuming retry budget.
	markCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), r.cfg.QueryTimeout)
	defer cancel()

	markErr := false
	confirmedPublished := 0
	confirmedFailed := 0

	if len(publishedClaims) > 0 {
		if err := r.marker.MarkPublished(markCtx, publishedClaims); err != nil {
			markErr = true
			r.cfg.Logger.Error("failed to mark events published", "worker_id", workerID, "count", len(publishedClaims), "error", err)
		} else {
			confirmedPublished = len(publishedClaims)
			for _, et := range publishedEventTypes {
				r.observer().OnEventPublished(et)
			}
			r.cfg.Logger.Info("published outbox batch",
				"worker_id", workerID,
				"count", len(publishedClaims),
			)
		}
	}

	if len(releasedClaims) > 0 {
		if err := r.marker.ReleaseClaims(markCtx, releasedClaims); err != nil {
			markErr = true
			r.cfg.Logger.Error("failed to release canceled claims on shutdown", "worker_id", workerID, "count", len(releasedClaims), "error", err)
		} else {
			r.cfg.Logger.Info("released in-flight claims without penalty on shutdown",
				"worker_id", workerID,
				"count", len(releasedClaims),
			)
		}
	}

	if len(failures) > 0 {
		if err := r.marker.MarkFailed(markCtx, failures); err != nil {
			markErr = true
			r.cfg.Logger.Error("failed to mark events failed", "worker_id", workerID, "count", len(failures), "error", err)
		} else {
			confirmedFailed = len(failures)
			for _, et := range failedEventTypes {
				r.observer().OnEventFailed(et)
			}
			r.cfg.Logger.Warn("scheduled retry for failed outbox events",
				"worker_id", workerID,
				"count", len(failures),
				"error", pubErr,
			)
		}
	}

	r.observer().OnPublishBatch(pubDuration, confirmedPublished, confirmedFailed)

	return len(records) == r.cfg.BatchSize, len(failures) > 0 || markErr
}

func (r *Relay) reclaimAllStale(ctx context.Context) int64 {
	var total int64
	for {
		if ctx.Err() != nil {
			return total
		}
		reclaimed, err := r.poller.ReclaimStale(ctx, r.cfg.ClaimTimeout, r.cfg.BatchSize)
		if err != nil {
			if ctx.Err() == nil {
				r.cfg.Logger.Warn("stale lease sweep failed", "error", err)
			}
			return total
		}
		total += reclaimed
		if reclaimed < int64(r.cfg.BatchSize) {
			return total
		}
		if !sleepWithContext(ctx, 10*time.Millisecond) {
			return total
		}
	}
}

func isCancelErr(err error) bool {
	return errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)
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
			if reclaimed := r.reclaimAllStale(ctx); reclaimed > 0 {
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
