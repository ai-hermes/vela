package worker

import (
	"context"
	"log/slog"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/ai-hermes/vela/control-plane/internal/metrics"
	"github.com/google/uuid"
)

const (
	queuedStaleAfter    = time.Minute
	queuedRecoveryBatch = 100
)

type QueuedRecoveryStore interface {
	ListStaleQueuedDispatches(context.Context, time.Duration, domain.DispatchRecoveryCandidate, int32) ([]domain.DispatchRecoveryCandidate, error)
	ReenqueueLostQueued(context.Context, time.Duration, []int64) (int64, error)
}

type QueuedRecoveryStream interface {
	MissingQueuedDispatches(context.Context, []domain.DispatchRecoveryCandidate) ([]int64, error)
}

type QueuedRecovery struct {
	Store    QueuedRecoveryStore
	Stream   QueuedRecoveryStream
	Interval time.Duration
	Logger   *slog.Logger
}

func (r *QueuedRecovery) Run(ctx context.Context) error {
	timer := time.NewTimer(0)
	defer timer.Stop()
	var after domain.DispatchRecoveryCandidate
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-timer.C:
			next, err := r.scan(ctx, after)
			if ctx.Err() != nil {
				return nil
			}
			if err != nil {
				metrics.Default().DispatchRecoveryErrors.Inc()
				r.Logger.Error("recover queued dispatch", "error", err)
			}
			after = next
			timer.Reset(r.Interval)
		}
	}
}

func (r *QueuedRecovery) scan(ctx context.Context, after domain.DispatchRecoveryCandidate) (domain.DispatchRecoveryCandidate, error) {
	next := domain.DispatchRecoveryCandidate{}
	candidates, err := r.Store.ListStaleQueuedDispatches(ctx, queuedStaleAfter, after, queuedRecoveryBatch)
	if err != nil || len(candidates) == 0 {
		return next, err
	}
	if len(candidates) == queuedRecoveryBatch {
		// Keep a fixed age cutoff so a growing backlog cannot prevent a sweep
		// from finishing and revisiting entries behind the cursor.
		next = candidates[len(candidates)-1]
	}
	lost, err := r.Stream.MissingQueuedDispatches(ctx, candidates)
	if err != nil || len(lost) == 0 {
		return next, err
	}
	count, err := r.Store.ReenqueueLostQueued(ctx, queuedStaleAfter, lost)
	if count > 0 {
		metrics.Default().DispatchReenqueued.Add(float64(count))
		r.Logger.Info("re-enqueued lost queued requests", "count", count)
	}
	return next, err
}

// A replay may be the first delivery. Race the periodic canceler for the
// same lease immediately after admission, including intent written during RPC.
func (c *Canceler) cancelAfterAdmission(ctx context.Context, id uuid.UUID) {
	if c == nil {
		return
	}
	s, ok := c.Store.(interface {
		ClaimCancelForAdmission(context.Context, time.Duration, int, uuid.UUID) ([]domain.CancelClaim, error)
	})
	if !ok {
		return
	}
	claims, err := s.ClaimCancelForAdmission(ctx, c.lease(), 1, id)
	if err != nil {
		c.logger().Warn("claim cancel after admission", "request_id", id, "error", err)
		return
	}
	if len(claims) > 0 {
		c.processCancelClaim(ctx, claims[0])
	}
}
