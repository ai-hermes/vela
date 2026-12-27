package worker

import (
	"context"
	"log/slog"
	"time"
)

const (
	queuedStaleAfter    = time.Minute
	queuedRecoveryBatch = 100
)

type QueuedRecoveryStore interface {
	ReenqueueStaleQueued(context.Context, time.Duration, int32) (int64, error)
}

type QueuedRecovery struct {
	Store    QueuedRecoveryStore
	Interval time.Duration
	Logger   *slog.Logger
}

func (r *QueuedRecovery) Run(ctx context.Context) error {
	timer := time.NewTimer(0)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-timer.C:
			count, err := r.Store.ReenqueueStaleQueued(ctx, queuedStaleAfter, queuedRecoveryBatch)
			if ctx.Err() != nil {
				return nil
			}
			if err != nil {
				r.Logger.Error("recover queued dispatch", "error", err)
			} else if count > 0 {
				r.Logger.Info("re-enqueued stale queued requests", "count", count)
			}
			timer.Reset(r.Interval)
		}
	}
}
