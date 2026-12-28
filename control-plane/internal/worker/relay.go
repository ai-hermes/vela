package worker

import (
	"context"
	"log/slog"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/domain"
)

type OutboxStore interface {
	PublishOutboxBatch(context.Context, int, func(context.Context, domain.OutboxEvent) (string, error)) (int, error)
}

type EventPublisher interface {
	Publish(context.Context, domain.OutboxEvent) (string, error)
}

type Relay struct {
	Store    OutboxStore
	Stream   EventPublisher
	Interval time.Duration
	Logger   *slog.Logger
}

func (r *Relay) Run(ctx context.Context) error {
	timer := time.NewTimer(0)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-timer.C:
			count, err := r.Store.PublishOutboxBatch(ctx, 100, r.Stream.Publish)
			if err != nil && ctx.Err() == nil {
				r.Logger.Error("publish outbox", "error", err)
			}
			if count == 100 {
				timer.Reset(time.Millisecond)
			} else {
				timer.Reset(r.Interval)
			}
		}
	}
}
