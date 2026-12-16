package worker

import (
	"context"
	"encoding/json"
	"log/slog"
	"sync"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/actor"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/google/uuid"
)

type ReconcileStore interface {
	ListAdmitted(context.Context, uuid.UUID, int) ([]domain.Request, error)
	MarkCompleted(context.Context, uuid.UUID, json.RawMessage) error
	MarkFailed(context.Context, uuid.UUID, json.RawMessage, string) error
}

type Reconciler struct {
	Store    ReconcileStore
	Resolver actor.RequestResolver
	Interval time.Duration
	Logger   *slog.Logger
	cursor   uuid.UUID
}

func (r *Reconciler) Run(ctx context.Context) error {
	timer := time.NewTimer(0)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-timer.C:
			r.once(ctx)
			timer.Reset(r.Interval)
		}
	}
}

func (r *Reconciler) once(ctx context.Context) {
	requests, err := r.Store.ListAdmitted(ctx, r.cursor, 100)
	if err != nil {
		r.Logger.Error("list admitted requests", "error", err)
		return
	}
	if len(requests) == 0 {
		r.cursor = uuid.Nil
		return
	}
	r.cursor = requests[len(requests)-1].ID
	groups := make(map[uuid.UUID][]domain.Request)
	for _, req := range requests {
		groups[req.BindingID] = append(groups[req.BindingID], req)
	}
	var wg sync.WaitGroup
	slots := make(chan struct{}, 4)
	for _, group := range groups {
		select {
		case slots <- struct{}{}:
		case <-ctx.Done():
			wg.Wait()
			return
		}
		wg.Add(1)
		go func(group []domain.Request) {
			defer wg.Done()
			defer func() { <-slots }()
			r.reconcileGroup(ctx, group)
		}(group)
	}
	wg.Wait()
}

func (r *Reconciler) reconcileGroup(ctx context.Context, requests []domain.Request) {
	first := requests[0]
	logger := r.Logger.With("tenant_id", first.TenantID, "agent_id", first.AgentID, "binding_id", first.BindingID)
	runtime, err := r.Resolver.Resolve(ctx, first)
	if err != nil {
		logger.Warn("resolve reconciliation route", "error", err)
		return
	}
	if err := runtime.Ready(ctx); err != nil {
		logger.Warn("wake actor before reconciliation", "error", err)
		return
	}
	for _, request := range requests {
		if request.ActorSubmissionID == nil {
			continue
		}
		result, status, err := runtime.Query(ctx, *request.ActorSubmissionID)
		if err != nil {
			logger.Warn("query actor submission", "request_id", request.ID, "error", err)
			// Do not spend one full timeout per request on a broken Actor.
			// The scan cursor still advances, so other routes cannot starve.
			return
		}
		switch status {
		case "done":
			if err := r.Store.MarkCompleted(ctx, request.ID, result); err != nil {
				logger.Error("mark request completed", "request_id", request.ID, "error", err)
			}
		case "failed":
			if err := r.Store.MarkFailed(ctx, request.ID, result, "actor submission failed"); err != nil {
				logger.Error("mark request failed", "request_id", request.ID, "error", err)
			}
		}
	}
}
