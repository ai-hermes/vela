package api

import (
	"context"

	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/google/uuid"
)

type requestWaitViewStore interface {
	GetRequestWaitView(context.Context, string, uuid.UUID) (domain.RequestWaitView, error)
	ListRequestWaiting(context.Context, string, []uuid.UUID) (map[uuid.UUID]bool, error)
}

func (a API) attachWaitView(ctx context.Context, request *domain.Request) error {
	store, ok := a.Store.(requestWaitViewStore)
	if !ok {
		return nil
	}
	view, err := store.GetRequestWaitView(ctx, request.TenantID, request.ID)
	if err != nil {
		return err
	}
	request.Waiting = view.Waiting
	request.PendingInputs = view.PendingInputs
	return nil
}

func (a API) attachListWaiting(ctx context.Context, tenantID string, requests []domain.Request) error {
	store, ok := a.Store.(requestWaitViewStore)
	if !ok || len(requests) == 0 {
		return nil
	}
	ids := make([]uuid.UUID, 0, len(requests))
	for _, request := range requests {
		ids = append(ids, request.ID)
	}
	waiting, err := store.ListRequestWaiting(ctx, tenantID, ids)
	if err != nil {
		return err
	}
	for i := range requests {
		requests[i].Waiting = waiting[requests[i].ID]
	}
	return nil
}
