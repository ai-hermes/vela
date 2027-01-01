package api

import (
	"context"

	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/google/uuid"
)

type requestRollbackNoticeStore interface {
	ListRollbackNotices(context.Context, string, uuid.UUID) ([]domain.RollbackNotice, error)
}

func (a API) attachRollbackNotices(ctx context.Context, request *domain.Request) error {
	store, ok := a.Store.(requestRollbackNoticeStore)
	if !ok {
		return nil
	}
	notices, err := store.ListRollbackNotices(ctx, request.TenantID, request.ID)
	if err != nil {
		return err
	}
	request.RollbackNotices = notices
	return nil
}
