package worker

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/actor"
	"github.com/ai-hermes/vela/control-plane/internal/store"
	"github.com/jackc/pgx/v5"
)

func (r *Reconciler) replayDispatch(ctx context.Context) error {
	s, ok := r.Store.(*store.Store)
	if !ok {
		return nil
	}
	work, cancel := context.WithTimeout(ctx, dispatchClaimTTL-time.Second)
	defer cancel()
	claim, err := s.ClaimDispatchReplay(work, dispatchClaimTTL)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	request, err := s.GetRequestByID(work, claim.RequestID)
	if err != nil {
		return err
	}
	config, err := s.GetRequestConfigPin(work, request.ID)
	if err != nil {
		return err
	}
	runtime, err := r.Resolver.Resolve(work, request)
	if err != nil {
		return err
	}
	observer, ok := runtime.(interface{ ReadyWithoutWake(context.Context) error })
	if !ok {
		return errors.New("dispatch replay requires non-waking readiness")
	}
	if err := observer.ReadyWithoutWake(work); err != nil {
		return err
	}
	if valid, err := s.DispatchClaimCurrent(work, claim); !valid || err != nil {
		return err
	}
	result, err := runtime.Submit(work, actor.SubmitRequest{
		RequestID: request.RequestID, Prompt: request.Prompt, AggregateID: request.AggregateID,
		TenantID: request.TenantID, AgentID: request.AgentID, Config: config,
		Model: submissionModel(work, runtime, request),
	})
	if err != nil {
		return fmt.Errorf("replay pinned Submit: %w", err)
	}
	_, err = s.UpdateClaimedDispatch(work, claim, result.SubmissionID)
	return err
}
