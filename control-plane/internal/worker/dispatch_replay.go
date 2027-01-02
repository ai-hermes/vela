package worker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/actor"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/ai-hermes/vela/control-plane/internal/store"
	"github.com/jackc/pgx/v5"
)

func (r *Reconciler) replayConfigMismatch(ctx context.Context, s *store.Store,
	claim store.DispatchClaim, request domain.Request) error {
	if released, err := s.ReleaseRejectedDispatch(ctx, claim); err != nil {
		return fmt.Errorf("release config mismatch replay claim: %w", err)
	} else if !released {
		return errors.New("config mismatch replay claim is no longer current")
	}
	binding, err := s.GetBinding(ctx, request.BindingID)
	if err != nil {
		return err
	}
	if _, err := s.MarkConfigAssignmentStale(ctx, binding.ID, binding.ActorUID, store.ConfigMismatchReason); err != nil {
		return err
	}
	now := time.Now()
	if !request.CreatedAt.IsZero() && !now.Before(request.CreatedAt.Add(10*time.Minute)) {
		return s.SettleRequest(ctx, domain.SettleRequestInput{
			ID: request.ID, Status: "failed", OnlyQueued: true, OnlyUnadmitted: true,
			Result:    json.RawMessage(`{"status":"actor_failed","reason":"config_revision_unavailable"}`),
			LastError: "config revision unavailable",
		})
	}
	next := now.Add(defaultRetryBase)
	if !request.CreatedAt.IsZero() {
		if deadline := request.CreatedAt.Add(defaultConfigWait); next.After(deadline) {
			next = deadline
		}
	}
	_, err = s.DeferDispatch(ctx, request, next)
	return err
}

func (r *Reconciler) replayModelRejected(ctx context.Context, s *store.Store,
	claim store.DispatchClaim, request domain.Request, reason, lastError string) error {
	if released, err := s.ReleaseRejectedDispatch(ctx, claim); err != nil {
		return fmt.Errorf("release rejected model replay claim: %w", err)
	} else if !released {
		return errors.New("rejected model replay claim is no longer current")
	}
	result, err := json.Marshal(struct {
		Status string `json:"status"`
		Reason string `json:"reason"`
	}{Status: "actor_failed", Reason: reason})
	if err != nil {
		return err
	}
	if err := s.SettleRequest(ctx, domain.SettleRequestInput{
		ID: request.ID, Status: "failed", OnlyQueued: true, OnlyUnadmitted: true,
		Result: result, LastError: lastError,
	}); err != nil {
		return fmt.Errorf("settle rejected model replay: %w", err)
	}
	return nil
}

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
	model, modelErr := resolveSubmissionModel(work, runtime, request)
	if modelErr != nil {
		if errors.Is(modelErr, errModelSelectionUnsupported) {
			// ClaimDispatchReplay only selects claims whose possible Submit already
			// started. The earlier request may therefore have been accepted before
			// this capability disappeared; keep the claim recoverable instead of
			// releasing it and failing terminally, and never resend without model.
			return fmt.Errorf("replay fixed model is ambiguous without model selection capability: %w", modelErr)
		}
		return fmt.Errorf("probe model selection capability during replay: %w", modelErr)
	}
	result, err := runtime.Submit(work, actor.SubmitRequest{
		RequestID: request.RequestID, Prompt: request.Prompt, AggregateID: request.AggregateID,
		TenantID: request.TenantID, AgentID: request.AgentID, Config: config,
		Model: model,
	})
	if err != nil {
		switch {
		case errors.Is(err, actor.ErrConfigMismatch):
			return r.replayConfigMismatch(work, s, claim, request)
		case errors.Is(err, actor.ErrModelNotAvailable):
			return r.replayModelRejected(work, s, claim, request, "model_not_available", "model not available")
		case errors.Is(err, actor.ErrInvalidModel):
			return r.replayModelRejected(work, s, claim, request, "invalid_model", "invalid model")
		default:
			return fmt.Errorf("replay pinned Submit: %w", err)
		}
	}
	updated, err := s.UpdateClaimedDispatch(work, claim, result.SubmissionID)
	if updated && err == nil {
		r.Canceler.cancelAfterAdmission(ctx, request.ID)
	}
	return err
}
