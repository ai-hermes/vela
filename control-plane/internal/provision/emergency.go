package provision

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/ateapi"
	"github.com/ai-hermes/vela/control-plane/internal/audit"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/ai-hermes/vela/control-plane/internal/metrics"
	"github.com/ai-hermes/vela/control-plane/internal/store"
	"github.com/google/uuid"
)

const (
	defaultEmergencyStopMaxFailures    = 5
	defaultEmergencyStopFailureTimeout = 10 * time.Minute
	defaultEmergencyOrphanRetryBase    = time.Second
	defaultEmergencyOrphanRetryMax     = 5 * time.Minute
)

type emergencyStopStore interface {
	ListEmergencyStops(context.Context, uuid.UUID, time.Duration, int) ([]domain.AggregateBindingRecord, error)
	ClaimEmergencyStop(context.Context, domain.AggregateBindingRecord, time.Duration, time.Duration) (*domain.EmergencyStopClaim, error)
	CheckEmergencyStopLease(context.Context, domain.EmergencyStopClaim) error
	RecordEmergencyStopFailure(context.Context, domain.EmergencyStopClaim, string, int, time.Duration) (bool, error)
	CompleteEmergencyStop(context.Context, domain.EmergencyStopClaim) (bool, int64, error)
}

type emergencyOrphanStore interface {
	ClaimDueEmergencyOrphans(context.Context, string, time.Duration, int) ([]store.EmergencyOrphanClaim, error)
	CompleteEmergencyOrphan(context.Context, uuid.UUID, string) (bool, error)
	RescheduleEmergencyOrphan(context.Context, uuid.UUID, string, time.Duration, string) (bool, error)
	CountEmergencyOrphans(context.Context) (int64, error)
}

type emergencyRecoveryStore interface {
	RetryEmergencyStop(context.Context, string, uuid.UUID, string, string, string) error
	ForceResetEmergencyAggregate(context.Context, string, uuid.UUID, string, string, string) (store.EmergencyForceResetResult, error)
}

type EmergencyStops struct {
	Store           emergencyStopStore
	Provisioner     *Provisioner
	Grace           time.Duration
	Interval        time.Duration
	Batch           int
	MaxFailures     int
	FailureTimeout  time.Duration
	OrphanRetryBase time.Duration
	OrphanRetryMax  time.Duration
	after           uuid.UUID
}

type EmergencyRecovery struct {
	Action             string `json:"action"`
	ActorStopped       bool   `json:"actorStopped"`
	OrphanTracked      bool   `json:"orphanTracked"`
	AffectedRequests   int64  `json:"affectedRequests"`
	PreviousGeneration int    `json:"previousGeneration"`
	Generation         int    `json:"generation"`
}

type EmergencyRecoveryResult struct {
	Binding  domain.AggregateBinding
	Recovery EmergencyRecovery
}

func (e *EmergencyStops) Run(ctx context.Context) error {
	if _, _, err := emergencyStopThresholds(e.MaxFailures, e.FailureTimeout); err != nil {
		return err
	}
	return e.run(ctx, "scan emergency Actor stops", e.Once)
}

func (e *EmergencyStops) RunOrphans(ctx context.Context) error {
	if _, ok := e.Store.(emergencyOrphanStore); !ok {
		return nil
	}
	return e.run(ctx, "scan emergency orphan Actors", e.OnceOrphans)
}

func (e *EmergencyStops) run(ctx context.Context, message string, once func(context.Context) error) error {
	timer := time.NewTimer(0)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-timer.C:
			if err := once(ctx); err != nil && ctx.Err() == nil {
				e.Provisioner.logger().Error(message, "error", err)
			}
			timer.Reset(e.Interval)
		}
	}
}

func (e *EmergencyStops) Once(ctx context.Context) error {
	maxFailures, failureTimeout, err := emergencyStopThresholds(e.MaxFailures, e.FailureTimeout)
	if err != nil {
		return err
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}
	candidates, err := e.Store.ListEmergencyStops(ctx, e.after, e.Grace, e.Batch)
	if err != nil {
		return err
	}
	for _, record := range candidates {
		e.after = *record.ActiveBindingID
		stopped, settled, reached, err := e.stop(ctx, record, maxFailures, failureTimeout)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if !stopped && err == nil {
			continue
		}
		outcome := audit.ResultSuccess
		if err != nil {
			outcome = audit.ResultFailure
		}
		attrs := []any{
			"tenant_id", record.TenantID, "agent_id", record.AgentID, "aggregate_id", record.AggregateID,
			"binding_id", *record.ActiveBindingID, "affected_requests", settled, "error", audit.Error(err),
		}
		if reached {
			attrs = append(attrs, "state", "emergency_failed")
		}
		audit.Log(e.Provisioner.logger(), "aggregate.emergency_stop", outcome, attrs...)
	}
	if len(candidates) < e.Batch {
		e.after = uuid.Nil
	}
	return nil
}

func (e *EmergencyStops) OnceOrphans(ctx context.Context) error {
	orphans, ok := e.Store.(emergencyOrphanStore)
	if !ok {
		return nil
	}
	orphanErr := e.sweepOrphans(ctx, orphans)
	if count, countErr := orphans.CountEmergencyOrphans(ctx); countErr != nil {
		if orphanErr == nil {
			orphanErr = countErr
		}
	} else {
		metrics.SetEmergencyOrphanActors(count)
	}
	return orphanErr
}

func (e *EmergencyStops) sweepOrphans(ctx context.Context, orphans emergencyOrphanStore) error {
	lease := e.Provisioner.operationTimeout() + e.Interval
	if lease <= 0 {
		lease = time.Second
	}
	limit := e.Batch
	if limit <= 0 {
		limit = 20
	}
	for processed := 0; processed < limit; processed++ {
		claims, err := orphans.ClaimDueEmergencyOrphans(ctx, "emergency-orphan:"+uuid.NewString(), lease, 1)
		if err != nil {
			return err
		}
		if len(claims) == 0 {
			return nil
		}
		claim := claims[0]
		orphan := claim.Orphan
		binding := domain.Binding{
			ID: orphan.BindingID, TenantID: orphan.TenantID, AgentID: orphan.AgentID,
			AggregateID: orphan.AggregateID, ClusterID: orphan.ClusterID, Atespace: orphan.Atespace,
			ActorName: orphan.ActorName, ActorUID: orphan.ActorUID,
		}
		deleteErr := e.Provisioner.deleteEmergencyActor(ctx, binding, nil)
		if deleteErr == nil {
			completed, completeErr := orphans.CompleteEmergencyOrphan(ctx, orphan.BindingID, claim.Owner)
			if completeErr != nil {
				return completeErr
			}
			if completed {
				audit.Log(e.Provisioner.logger(), "aggregate.emergency_stop", audit.ResultSuccess,
					"tenant_id", orphan.TenantID, "agent_id", orphan.AgentID,
					"aggregate_id", orphan.AggregateID, "binding_id", orphan.BindingID,
					"actor_name", orphan.ActorName, "actor_uid", orphan.ActorUID,
					"cluster_id", orphan.ClusterID, "atespace", orphan.Atespace,
					"action", "orphan_cleanup", "attempt", orphan.AttemptCount+1, "error", "")
			}
			continue
		}
		attempts := orphan.AttemptCount + 1
		retryAfter := emergencyOrphanBackoff(attempts, e.OrphanRetryBase, e.OrphanRetryMax)
		rescheduled, rescheduleErr := orphans.RescheduleEmergencyOrphan(
			ctx, orphan.BindingID, claim.Owner, retryAfter, deleteErr.Error())
		if rescheduleErr != nil {
			return rescheduleErr
		}
		if rescheduled {
			audit.Log(e.Provisioner.logger(), "aggregate.emergency_stop", audit.ResultFailure,
				"tenant_id", orphan.TenantID, "agent_id", orphan.AgentID,
				"aggregate_id", orphan.AggregateID, "binding_id", orphan.BindingID,
				"actor_name", orphan.ActorName, "actor_uid", orphan.ActorUID,
				"cluster_id", orphan.ClusterID, "atespace", orphan.Atespace,
				"action", "orphan_cleanup", "attempt", attempts, "retry_after", retryAfter.String(),
				"error", audit.Error(deleteErr))
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
	}
	return nil
}

func (e *EmergencyStops) stop(ctx context.Context, record domain.AggregateBindingRecord, maxFailures int, failureTimeout time.Duration) (bool, int64, bool, error) {
	lease := e.Provisioner.operationTimeout() + e.Interval
	claim, err := e.Store.ClaimEmergencyStop(ctx, record, e.Grace, lease)
	if err != nil || claim == nil {
		return false, 0, false, err
	}
	check := func(ctx context.Context) error { return e.Store.CheckEmergencyStopLease(ctx, *claim) }
	if err := e.Provisioner.deleteEmergencyActor(ctx, claim.Binding, check); err != nil {
		reached, recordErr := e.Store.RecordEmergencyStopFailure(ctx, *claim, err.Error(), maxFailures, failureTimeout)
		if recordErr != nil {
			return false, 0, false, fmt.Errorf("record emergency stop failure: %w (delete error: %v)", recordErr, err)
		}
		if reached {
			metrics.IncEmergencyStop("failed")
		}
		return false, 0, reached, err
	}
	completed, settled, err := e.Store.CompleteEmergencyStop(ctx, *claim)
	if err == nil && completed {
		metrics.IncEmergencyStop("success")
	}
	return completed, settled, false, err
}

func emergencyStopThresholds(maxFailures int, failureTimeout time.Duration) (int, time.Duration, error) {
	if maxFailures == 0 {
		maxFailures = defaultEmergencyStopMaxFailures
	}
	if maxFailures < 0 {
		return 0, 0, errors.New("CONTROL_EMERGENCY_STOP_MAX_FAILURES must be a positive integer")
	}
	if failureTimeout == 0 {
		failureTimeout = defaultEmergencyStopFailureTimeout
	}
	if failureTimeout < 0 {
		return 0, 0, errors.New("CONTROL_EMERGENCY_STOP_FAILURE_TIMEOUT must be a positive duration")
	}
	return maxFailures, failureTimeout, nil
}

func emergencyOrphanBackoff(attempts int, base, maxDelay time.Duration) time.Duration {
	if base <= 0 {
		base = defaultEmergencyOrphanRetryBase
	}
	if maxDelay <= 0 {
		maxDelay = defaultEmergencyOrphanRetryMax
	}
	if maxDelay < base {
		maxDelay = base
	}
	if attempts < 1 {
		attempts = 1
	}
	delay := base
	for i := 1; i < attempts; i++ {
		if delay >= maxDelay || delay > maxDelay/2 {
			return maxDelay
		}
		delay *= 2
	}
	return delay
}

// RetryEmergencyStop re-arms an emergency_failed binding so the worker can
// retry the same pinned UID under a fresh lease.
func (p *Provisioner) RetryEmergencyStop(ctx context.Context, tenantID string, agentID uuid.UUID, aggregateID, operator, reason string) (EmergencyRecoveryResult, error) {
	var result EmergencyRecoveryResult
	if aggregateID == "" {
		aggregateID = "default"
	}
	record, err := p.Store.GetAggregateBinding(ctx, tenantID, agentID, aggregateID)
	if err != nil {
		return result, err
	}
	recoveryStore, ok := p.Store.(emergencyRecoveryStore)
	if !ok {
		return result, errors.New("emergency recovery is unavailable")
	}
	bindingID := uuid.Nil
	if record.ActiveBindingID != nil {
		bindingID = *record.ActiveBindingID
	}
	if err := recoveryStore.RetryEmergencyStop(ctx, tenantID, agentID, aggregateID, operator, reason); err != nil {
		audit.Log(p.logger(), "aggregate.emergency_stop", audit.ResultFailure,
			"tenant_id", tenantID, "agent_id", agentID, "aggregate_id", aggregateID,
			"binding_id", bindingID, "actor", operator, "reason", reason, "action", "retry",
			"error", audit.Error(err))
		return result, err
	}
	view, err := p.Store.GetAggregateBindingView(ctx, tenantID, agentID, aggregateID)
	if err != nil {
		return result, err
	}
	audit.Log(p.logger(), "aggregate.emergency_stop", audit.ResultSuccess,
		"tenant_id", tenantID, "agent_id", agentID, "aggregate_id", aggregateID,
		"binding_id", bindingID, "actor", operator, "reason", reason, "action", "retry",
		"affected_requests", 0)
	result.Binding = view
	result.Recovery = EmergencyRecovery{
		Action: "retry", ActorStopped: false, OrphanTracked: false, AffectedRequests: 0,
		PreviousGeneration: record.Generation, Generation: view.Generation,
	}
	return result, nil
}

// ForceResetEmergencyAggregate fences off an emergency binding without
// waiting for DeleteActor. The old binding is persisted for asynchronous
// UID-fenced cleanup while the next request provisions a new generation.
func (p *Provisioner) ForceResetEmergencyAggregate(ctx context.Context, tenantID string, agentID uuid.UUID, aggregateID, operator, reason string) (EmergencyRecoveryResult, error) {
	var result EmergencyRecoveryResult
	if aggregateID == "" {
		aggregateID = "default"
	}
	record, err := p.Store.GetAggregateBinding(ctx, tenantID, agentID, aggregateID)
	if err != nil {
		metrics.IncAggregateReset("failed")
		return result, err
	}
	recoveryStore, ok := p.Store.(emergencyRecoveryStore)
	if !ok {
		metrics.IncAggregateReset("failed")
		return result, errors.New("emergency recovery is unavailable")
	}
	bindingID := uuid.Nil
	if record.ActiveBindingID != nil {
		bindingID = *record.ActiveBindingID
	}
	previousBinding, _ := p.Store.GetBinding(ctx, bindingID)
	previousActorName := record.DesiredActorName
	if previousBinding.ID != uuid.Nil && previousBinding.ActorName != "" {
		previousActorName = previousBinding.ActorName
	}
	resetResult, err := recoveryStore.ForceResetEmergencyAggregate(ctx, tenantID, agentID, aggregateID, operator, reason)
	if err != nil {
		metrics.IncAggregateReset("failed")
		audit.Log(p.logger(), "aggregate.reset", audit.ResultFailure,
			"tenant_id", tenantID, "agent_id", agentID, "aggregate_id", aggregateID,
			"actor_name", previousActorName, "previous_actor_name", previousActorName,
			"actor_uid", previousBinding.ActorUID, "cluster_id", previousBinding.ClusterID,
			"atespace", previousBinding.Atespace, "generation", record.Generation,
			"binding_id", bindingID, "forced", true, "actor_stopped", false, "orphan_tracked", false,
			"actor", operator, "reason", reason, "error", audit.Error(err))
		return result, err
	}
	view, err := p.Store.GetAggregateBindingView(ctx, tenantID, agentID, aggregateID)
	if err != nil {
		metrics.IncAggregateReset("failed")
		return result, err
	}
	metrics.IncAggregateReset("success")
	previousBinding = resetResult.PreviousBinding
	audit.Log(p.logger(), "aggregate.reset", audit.ResultSuccess,
		"tenant_id", tenantID, "agent_id", agentID, "aggregate_id", aggregateID,
		"actor_name", resetResult.Record.DesiredActorName, "previous_actor_name", previousBinding.ActorName,
		"actor_uid", previousBinding.ActorUID, "cluster_id", previousBinding.ClusterID,
		"atespace", previousBinding.Atespace,
		"generation", resetResult.Record.Generation, "state", view.State, "binding_id", bindingID,
		"forced", true, "actor_stopped", resetResult.ActorStopped, "orphan_tracked", resetResult.OrphanTracked,
		"actor", operator, "reason", reason, "affected_requests", resetResult.AffectedRequests)
	result.Binding = view
	result.Recovery = EmergencyRecovery{
		Action: "force_reset", ActorStopped: resetResult.ActorStopped, OrphanTracked: resetResult.OrphanTracked,
		AffectedRequests:   resetResult.AffectedRequests,
		PreviousGeneration: resetResult.PreviousGeneration, Generation: view.Generation,
	}
	return result, nil
}

func (p *Provisioner) deleteEmergencyActor(ctx context.Context, binding domain.Binding, checkLease func(context.Context) error) error {
	profile, ok := p.Profiles[binding.ClusterID]
	if !ok {
		return fmt.Errorf("cluster profile %q is not configured", binding.ClusterID)
	}
	client, err := p.ateFor(profile)
	if err != nil {
		return err
	}
	opCtx, cancel := context.WithTimeout(ctx, p.operationTimeout())
	defer cancel()
	if checkLease != nil {
		if err := checkLease(opCtx); err != nil {
			return err
		}
	}
	err = client.DeleteActorWithUID(opCtx, binding.Atespace, binding.ActorName, binding.ActorUID)
	if err == nil || errors.Is(err, ateapi.ErrNotFound) {
		return nil
	}
	// A retry may find the name occupied by a different Actor. Checking UID
	// lets the old binding settle while the replacement stays untouched.
	if checkLease != nil {
		if err := checkLease(opCtx); err != nil {
			return err
		}
	}
	if current, lookupErr := client.GetActor(opCtx, binding.Atespace, binding.ActorName); errors.Is(lookupErr, ateapi.ErrNotFound) ||
		(lookupErr == nil && current.UID != "" && current.UID != binding.ActorUID) {
		return nil
	}
	return fmt.Errorf("delete emergency Actor: %w", err)
}
