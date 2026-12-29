package provision

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/ateapi"
	"github.com/ai-hermes/vela/control-plane/internal/audit"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/ai-hermes/vela/control-plane/internal/metrics"
	"github.com/ai-hermes/vela/control-plane/internal/store"
	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
)

const (
	defaultEmergencyStopMaxFailures    = 5
	defaultEmergencyStopFailureTimeout = 10 * time.Minute
)

var emergencyStopTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
	Name: "vela_emergency_stop_total",
	Help: "Total dedicated aggregate emergency stop outcomes.",
}, []string{"outcome"})

func init() {
	metrics.Default().Registry.MustRegister(emergencyStopTotal)
	emergencyStopTotal.WithLabelValues("success")
	emergencyStopTotal.WithLabelValues("failed")
}

type emergencyStopStore interface {
	ListEmergencyStops(context.Context, uuid.UUID, time.Duration, int) ([]domain.AggregateBindingRecord, error)
	ClaimEmergencyStop(context.Context, domain.AggregateBindingRecord, time.Duration, time.Duration) (*domain.EmergencyStopClaim, error)
	RecordEmergencyStopFailure(context.Context, domain.EmergencyStopClaim, string, int, time.Duration) (bool, error)
	CompleteEmergencyStop(context.Context, domain.EmergencyStopClaim) (bool, int64, error)
}

type emergencyRecoveryStore interface {
	RetryEmergencyStop(context.Context, string, uuid.UUID, string) error
	ForceResetEmergencyAggregate(context.Context, string, uuid.UUID, string) (store.EmergencyForceResetResult, error)
}

type EmergencyStops struct {
	Store          emergencyStopStore
	Provisioner    *Provisioner
	Grace          time.Duration
	Interval       time.Duration
	Batch          int
	MaxFailures    int
	FailureTimeout time.Duration
	after          uuid.UUID
}

type EmergencyRecovery struct {
	Action             string `json:"action"`
	Changed            bool   `json:"changed"`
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
	timer := time.NewTimer(0)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-timer.C:
			if err := e.Once(ctx); err != nil && ctx.Err() == nil {
				e.Provisioner.logger().Error("scan emergency Actor stops", "error", err)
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
	candidates, err := e.Store.ListEmergencyStops(ctx, e.after, e.Grace, e.Batch)
	if err != nil {
		return err
	}
	for _, record := range candidates {
		e.after = *record.ActiveBindingID
		stopped, settled, err := e.stop(ctx, record, maxFailures, failureTimeout)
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
		audit.Log(e.Provisioner.logger(), "aggregate.emergency_stop", outcome,
			"tenant_id", record.TenantID, "agent_id", record.AgentID, "aggregate_id", record.AggregateID,
			"binding_id", *record.ActiveBindingID, "affected_requests", settled, "error", audit.Error(err))
	}
	if len(candidates) < e.Batch {
		e.after = uuid.Nil
	}
	return nil
}

func (e *EmergencyStops) stop(ctx context.Context, record domain.AggregateBindingRecord, maxFailures int, failureTimeout time.Duration) (bool, int64, error) {
	lease := e.Provisioner.operationTimeout() + e.Interval
	claim, err := e.Store.ClaimEmergencyStop(ctx, record, e.Grace, lease)
	if err != nil || claim == nil {
		return false, 0, err
	}
	if err := e.Provisioner.deleteEmergencyActor(ctx, claim.Binding); err != nil {
		reached, recordErr := e.Store.RecordEmergencyStopFailure(ctx, *claim, err.Error(), maxFailures, failureTimeout)
		if recordErr != nil {
			return false, 0, fmt.Errorf("record emergency stop failure: %w (delete error: %v)", recordErr, err)
		}
		if reached {
			emergencyStopTotal.WithLabelValues("failed").Inc()
		}
		return false, 0, err
	}
	completed, settled, err := e.Store.CompleteEmergencyStop(ctx, *claim)
	if err == nil && completed {
		emergencyStopTotal.WithLabelValues("success").Inc()
	}
	return completed, settled, err
}

func emergencyStopThresholds(maxFailures int, failureTimeout time.Duration) (int, time.Duration, error) {
	if maxFailures == 0 {
		value, err := positiveEmergencyStopEnvInt("CONTROL_EMERGENCY_STOP_MAX_FAILURES", defaultEmergencyStopMaxFailures)
		if err != nil {
			return 0, 0, err
		}
		maxFailures = value
	}
	if maxFailures < 0 {
		return 0, 0, errors.New("CONTROL_EMERGENCY_STOP_MAX_FAILURES must be a positive integer")
	}
	if failureTimeout == 0 {
		value, err := positiveEmergencyStopEnvDuration("CONTROL_EMERGENCY_STOP_FAILURE_TIMEOUT", defaultEmergencyStopFailureTimeout)
		if err != nil {
			return 0, 0, err
		}
		failureTimeout = value
	}
	if failureTimeout < 0 {
		return 0, 0, errors.New("CONTROL_EMERGENCY_STOP_FAILURE_TIMEOUT must be a positive duration")
	}
	return maxFailures, failureTimeout, nil
}

func positiveEmergencyStopEnvInt(name string, fallback int) (int, error) {
	raw, ok := os.LookupEnv(name)
	if !ok || strings.TrimSpace(raw) == "" {
		return fallback, nil
	}
	value, err := strconv.Atoi(strings.TrimSpace(raw))
	if err != nil || value <= 0 {
		return 0, fmt.Errorf("%s must be a positive integer", name)
	}
	return value, nil
}

func positiveEmergencyStopEnvDuration(name string, fallback time.Duration) (time.Duration, error) {
	raw, ok := os.LookupEnv(name)
	if !ok || strings.TrimSpace(raw) == "" {
		return fallback, nil
	}
	value, err := time.ParseDuration(strings.TrimSpace(raw))
	if err != nil || value <= 0 {
		return 0, fmt.Errorf("%s must be a positive duration", name)
	}
	return value, nil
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
	if err := recoveryStore.RetryEmergencyStop(ctx, tenantID, agentID, aggregateID); err != nil {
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
		"changed", true, "affected_requests", 0)
	result.Binding = view
	result.Recovery = EmergencyRecovery{
		Action: "retry", Changed: true, AffectedRequests: 0,
		PreviousGeneration: record.Generation, Generation: view.Generation,
	}
	return result, nil
}

// ForceResetEmergencyAggregate fences off an emergency binding without
// waiting for DeleteActor. The next request provisions a new generation.
func (p *Provisioner) ForceResetEmergencyAggregate(ctx context.Context, tenantID string, agentID uuid.UUID, aggregateID, operator, reason string) (EmergencyRecoveryResult, error) {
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
	resetResult, err := recoveryStore.ForceResetEmergencyAggregate(ctx, tenantID, agentID, aggregateID)
	if err != nil {
		audit.Log(p.logger(), "aggregate.reset", audit.ResultFailure,
			"tenant_id", tenantID, "agent_id", agentID, "aggregate_id", aggregateID,
			"actor_name", record.DesiredActorName, "previous_actor_name", record.DesiredActorName,
			"generation", record.Generation, "binding_id", bindingID, "forced", true,
			"actor", operator, "reason", reason, "error", audit.Error(err))
		return result, err
	}
	view, err := p.Store.GetAggregateBindingView(ctx, tenantID, agentID, aggregateID)
	if err != nil {
		return result, err
	}
	audit.Log(p.logger(), "aggregate.reset", audit.ResultSuccess,
		"tenant_id", tenantID, "agent_id", agentID, "aggregate_id", aggregateID,
		"actor_name", resetResult.Record.DesiredActorName, "previous_actor_name", record.DesiredActorName,
		"generation", resetResult.Record.Generation, "state", view.State, "binding_id", bindingID,
		"forced", true, "actor", operator, "reason", reason, "affected_requests", resetResult.AffectedRequests)
	result.Binding = view
	result.Recovery = EmergencyRecovery{
		Action: "force_reset", Changed: true, AffectedRequests: resetResult.AffectedRequests,
		PreviousGeneration: resetResult.PreviousGeneration, Generation: view.Generation,
	}
	return result, nil
}

func (p *Provisioner) deleteEmergencyActor(ctx context.Context, binding domain.Binding) error {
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
	err = client.DeleteActorWithUID(opCtx, binding.Atespace, binding.ActorName, binding.ActorUID)
	if err == nil || errors.Is(err, ateapi.ErrNotFound) {
		return nil
	}
	// A retry may find the name occupied by a different Actor. Checking UID
	// lets the old binding settle while the replacement stays untouched.
	if current, lookupErr := client.GetActor(opCtx, binding.Atespace, binding.ActorName); errors.Is(lookupErr, ateapi.ErrNotFound) ||
		(lookupErr == nil && current.UID != "" && current.UID != binding.ActorUID) {
		return nil
	}
	return fmt.Errorf("delete emergency Actor: %w", err)
}
