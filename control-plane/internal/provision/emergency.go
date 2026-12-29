package provision

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/ateapi"
	"github.com/ai-hermes/vela/control-plane/internal/audit"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/google/uuid"
)

type emergencyStopStore interface {
	ListEmergencyStops(context.Context, uuid.UUID, time.Duration, int) ([]domain.AggregateBindingRecord, error)
	ClaimEmergencyStop(context.Context, domain.AggregateBindingRecord, time.Duration, time.Duration) (*domain.EmergencyStopClaim, error)
	CompleteEmergencyStop(context.Context, domain.EmergencyStopClaim) (bool, int64, error)
}

type EmergencyStops struct {
	Store       emergencyStopStore
	Provisioner *Provisioner
	Grace       time.Duration
	Interval    time.Duration
	Batch       int
	after       uuid.UUID
}

func (e *EmergencyStops) Run(ctx context.Context) error {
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
	candidates, err := e.Store.ListEmergencyStops(ctx, e.after, e.Grace, e.Batch)
	if err != nil {
		return err
	}
	for _, record := range candidates {
		e.after = *record.ActiveBindingID
		stopped, settled, err := e.stop(ctx, record)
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

func (e *EmergencyStops) stop(ctx context.Context, record domain.AggregateBindingRecord) (bool, int64, error) {
	lease := e.Provisioner.operationTimeout() + e.Interval
	claim, err := e.Store.ClaimEmergencyStop(ctx, record, e.Grace, lease)
	if err != nil || claim == nil {
		return false, 0, err
	}
	if err := e.Provisioner.deleteEmergencyActor(ctx, claim.Binding); err != nil {
		return false, 0, err
	}
	return e.Store.CompleteEmergencyStop(ctx, *claim)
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
