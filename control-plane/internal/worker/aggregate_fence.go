package worker

import (
	"context"
	"errors"
	"fmt"

	"github.com/ai-hermes/vela/control-plane/internal/actor"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/google/uuid"
)

// ErrAggregateSuspending means the dedicated aggregate is inside the suspend
// fence (state=suspending). Callers must not call the runtime; wait for the
// suspend attempt to finish or its lease to be reclaimed.
var ErrAggregateSuspending = errors.New("dedicated aggregate is suspending")

// IsAggregateDeferred reports a temporary fence that should preserve retry attempts.
func IsAggregateDeferred(err error) bool {
	return errors.Is(err, ErrAggregateSuspending) || errors.Is(err, domain.ErrAggregateConfigSwitching)
}

// AggregateFenceStore is the aggregate_bindings touch/inspect surface used
// before runtime calls. Shared Agents (empty AggregateID) never touch it.
type AggregateFenceStore interface {
	TouchAggregateActivity(ctx context.Context, tenantID string, agentID uuid.UUID, aggregateID string, bindingID uuid.UUID) (bool, error)
	GetAggregateBinding(ctx context.Context, tenantID string, agentID uuid.UUID, aggregateID string) (domain.AggregateBindingRecord, error)
}

// fenceDedicatedAggregate enforces the suspend fence before a runtime call.
// Active aggregates are touched and proceed; suspended aggregates are resumed
// (unless allowResume is false) and then proceed; suspending aggregates return
// ErrAggregateSuspending so the caller backs off without calling the runtime.
func fenceDedicatedAggregate(ctx context.Context, store BindingGetter, resumer DedicatedResumer,
	request domain.Request, binding domain.Binding, allowResume bool) error {
	if binding.AggregateID == "" {
		return nil
	}
	fenceStore, ok := store.(AggregateFenceStore)
	if !ok {
		if allowResume && resumer != nil {
			return resumer.ResumeAggregate(ctx, request.TenantID, request.AgentID, binding.AggregateID)
		}
		return nil
	}
	touched, err := fenceStore.TouchAggregateActivity(ctx, request.TenantID, request.AgentID, binding.AggregateID, binding.ID)
	if err != nil {
		return fmt.Errorf("touch aggregate activity: %w", err)
	}
	if touched {
		return nil
	}
	record, err := fenceStore.GetAggregateBinding(ctx, request.TenantID, request.AgentID, binding.AggregateID)
	if err != nil {
		return fmt.Errorf("load aggregate state after fence: %w", err)
	}
	if record.ActiveBindingID == nil || *record.ActiveBindingID != binding.ID {
		return fmt.Errorf("%w: aggregate binding changed", actor.ErrInputUnavailable)
	}
	switch record.State {
	case "active":
		return fmt.Errorf("%w: aggregate activity changed concurrently", ErrAggregateSuspending)
	case "suspended":
		if !allowResume {
			return fmt.Errorf("%w: %w: actor aggregate is suspended", actor.ErrInputUnavailable, ErrAggregateSuspending)
		}
		if resumer == nil {
			return errors.New("dedicated aggregate resume is unavailable")
		}
		if err := resumer.ResumeAggregate(ctx, request.TenantID, request.AgentID, binding.AggregateID); err != nil {
			return fmt.Errorf("resume dedicated actor: %w", err)
		}
		return nil
	case "config_switching":
		if !allowResume {
			return fmt.Errorf("%w: %w", actor.ErrInputUnavailable, domain.ErrAggregateConfigSwitching)
		}
		return domain.ErrAggregateConfigSwitching
	case "suspending":
		if !allowResume {
			return fmt.Errorf("%w: %w: actor aggregate is suspending", actor.ErrInputUnavailable, ErrAggregateSuspending)
		}
		return fmt.Errorf("%w: %s", ErrAggregateSuspending, binding.AggregateID)
	default:
		return fmt.Errorf("%w: actor aggregate is %s", actor.ErrInputUnavailable, record.State)
	}
}

func touchAggregateAfterSuccess(ctx context.Context, store BindingGetter, request domain.Request, binding domain.Binding) error {
	if binding.AggregateID == "" {
		return nil
	}
	fenceStore, ok := store.(AggregateFenceStore)
	if !ok {
		return nil
	}
	if _, err := fenceStore.TouchAggregateActivity(ctx, request.TenantID, request.AgentID, binding.AggregateID, binding.ID); err != nil {
		return fmt.Errorf("touch aggregate after success: %w", err)
	}
	return nil
}
