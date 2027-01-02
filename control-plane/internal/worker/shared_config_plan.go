package worker

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/configassign"
	"github.com/ai-hermes/vela/control-plane/internal/configbundle"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/ai-hermes/vela/control-plane/internal/provision"
	"github.com/ai-hermes/vela/control-plane/internal/store"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

func (r *ConfigReconciler) reconcileSharedPlans(ctx context.Context, workers *sync.WaitGroup, batch int) {
	ids, err := r.Store.ListSharedConfigPlanBindings(ctx, r.sharedCursor, batch)
	if err != nil {
		r.Logger.Warn("scan shared config plans", "error", err)
		return
	}
	for _, id := range ids {
		r.sharedCursor = id
		workers.Add(1)
		go func() {
			defer workers.Done()
			if err := r.planSharedConfig(ctx, id); err != nil &&
				!errors.Is(err, pgx.ErrNoRows) && !errors.Is(err, domain.ErrAggregateStateChanged) {
				r.Logger.Warn("plan shared config switch", "binding_id", id, "error", err)
			}
		}()
	}
	if len(ids) < batch {
		r.sharedCursor = uuid.Nil
	}
}

func (r *ConfigReconciler) planSharedConfig(ctx context.Context, id uuid.UUID) error {
	b, err := r.Store.GetBinding(ctx, id)
	if err != nil {
		return err
	}
	version := r.Profiles[b.ClusterID].SubstrateVersion
	if b.AggregateID != "" || version != domain.ConfigImageVolumeVersion {
		return nil
	}
	key := store.AssignmentKey{BindingID: id, ActorUID: b.ActorUID}
	owner := uuid.NewString()
	a, err := r.Store.ClaimActorConfigAssignment(ctx, key, owner, time.Minute)
	if err != nil {
		return err
	}
	lease := store.AssignmentLease{AssignmentKey: key, Owner: owner, Epoch: a.FenceEpoch}
	defer r.Store.ReleaseActorConfigAssignment(ctx, lease)
	if a.Status == store.AssignmentApplying || a.SwitchPhase != nil {
		return nil
	}
	rev, err := r.Store.GetActiveConfigRevision(ctx, b.TenantID, b.AgentID)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return err
	}
	work, cancel := context.WithTimeout(ctx, 55*time.Second)
	defer cancel()
	source, err := r.Switch.ProbeSharedConfig(work, b)
	save := func(desired []string, status store.AssignmentStatus, reason string) error {
		return r.Store.SaveSharedConfigPlan(ctx, lease, source.Gate, rev.Digest, desired, status, reason)
	}
	if err != nil {
		return errors.Join(err, save(nil, store.AssignmentRetryWait, "shared config eligibility probe unavailable"))
	}
	gate := source.Gate
	if source.Suspended && source.Template != nil {
		gate, err = r.Store.GetBindingConfigGate(work, b.ID)
		if err != nil {
			return err
		}
		// An echo observation cannot establish suspended eligibility.
		if !gate.AllowsMaterialization(version) {
			return nil
		}
	}
	if gate.MeasuredAt.IsZero() {
		return nil
	}
	if !gate.AllowsMaterialization(version) {
		return save(nil, store.AssignmentBlocked, store.SharedConfigIneligible)
	}
	if rev.Digest == "" {
		return save([]string{}, store.AssignmentReady, "")
	}
	decision, err := r.computeConfigDecision(work, b, rev, a)
	if err != nil {
		return errors.Join(err, save(decision.Desired, store.AssignmentRetryWait, "shared config plan unavailable"))
	}
	if decision.BlockedReason != "" {
		return save(decision.Desired, store.AssignmentBlocked, decision.BlockedReason)
	}
	if !decision.SwitchNeeded {
		if configMismatchStale(a) {
			return save(decision.Desired, store.AssignmentStale, *a.LastError)
		}
		return save(decision.Desired, store.AssignmentReady, "")
	}
	if source.Suspended {
		demand, err := r.Store.SharedConfigQueuedWakeDemand(work, key, false)
		if err != nil {
			return err
		}
		if !demand {
			return save(decision.Desired, store.AssignmentPending, "")
		}
	}
	pricing, err := r.Publisher.MountedPricing(work, b.TenantID, a)
	if err != nil {
		return errors.Join(err, save(decision.Desired, store.AssignmentRetryWait, "shared config pricing unavailable"))
	}
	image, err := r.Publisher.PublishComposite(work, b.TenantID, decision.Desired, pricing)
	if errors.Is(err, configbundle.ErrCompositeCapacity) {
		return save(decision.Desired, store.AssignmentBlocked, configassign.Capacity)
	}
	if err != nil {
		return errors.Join(err, save(decision.Desired, store.AssignmentRetryWait, "shared config composite unavailable"))
	}
	target, err := r.Switch.SharedConfigSwitchTarget(work, b, a, source.Template, image, decision.Desired)
	if errors.Is(err, provision.ErrSharedConfigBaseDrift) {
		return save(decision.Desired, store.AssignmentStale, err.Error())
	}
	if err != nil {
		return errors.Join(err, save(decision.Desired, store.AssignmentRetryWait, "shared config switch target unavailable"))
	}
	if err := save(decision.Desired, store.AssignmentPending, ""); err != nil {
		return err
	}
	switchLease, err := r.Store.ClaimSharedConfigSwitch(work, b, lease, time.Minute, rev.Digest, target, source.Suspended)
	if err != nil {
		return err
	}
	// The switch reconciler claims the fenced work once dispatch drains.
	_, err = r.Store.ReleaseActorConfigAssignment(ctx, switchLease)
	return err
}
