package worker

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/actor"
	"github.com/ai-hermes/vela/control-plane/internal/configassign"
	"github.com/ai-hermes/vela/control-plane/internal/configbundle"
	"github.com/ai-hermes/vela/control-plane/internal/configbundle/registry"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/ai-hermes/vela/control-plane/internal/provision"
	"github.com/ai-hermes/vela/control-plane/internal/skills"
	"github.com/ai-hermes/vela/control-plane/internal/store"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

type ConfigReconciler struct {
	Store                   *store.Store
	Publisher               *registry.Publisher
	Switch                  *provision.Provisioner
	Skills                  *skills.Materializer
	Logger                  *slog.Logger
	Profiles                map[string]actor.Profile
	CheckTemplate           func(context.Context, domain.Binding) (bool, error)
	TemplateRecheckInterval time.Duration
	BaseStale               func(context.Context, domain.Binding, store.ActorConfigAssignment) (bool, error)
	cursor                  uuid.UUID
	sharedCursor            uuid.UUID

	templateMu     sync.Mutex
	templateChecks map[store.AssignmentKey]configTemplateCheck
	nextCheckSweep time.Time
}

type configTemplateCheck struct {
	gate    domain.BindingConfigGate
	epoch   int64
	expires time.Time
}

const configSwitchTakeoverAlert = 5

func (r *ConfigReconciler) Reconcile(ctx context.Context) error {
	if r.CheckTemplate == nil {
		return errors.New("config reconciler requires an Actor template check")
	}
	r.sweepTemplateChecks(time.Now())
	const batch = 4
	ids, err := r.Store.ListConfigReconcileBindings(ctx, r.cursor, batch)
	if err != nil {
		return err
	}
	var workers sync.WaitGroup
	if r.Switch != nil {
		expired, err := r.Store.ExpiredConfigSwitches(ctx, batch)
		if err != nil {
			return err
		}
		for _, id := range expired {
			workers.Add(1)
			go func() {
				defer workers.Done()
				b, err := r.Store.GetBinding(ctx, id)
				if err == nil {
					var lease store.ConfigSwitchLease
					var takeovers int
					lease, takeovers, err = r.Store.TakeOverConfigSwitch(ctx, b, uuid.NewString(), time.Minute)
					if err == nil {
						if takeovers >= configSwitchTakeoverAlert {
							r.Logger.Error("config switch takeover threshold reached", "binding_id", id,
								"fence_epoch", lease.Epoch, "takeovers", takeovers, "threshold", configSwitchTakeoverAlert)
						}
						err = r.applySwitch(ctx, b, lease)
					}
				}
				if err != nil && !errors.Is(err, pgx.ErrNoRows) {
					r.Logger.Warn("recover config switch", "binding_id", id, "error", err)
				}
			}()
		}
	}
	for _, id := range ids {
		r.cursor = id
		workers.Add(1)
		go func() {
			defer workers.Done()
			if err := r.plan(ctx, id); err != nil && !errors.Is(err, pgx.ErrNoRows) {
				r.Logger.Warn("reconcile config assignment", "binding_id", id, "error", err)
			}
		}()
	}
	if r.Switch != nil {
		r.reconcileSharedSwitches(ctx, &workers, batch)
		if r.Publisher != nil && r.Publisher.Pusher != nil {
			r.reconcileSharedPlans(ctx, &workers, batch)
		}
	}
	workers.Wait()
	if len(ids) < batch {
		r.cursor = uuid.Nil
	}
	return nil
}

func (r *ConfigReconciler) reconcileSharedSwitches(ctx context.Context, workers *sync.WaitGroup, batch int) {
	leases, err := r.Store.ClaimDrainedSharedConfigSwitches(ctx, uuid.NewString(), time.Minute, batch)
	if err != nil {
		r.Logger.Warn("scan shared config switches", "error", err)
		return
	}
	for _, lease := range leases {
		workers.Add(1)
		go func() {
			defer workers.Done()
			op, cancel := context.WithTimeout(ctx, 55*time.Second)
			defer cancel()
			if err := r.Switch.ApplySharedConfigSwitch(op, r.Store, lease); err != nil &&
				!errors.Is(err, domain.ErrAggregateStateChanged) {
				r.Logger.Warn("reconcile shared config switch", "binding_id", lease.BindingID, "fence_epoch", lease.Epoch, "error", err)
			}
		}()
	}
}

func (r *ConfigReconciler) plan(ctx context.Context, id uuid.UUID) error {
	b, err := r.Store.GetBinding(ctx, id)
	if err != nil {
		return err
	}
	version := r.Profiles[b.ClusterID].SubstrateVersion
	gate, err := r.Store.GetBindingConfigGate(ctx, id)
	if err != nil || !gate.AllowsMaterialization(version) {
		return err
	}
	epoch, err := r.Store.ConfigPlanEpoch(ctx, b)
	if err != nil {
		return err
	}
	rev, err := r.Store.GetActiveConfigRevision(ctx, b.TenantID, b.AgentID)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return err
	}
	key := store.AssignmentKey{BindingID: id, ActorUID: b.ActorUID}
	if _, err := r.Store.EnsureActorConfigAssignment(ctx, key); err != nil {
		return err
	}
	owner := uuid.NewString()
	assignment, err := r.Store.ClaimActorConfigAssignment(ctx, key, owner, time.Minute)
	if err != nil {
		return err
	}
	lease := store.AssignmentLease{AssignmentKey: key, Owner: owner, Epoch: assignment.FenceEpoch}
	defer r.Store.ReleaseActorConfigAssignment(ctx, lease)
	if assignment.Status == store.AssignmentApplying || assignment.SwitchPhase != nil {
		return nil
	}
	if assignment.Status == store.AssignmentStale && assignment.LastError != nil && strings.HasPrefix(*assignment.LastError, store.ConfigSwitchFailurePrefix) {
		return nil
	}
	mismatchStale := configMismatchStale(assignment)
	work, cancel := context.WithTimeout(ctx, 55*time.Second)
	defer cancel()
	compatible, err := r.checkTemplate(work, b, gate, epoch, time.Now())
	if err != nil {
		return errors.Join(err, r.Store.SaveConfigPlan(ctx, lease, rev.Digest, nil,
			store.AssignmentRetryWait, configPlanReason(mismatchStale, "config template inspection unavailable"), version, epoch))
	}
	if !compatible {
		return r.Store.MarkConfigTemplateIneligible(ctx, lease, gate, epoch)
	}
	decision, stale, err := r.evaluate(work, b, rev, assignment)
	if err != nil {
		return errors.Join(err, r.Store.SaveConfigPlan(ctx, lease, rev.Digest, decision.Desired,
			store.AssignmentRetryWait, configPlanReason(mismatchStale, "config plan unavailable"), version, epoch))
	}
	retrySwitch := assignment.Status == store.AssignmentRetryWait && assignment.LastError != nil &&
		strings.HasPrefix(*assignment.LastError, store.ConfigSwitchFailurePrefix)
	if retrySwitch && !decision.SwitchNeeded {
		mismatchStale = true
	}
	if (mismatchStale || retrySwitch) && decision.BlockedReason == "" {
		// A runtime 409 means the mounted set cannot be trusted. Re-plan a
		// switch with the same desired set while the old mounted set stays
		// persisted until the remount succeeds.
		decision.SwitchNeeded = true
		decision.NextMounted = append([]string{}, decision.Desired...)
	}
	status, reason := store.AssignmentPending, ""
	switch {
	case decision.BlockedReason != "":
		status, reason = store.AssignmentBlocked, decision.BlockedReason
	case stale || (assignment.Status == store.AssignmentStale && !mismatchStale):
		status, reason = store.AssignmentStale, "base template drift"
	case !decision.SwitchNeeded:
		status = store.AssignmentReady
	}
	var target store.VerifiedConfigMount
	var targetErr error
	if status == store.AssignmentPending && r.Switch != nil && r.Publisher != nil {
		target, targetErr = r.configSwitchTarget(work, b, assignment, decision.Desired)
		switch {
		case errors.Is(targetErr, configbundle.ErrCompositeCapacity):
			status, reason, targetErr = store.AssignmentBlocked, configassign.Capacity, nil
		case targetErr != nil:
			status, reason = store.AssignmentRetryWait, configPlanReason(mismatchStale, "config switch target unavailable")
		}
	}
	if status == store.AssignmentPending && mismatchStale && reason == "" {
		reason = store.ConfigMismatchReason
	}
	if err := r.Store.SaveConfigPlan(ctx, lease, rev.Digest, append([]string{}, decision.Desired...), status, reason, version, epoch); err != nil || targetErr != nil {
		return errors.Join(targetErr, err)
	}
	if target.TemplateName != "" {
		switchLease, err := r.Store.ClaimConfigSwitch(work, b, lease, epoch, time.Minute, target)
		if err != nil {
			return err
		}
		return r.applySwitch(ctx, b, switchLease)
	}
	return nil
}

func configMismatchStale(assignment store.ActorConfigAssignment) bool {
	return assignment.LastError != nil && strings.HasPrefix(*assignment.LastError, store.ConfigMismatchReason)
}

func configPlanReason(mismatchStale bool, reason string) string {
	if mismatchStale && reason != "" && !strings.HasPrefix(reason, store.ConfigMismatchReason) {
		return store.ConfigMismatchReason + ": " + reason
	}
	return reason
}

func (r *ConfigReconciler) configSwitchTarget(ctx context.Context, b domain.Binding, assignment store.ActorConfigAssignment, desired []string) (store.VerifiedConfigMount, error) {
	if r.Publisher == nil || r.Publisher.Pusher == nil {
		return store.VerifiedConfigMount{}, errors.New("config bundle publisher unavailable")
	}
	aggregate, err := r.Store.GetAggregateBinding(ctx, b.TenantID, b.AgentID, b.AggregateID)
	if err != nil {
		return store.VerifiedConfigMount{}, err
	}
	if aggregate.State == "suspended" {
		demand, err := r.Store.AggregateHasInFlight(ctx, b.TenantID, b.AgentID, b.AggregateID)
		if err != nil || !demand {
			return store.VerifiedConfigMount{}, err
		}
	}
	pricing, err := r.Publisher.MountedPricing(ctx, b.TenantID, assignment)
	if err != nil {
		return store.VerifiedConfigMount{}, err
	}
	image, err := r.Publisher.PublishComposite(ctx, b.TenantID, desired, pricing)
	if err != nil {
		return store.VerifiedConfigMount{}, err
	}
	return r.Switch.ConfigSwitchTarget(ctx, b, image)
}

func (r *ConfigReconciler) applySwitch(ctx context.Context, b domain.Binding, lease store.ConfigSwitchLease) error {
	op, cancel := context.WithTimeout(ctx, 55*time.Second)
	defer cancel()
	return r.Switch.ApplyConfigSwitch(op, r.Store, b, lease)
}

func (r *ConfigReconciler) checkTemplate(ctx context.Context, b domain.Binding, gate domain.BindingConfigGate, epoch int64, now time.Time) (bool, error) {
	if r.TemplateRecheckInterval <= 0 {
		return r.CheckTemplate(ctx, b)
	}
	key := store.AssignmentKey{BindingID: b.ID, ActorUID: b.ActorUID}
	r.templateMu.Lock()
	checked := r.templateChecks[key]
	r.templateMu.Unlock()
	if now.Before(checked.expires) && checked.epoch == epoch &&
		checked.gate.Mode == gate.Mode && checked.gate.SubstrateVersion == gate.SubstrateVersion &&
		checked.gate.MeasuredAt.Equal(gate.MeasuredAt) {
		return true, nil
	}
	compatible, err := r.CheckTemplate(ctx, b)
	if err != nil || !compatible {
		return compatible, err
	}
	r.templateMu.Lock()
	defer r.templateMu.Unlock()
	if r.templateChecks == nil {
		r.templateChecks = make(map[store.AssignmentKey]configTemplateCheck)
	}
	r.templateChecks[key] = configTemplateCheck{gate: gate, epoch: epoch, expires: now.Add(r.TemplateRecheckInterval)}
	return true, nil
}

func (r *ConfigReconciler) sweepTemplateChecks(now time.Time) {
	r.templateMu.Lock()
	defer r.templateMu.Unlock()
	if now.Before(r.nextCheckSweep) {
		return
	}
	for key, checked := range r.templateChecks {
		if !now.Before(checked.expires) {
			delete(r.templateChecks, key)
		}
	}
	r.nextCheckSweep = now.Add(r.TemplateRecheckInterval)
}

func (r *ConfigReconciler) evaluate(ctx context.Context, b domain.Binding, rev domain.ConfigRevision, assignment store.ActorConfigAssignment) (configassign.Decision, bool, error) {
	decision, err := r.computeConfigDecision(ctx, b, rev, assignment)
	if err != nil || assignment.BaseUID == nil || decision.BlockedReason != "" {
		return decision, false, err
	}
	stale, err := r.BaseStale(ctx, b, assignment)
	return decision, stale, err
}

func (r *ConfigReconciler) computeConfigDecision(ctx context.Context, b domain.Binding, rev domain.ConfigRevision, assignment store.ActorConfigAssignment) (configassign.Decision, error) {
	refs, err := r.Store.ListConfigAssignmentReferences(ctx, b.ID)
	if err != nil {
		return configassign.Decision{}, err
	}
	in := configassign.Inputs{ActiveDigest: rev.Digest, References: refs, Mounted: assignment.MountedDigests, RevisionBytes: map[string]int64{}}
	active := domain.ConfigReference{RevisionID: rev.RevisionID, Digest: rev.Digest}
	all := append(append([]domain.ConfigReference{active}, refs.RequestPins...), refs.InputReferences...)
	caps := configassign.DefaultCaps()
	preflight, _ := configassign.Compute(in, caps)
	for _, ref := range all {
		if ref.Digest == "" || in.RevisionBytes[ref.Digest] > 0 || (preflight.BlockedReason != "" && ref.Digest != rev.Digest) {
			continue
		}
		size, err := r.ensureLayer(ctx, b, ref)
		if err != nil {
			if errors.Is(err, domain.ErrSkillSizeLimit) {
				preflight.BlockedReason = configassign.Capacity
				return preflight, nil
			}
			return preflight, err
		}
		in.RevisionBytes[ref.Digest] = size
	}
	return configassign.Compute(in, caps)
}

func (r *ConfigReconciler) ensureLayer(ctx context.Context, b domain.Binding, ref domain.ConfigReference) (int64, error) {
	status, size, contentKey, manifestDigest, err := r.Store.ConfigLayer(ctx, b.TenantID, ref.Digest)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return 0, err
	}
	enforcesLicense := r.Publisher != nil && r.Publisher.EnforcesSkillLicense()
	if status == "ready" && size > 0 && !enforcesLicense {
		return size, nil
	}
	if status == "ready" && size > 0 && enforcesLicense {
		historical, err := r.Store.HasReadySkillLicenseBasis(ctx, b.TenantID, b.AgentID, ref.RevisionID, ref.Digest, contentKey, manifestDigest)
		if err != nil {
			return 0, err
		}
		if historical {
			return size, nil
		}
	}
	if status == "failed" || r.Publisher == nil {
		return 0, errors.New("config layer unavailable")
	}
	canonical, err := r.Store.ConfigRevisionBytes(ctx, b, ref)
	if err != nil {
		return 0, err
	}
	config, err := domain.DecodeAgentConfig(canonical)
	if err != nil {
		return 0, err
	}
	var authorization registry.SkillAuthorization
	if enforcesLicense {
		authorization, err = r.Publisher.AuthorizeSkills(ctx, r.Skills, b.TenantID, b.AgentID, ref, config.Skills)
		if err != nil {
			r.Store.RecordConfigBundleLicenseDenial(ctx, b.TenantID, store.ConfigBundleSkillLicenseAudit{
				AgentID: b.AgentID, Ref: ref, Decisions: authorization.AuditDecisions(),
			})
			return 0, err
		}
		if status == "ready" && size > 0 {
			if err := r.Store.RecordReadySkillLicenseBasis(ctx, b.TenantID, b.AgentID, ref.RevisionID, ref.Digest, contentKey, store.ReadySkillLicenseBasisPolicy); err != nil {
				return 0, err
			}
			return size, nil
		}
	} else if err := r.Publisher.ValidateSkills(config.Skills); err != nil {
		return 0, err
	}
	if len(config.Skills) > 0 && r.Skills == nil {
		return 0, errors.New("skill materializer unavailable")
	}
	materialized, err := r.Skills.Materialize(ctx, b.TenantID, b.AgentID, config.Skills)
	if err != nil {
		return 0, err
	}
	bundle, err := r.Publisher.PublishForReconcile(ctx, b.TenantID, canonical, ref.Digest, materialized, authorization)
	return bundle.UnpackedBytes, err
}
