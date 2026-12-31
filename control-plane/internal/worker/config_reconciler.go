package worker

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/actor"
	"github.com/ai-hermes/vela/control-plane/internal/configassign"
	"github.com/ai-hermes/vela/control-plane/internal/configbundle"
	"github.com/ai-hermes/vela/control-plane/internal/configbundle/registry"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/ai-hermes/vela/control-plane/internal/skills"
	"github.com/ai-hermes/vela/control-plane/internal/store"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

type ConfigReconciler struct {
	Store     *store.Store
	Pusher    *registry.Pusher
	Skills    *skills.Materializer
	Logger    *slog.Logger
	Profiles  map[string]actor.Profile
	BaseStale func(context.Context, domain.Binding, store.ActorConfigAssignment) (bool, error)
	cursor    uuid.UUID
}

func (r *ConfigReconciler) Reconcile(ctx context.Context) error {
	const batch = 4
	ids, err := r.Store.ListConfigReconcileBindings(ctx, r.cursor, batch)
	if err != nil {
		return err
	}
	var workers sync.WaitGroup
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
	workers.Wait()
	if len(ids) < batch {
		r.cursor = uuid.Nil
	}
	return nil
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
	work, cancel := context.WithTimeout(ctx, 55*time.Second)
	defer cancel()
	decision, stale, err := r.evaluate(work, b, rev, assignment)
	if err != nil {
		return errors.Join(err, r.Store.SaveConfigPlan(ctx, lease, rev.Digest, decision.Desired,
			store.AssignmentRetryWait, "config plan unavailable", version))
	}
	status, reason := store.AssignmentPending, ""
	switch {
	case decision.BlockedReason != "":
		status, reason = store.AssignmentBlocked, decision.BlockedReason
	case stale || assignment.Status == store.AssignmentStale:
		status, reason = store.AssignmentStale, "base template drift"
	case !decision.SwitchNeeded:
		status = store.AssignmentReady
	}
	return r.Store.SaveConfigPlan(ctx, lease, rev.Digest, append([]string{}, decision.Desired...), status, reason, version)
}

func (r *ConfigReconciler) evaluate(ctx context.Context, b domain.Binding, rev domain.ConfigRevision, assignment store.ActorConfigAssignment) (configassign.Decision, bool, error) {
	refs, err := r.Store.ListConfigAssignmentReferences(ctx, b.ID)
	if err != nil {
		return configassign.Decision{}, false, err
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
				return preflight, false, nil
			}
			return preflight, false, err
		}
		in.RevisionBytes[ref.Digest] = size
	}
	decision, err := configassign.Compute(in, caps)
	if err != nil || assignment.BaseUID == nil || decision.BlockedReason != "" {
		return decision, false, err
	}
	stale, err := r.BaseStale(ctx, b, assignment)
	return decision, stale, err
}

func (r *ConfigReconciler) ensureLayer(ctx context.Context, b domain.Binding, ref domain.ConfigReference) (int64, error) {
	status, size, err := r.Store.ConfigLayer(ctx, b.TenantID, ref.Digest)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return 0, err
	}
	if status == "ready" && size > 0 {
		return size, nil
	}
	if status == "failed" || r.Pusher == nil {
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
	materialized, err := r.Skills.Materialize(ctx, b.TenantID, b.AgentID, config.Skills)
	if err != nil {
		return 0, err
	}
	builder := configbundle.Builder{Record: r.Store.RecordConfigBundle}
	bundle, err := builder.Build(ctx, b.TenantID, canonical, ref.Digest, materialized)
	if err != nil {
		return 0, err
	}
	if err := r.Store.SaveConfigLayerSize(ctx, b.TenantID, bundle.ContentKey, bundle.DiffID, bundle.UnpackedBytes); err != nil {
		return 0, err
	}
	if !bundle.Ready {
		lease, err := r.Store.ClaimConfigBundle(ctx, b.TenantID, bundle.ContentKey, bundle.DiffID, uuid.NewString(), time.Minute)
		if err != nil {
			return 0, err
		}
		result, err := r.Pusher.Push(ctx, bundle)
		if err != nil {
			var pushErr *registry.PushError
			return 0, errors.Join(err, r.Store.FailConfigBundle(context.WithoutCancel(ctx), lease,
				!errors.As(err, &pushErr) || pushErr.Kind != registry.PushPermanent))
		}
		if err := r.Store.MarkConfigBundleReady(ctx, lease, result.Repository, result.LayerBlobDigest, result.ManifestDigest, result.SizeBytes); err != nil {
			return 0, err
		}
	}
	return bundle.UnpackedBytes, nil
}
