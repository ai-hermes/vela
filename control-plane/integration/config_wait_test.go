//go:build integration

package integration

import (
	"context"
	"errors"
	"log/slog"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/actor"
	"github.com/ai-hermes/vela/control-plane/internal/ateapi"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/ai-hermes/vela/control-plane/internal/provision"
	"github.com/ai-hermes/vela/control-plane/internal/store"
	"github.com/ai-hermes/vela/control-plane/internal/worker"
	"github.com/google/uuid"
)

func TestConfigMismatchStalePreservesMountedSetAndReplansRemount(t *testing.T) {
	ctx, db, conn := setupNotifyTest(t)
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	agentID, err := db.DefaultAgent(ctx, "integration")
	check(err)
	rev, err := db.CreateConfigRevision(ctx, "integration", agentID, "mismatch", []byte(`{}`), "test", false)
	check(err)
	_, err = db.ActivateConfigRevision(ctx, "integration", agentID, rev.RevisionID, "test", nil)
	check(err)
	const actorName, actorUID = "config-mismatch", "config-mismatch-uid"
	insertDedicatedBinding(t, ctx, conn, agentID, actorName, actorUID, "active")
	var bindingID uuid.UUID
	check(conn.QueryRow(ctx, `SELECT id FROM vela.actor_bindings WHERE actor_uid = $1`, actorUID).Scan(&bindingID))
	binding, err := db.GetBinding(ctx, bindingID)
	check(err)
	gate := domain.BindingConfigGate{Mode: "verify", SubstrateVersion: domain.ConfigImageVolumeVersion, MeasuredAt: time.Now()}
	check(db.ObserveBindingConfigGate(ctx, binding, gate))
	_, err = conn.Exec(ctx, `INSERT INTO vela.config_bundles
(tenant_id, config_digest, schema_version, content_key, layer_diff_id, status, unpacked_bytes, unpacked_diff_id)
VALUES ('integration', $1, 1, 'key', 'layer', 'ready', 20, 'layer')`, rev.Digest)
	check(err)
	oldMounted := []string{"sha256:" + "0000000000000000000000000000000000000000000000000000000000000001", rev.Digest}
	composite := "sha256:" + "0000000000000000000000000000000000000000000000000000000000000002"
	_, err = conn.Exec(ctx, `INSERT INTO vela.actor_config_assignments
(binding_id, actor_uid, status, mounted_digests, composite_digest, base_uid, base_version, last_error)
VALUES ($1, $2, 'ready', $3, $4, 'base', '1', 'previous')`, bindingID, actorUID, oldMounted, composite)
	check(err)
	updated, err := db.MarkConfigAssignmentStale(ctx, bindingID, actorUID, store.ConfigMismatchReason)
	check(err)
	if !updated {
		t.Fatal("assignment was not marked stale")
	}
	assignment, err := db.EnsureActorConfigAssignment(ctx, store.AssignmentKey{BindingID: bindingID, ActorUID: actorUID})
	check(err)
	if assignment.Status != store.AssignmentStale || assignment.LastError == nil ||
		*assignment.LastError != store.ConfigMismatchReason || !slices.Equal(assignment.MountedDigests, oldMounted) ||
		assignment.CompositeDigest == nil || *assignment.CompositeDigest != composite {
		t.Fatalf("stale assignment = %+v", assignment)
	}
	planner := worker.ConfigReconciler{
		Store: db, Logger: slog.Default(),
		Profiles:      map[string]actor.Profile{"substrate": {SubstrateVersion: domain.ConfigImageVolumeVersion}},
		CheckTemplate: func(context.Context, domain.Binding) (bool, error) { return true, nil },
		BaseStale:     func(context.Context, domain.Binding, store.ActorConfigAssignment) (bool, error) { return false, nil },
	}
	check(planner.Reconcile(ctx))
	assignment, err = db.EnsureActorConfigAssignment(ctx, store.AssignmentKey{BindingID: bindingID, ActorUID: actorUID})
	check(err)
	if assignment.Status != store.AssignmentPending || !slices.Equal(assignment.MountedDigests, oldMounted) ||
		!slices.Equal(assignment.DesiredDigests, []string{rev.Digest}) {
		t.Fatalf("replanned assignment = %+v", assignment)
	}
	permanent := store.ConfigSwitchFailurePrefix + "permanent"
	_, err = conn.Exec(ctx, `UPDATE vela.actor_config_assignments
SET status = 'stale', last_error = $3, attempts = 4 WHERE binding_id = $1 AND actor_uid = $2`,
		bindingID, actorUID, permanent)
	check(err)
	updated, err = db.MarkConfigAssignmentStale(ctx, bindingID, actorUID, store.ConfigMismatchReason)
	check(err)
	assignment, err = db.EnsureActorConfigAssignment(ctx, store.AssignmentKey{BindingID: bindingID, ActorUID: actorUID})
	check(err)
	if updated || assignment.Status != store.AssignmentStale || assignment.LastError == nil ||
		*assignment.LastError != permanent || assignment.Attempts != 4 {
		t.Fatalf("permanent switch failure was overwritten: updated=%t assignment=%+v", updated, assignment)
	}
	retryAt := time.Now().Add(time.Minute)
	_, err = conn.Exec(ctx, `UPDATE vela.actor_config_assignments
SET status = 'retry_wait', retry_at = $3, attempts = 3, last_error = $4 WHERE binding_id = $1 AND actor_uid = $2`,
		bindingID, actorUID, retryAt, store.ConfigMismatchReason)
	check(err)
	updated, err = db.MarkConfigAssignmentStale(ctx, bindingID, actorUID, store.ConfigMismatchReason)
	check(err)
	assignment, err = db.EnsureActorConfigAssignment(ctx, store.AssignmentKey{BindingID: bindingID, ActorUID: actorUID})
	check(err)
	if updated || assignment.Status != store.AssignmentRetryWait || assignment.RetryAt == nil ||
		!assignment.RetryAt.After(time.Now()) || assignment.Attempts != 3 {
		t.Fatalf("retry_wait backoff was reset: updated=%t assignment=%+v", updated, assignment)
	}
}

func TestConfigWaitSettlementRequiresConfirmedNonAdmission(t *testing.T) {
	ctx, db, conn := setupNotifyTest(t)
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	agentID, err := db.DefaultAgent(ctx, "integration")
	check(err)
	const actorName, actorUID = "q12-guard", "q12-guard-uid"
	insertDedicatedBinding(t, ctx, conn, agentID, actorName, actorUID, "active")
	var bindingID uuid.UUID
	check(conn.QueryRow(ctx, `SELECT id FROM vela.actor_bindings WHERE actor_uid = $1`, actorUID).Scan(&bindingID))
	request, _, err := db.CreateRequestWithBinding(ctx, "integration", agentID, bindingID, "q12-guard", "mem-"+actorName, "hello")
	check(err)
	settle := func() error {
		return db.SettleRequest(ctx, domain.SettleRequestInput{
			ID: request.ID, Status: "failed", OnlyQueued: true, OnlyUnadmitted: true,
			Result:    []byte(`{"status":"actor_failed","reason":"config_revision_unavailable"}`),
			LastError: "config revision unavailable",
		})
	}
	_, err = conn.Exec(ctx, `INSERT INTO vela.dispatch_claims (request_id, binding_id, owner, fence_epoch, expires_at)
VALUES ($1, $2, $3, 0, clock_timestamp() + interval '1 minute')`, request.ID, bindingID, uuid.New())
	check(err)
	if err := settle(); !errors.Is(err, store.ErrDispatchOutcomeUnknown) {
		t.Fatalf("settle with dispatch claim = %v, want ErrDispatchOutcomeUnknown", err)
	}
	_, err = conn.Exec(ctx, `DELETE FROM vela.dispatch_claims WHERE request_id = $1`, request.ID)
	check(err)
	_, err = conn.Exec(ctx, `UPDATE vela.agent_requests SET dedicated_dispatch_started = true WHERE id = $1`, request.ID)
	check(err)
	if err := settle(); !errors.Is(err, store.ErrDispatchOutcomeUnknown) {
		t.Fatalf("settle with possible Submit = %v, want ErrDispatchOutcomeUnknown", err)
	}
	_, err = conn.Exec(ctx, `UPDATE vela.agent_requests SET dedicated_dispatch_started = false WHERE id = $1`, request.ID)
	check(err)
	check(settle())
	current, err := db.GetRequestByID(ctx, request.ID)
	check(err)
	if current.Status != "failed" || current.LastError == nil || *current.LastError != "config revision unavailable" {
		t.Fatalf("settled request = %+v", current)
	}
}

func TestConfigMismatchRemountWithMountedDesiredForcesCycle(t *testing.T) {
	env := newPhase2Env(t, 0)
	ctx := env.ctx
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	agent := env.registerDedicated(t, "mismatch-remount")
	env.createRequest(t, agent, "wake", "agg")
	record := env.aggregateRecord(t, agent.Agent.ID, "agg")
	b, err := env.db.GetBinding(ctx, *record.ActiveBindingID)
	must(err)
	version := domain.ConfigImageVolumeVersion
	profile := env.profiles[b.ClusterID]
	profile.SubstrateVersion = version
	env.profiles[b.ClusterID] = profile
	gate := domain.BindingConfigGate{Mode: "verify", SubstrateVersion: version, MeasuredAt: time.Now()}
	must(env.db.ObserveBindingConfigGate(ctx, b, gate))
	rev, err := env.db.CreateConfigRevision(ctx, b.TenantID, b.AgentID, "remount", []byte(`{}`), "test", false)
	must(err)
	_, err = env.db.ActivateConfigRevision(ctx, b.TenantID, b.AgentID, rev.RevisionID, "test", nil)
	must(err)
	key := store.AssignmentKey{BindingID: b.ID, ActorUID: b.ActorUID}
	_, err = env.db.EnsureActorConfigAssignment(ctx, key)
	must(err)
	a, err := env.db.ClaimActorConfigAssignment(ctx, key, "owner", time.Minute)
	must(err)
	plan := store.AssignmentLease{AssignmentKey: key, Owner: "owner", Epoch: a.FenceEpoch}
	epoch, err := env.db.ConfigPlanEpoch(ctx, b)
	must(err)
	env.exec(t, "UPDATE vela.actor_config_assignments SET mounted_digests=ARRAY[$2::text] WHERE binding_id=$1", b.ID, rev.Digest)
	must(env.db.SaveConfigPlan(ctx, plan, rev.Digest, []string{rev.Digest}, store.AssignmentPending, store.ConfigMismatchReason, version, epoch))
	base := profile.ActorTemplate
	fake := &configExitATE{AteAPI: env.ate}
	image := "registry.example/vela/config-bundles@sha256:" + strings.Repeat("a", 64)
	template, meta, err := provision.ResolveConfigTemplate(ctx, fake, b.Atespace, base, "runtime", image, true)
	must(err)
	fake.actor = ateapi.Actor{UID: b.ActorUID, State: "ACTOR_STATE_RUNNING", TemplateAtespace: b.Atespace, TemplateName: template}
	lease, err := env.db.ClaimConfigSwitch(ctx, b, plan, epoch, time.Minute, store.VerifiedConfigMount{
		TemplateName: template, BaseTemplate: base, BaseUID: meta.GetUid(), BaseVersion: meta.GetVersion(),
	})
	must(err)
	must(env.db.SetConfigDrainPhase(ctx, lease, "preparing"))
	must(env.db.SetConfigDrainPhase(ctx, lease, "prepared"))
	p := env.provisioner
	p.Ate = fake
	b.ConfigGate = gate
	probe := &configExitProbe{binding: b}
	p.Prober = probe
	must(p.ApplyConfigSwitch(ctx, env.db, b, lease))
	if fake.updates != 0 || fake.resumes != 1 || probe.calls != 1 {
		t.Fatalf("remount cycle updates=%d resumes=%d probes=%d, want 0/1/1", fake.updates, fake.resumes, probe.calls)
	}
	assignment, err := env.db.EnsureActorConfigAssignment(ctx, key)
	must(err)
	if assignment.Status != store.AssignmentReady || assignment.LastError != nil ||
		!slices.Equal(assignment.MountedDigests, []string{rev.Digest}) {
		t.Fatalf("remount assignment = %+v", assignment)
	}
	if got := env.aggregateRecord(t, b.AgentID, b.AggregateID); got.State != "active" {
		t.Fatalf("remount aggregate state = %s", got.State)
	}
}
