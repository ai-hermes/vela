//go:build integration

package integration

import (
	"context"
	"errors"
	"log/slog"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/actor"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/ai-hermes/vela/control-plane/internal/store"
	"github.com/ai-hermes/vela/control-plane/internal/worker"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

func TestActorConfigAssignmentLeaseAndTransitions(t *testing.T) {
	ctx, db, conn := setupNotifyTest(t)
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	check(db.CheckSchema(ctx))
	agentID, err := db.DefaultAgent(ctx, "integration")
	check(err)
	key := store.AssignmentKey{ActorUID: "config-actor-uid"}
	insertDedicatedBinding(t, ctx, conn, agentID, "config-actor", key.ActorUID, "active")
	check(conn.QueryRow(ctx, `SELECT id FROM vela.actor_bindings WHERE actor_uid = $1`, key.ActorUID).Scan(&key.BindingID))
	for _, uid := range []string{key.ActorUID, key.ActorUID, "replacement-uid"} {
		row, err := db.EnsureActorConfigAssignment(ctx, store.AssignmentKey{BindingID: key.BindingID, ActorUID: uid})
		check(err)
		if row.Status != store.AssignmentPending || row.ActorUID != uid {
			t.Fatalf("unexpected initial assignment %+v", row)
		}
	}
	var count int
	check(conn.QueryRow(ctx, `SELECT count(*) FROM vela.actor_config_assignments WHERE binding_id = $1`, key.BindingID).Scan(&count))
	if count != 2 {
		t.Fatalf("found %d assignments for two distinct keys", count)
	}

	first, err := db.ClaimActorConfigAssignment(ctx, key, "worker", time.Minute)
	check(err)
	if _, err := db.ClaimActorConfigAssignment(ctx, key, "other", time.Minute); !errors.Is(err, pgx.ErrNoRows) {
		t.Fatalf("contending claim error = %v", err)
	}
	old := store.AssignmentLease{AssignmentKey: key, Owner: "worker", Epoch: first.FenceEpoch}
	assertWritten := func(want bool, write func() (bool, error)) {
		t.Helper()
		ok, err := write()
		if ok != want || err != nil {
			t.Fatalf("assignment write = %t, %v, want %t, nil", ok, err, want)
		}
	}
	assertWritten(true, func() (bool, error) { return db.RenewActorConfigAssignment(ctx, old, time.Minute) })
	_, err = conn.Exec(ctx, `UPDATE vela.actor_config_assignments SET lease_expires_at = clock_timestamp() - interval '1 second'
		WHERE binding_id = $1 AND actor_uid = $2`, key.BindingID, key.ActorUID)
	check(err)
	assertWritten(false, func() (bool, error) { return db.RenewActorConfigAssignment(ctx, old, time.Minute) })
	second, err := db.ClaimActorConfigAssignment(ctx, key, old.Owner, time.Minute)
	check(err)
	lease := store.AssignmentLease{AssignmentKey: key, Owner: old.Owner, Epoch: second.FenceEpoch}
	assertWritten(false, func() (bool, error) { return db.ReleaseActorConfigAssignment(ctx, old) })
	transition := func(from, to store.AssignmentStatus, update store.AssignmentUpdate) (bool, error) {
		return db.TransitionActorConfigAssignment(ctx, lease, from, to, update)
	}
	composite := "bundle-a-b"
	mounted := store.AssignmentUpdate{MountedDigests: []string{"b", "a", "b"}, CompositeDigest: &composite}
	assertWritten(false, func() (bool, error) {
		return transition(store.AssignmentApplying, store.AssignmentReady, mounted)
	})
	if ok, err := transition(store.AssignmentPending, store.AssignmentReady, mounted); ok || !errors.Is(err, store.ErrAssignmentTransition) {
		t.Fatalf("pending to ready = %t, %v", ok, err)
	}
	assertWritten(true, func() (bool, error) {
		return transition(store.AssignmentPending, store.AssignmentApplying, store.AssignmentUpdate{})
	})
	assertWritten(true, func() (bool, error) { return transition(store.AssignmentApplying, store.AssignmentReady, mounted) })
	reason, target := "capacity", "c"
	assertWritten(true, func() (bool, error) {
		return transition(store.AssignmentReady, store.AssignmentBlocked, store.AssignmentUpdate{BlockedReason: &reason, TargetDigest: &target})
	})
	row, err := db.EnsureActorConfigAssignment(ctx, key)
	check(err)
	if row.Status != store.AssignmentBlocked || row.BlockedReason == nil || *row.BlockedReason != reason ||
		row.TargetDigest == nil || *row.TargetDigest != target || row.CompositeDigest == nil || *row.CompositeDigest != composite ||
		!slices.Equal(row.MountedDigests, []string{"a", "b"}) {
		t.Fatalf("unexpected blocked assignment %+v", row)
	}
	assertWritten(true, func() (bool, error) { return db.ReleaseActorConfigAssignment(ctx, lease) })
	if _, err := db.ClaimActorConfigAssignment(ctx, store.AssignmentKey{BindingID: uuid.New(), ActorUID: "unknown"}, "worker", time.Minute); !errors.Is(err, pgx.ErrNoRows) {
		t.Fatalf("unknown assignment claim error = %v", err)
	}

	rev, err := db.CreateConfigRevision(ctx, "integration", agentID, "r1", []byte(`{}`), "test", false)
	check(err)
	_, err = db.ActivateConfigRevision(ctx, "integration", agentID, rev.RevisionID, "test", nil)
	check(err)
	const fork = "v1.2.0-imgvol.1"
	id := key.BindingID
	_, err = conn.Exec(ctx, `UPDATE vela.aggregate_bindings SET state = 'suspended', config_fence_epoch = 1 WHERE active_binding_id = $1`, id)
	check(err)
	b, err := db.GetBinding(ctx, id)
	check(err)
	planner := worker.ConfigReconciler{Store: db, Logger: slog.Default(), Profiles: map[string]actor.Profile{"substrate": {SubstrateVersion: fork}},
		CheckTemplate: func(context.Context, domain.Binding) (bool, error) { return true, nil },
		BaseStale: func(_ context.Context, b domain.Binding, _ store.ActorConfigAssignment) (bool, error) {
			if b.ActorUID == "failing" {
				return false, errors.New("base template unavailable")
			}
			return true, nil
		}}
	for _, tc := range []struct{ mode, version string }{{"verify", "v1.1.0"}, {"", fork}, {"false", fork}, {"echo", fork}, {"verify", fork}} {
		check(db.ObserveBindingConfigGate(ctx, b, domain.BindingConfigGate{Mode: tc.mode, SubstrateVersion: tc.version, MeasuredAt: time.Now()}))
		gate, err := db.GetBindingConfigGate(ctx, id)
		check(err)
		if gate.Mode != tc.mode || gate.AllowsMaterialization(fork) != (tc.mode == "verify" && tc.version == fork) {
			t.Fatalf("unexpected persisted gate: %+v", gate)
		}
	}
	held, err := db.ClaimActorConfigAssignment(ctx, key, "planner", time.Minute)
	check(err)
	planLease := store.AssignmentLease{AssignmentKey: key, Owner: "planner", Epoch: held.FenceEpoch}
	if err := db.SaveConfigPlan(ctx, planLease, rev.Digest, []string{rev.Digest}, store.AssignmentPending, "", fork, 0); !errors.Is(err, pgx.ErrNoRows) {
		t.Fatalf("plan save with stale aggregate epoch: %v", err)
	}
	assertWritten(true, func() (bool, error) { return db.ReleaseActorConfigAssignment(ctx, planLease) })
	_, err = conn.Exec(ctx, `INSERT INTO vela.config_bundles
(tenant_id, config_digest, schema_version, content_key, layer_diff_id, status, unpacked_bytes, unpacked_diff_id)
VALUES ('integration', $1, 1, 'key', 'layer', 'ready', 20, 'layer')`, rev.Digest)
	check(err)
	insertDedicatedBinding(t, ctx, conn, agentID, "failing", "failing", "suspended")
	_, err = conn.Exec(ctx, `WITH measured AS (
    INSERT INTO vela.binding_config_gates SELECT id, 'verify', $1, clock_timestamp() FROM vela.actor_bindings WHERE actor_uid = 'failing'
    RETURNING binding_id
) INSERT INTO vela.actor_config_assignments (binding_id, actor_uid, base_uid) SELECT binding_id, 'failing', 'base' FROM measured`, fork)
	check(err)
	routes := &configTestResolver{}
	runCtx, stop := context.WithCancel(ctx)
	finished := make(chan error, 1)
	go func() {
		finished <- (&worker.Reconciler{Store: db, Resolver: routes, Config: &planner, Interval: time.Millisecond, Logger: slog.Default()}).Run(runCtx)
	}()
	defer func() {
		stop()
		check(<-finished)
		if calls := routes.calls.Load(); calls != 0 {
			t.Errorf("Actor access attempts = %d, want 0", calls)
		}
	}()
	expectedMounted := []string{"a", "b"}
	for _, want := range []store.AssignmentStatus{store.AssignmentPending, store.AssignmentReady, store.AssignmentStale, store.AssignmentBlocked} {
		eventually(t, 5*time.Second, func() bool {
			row, err := db.EnsureActorConfigAssignment(ctx, key)
			check(err)
			return row.Status == want && slices.Equal(row.DesiredDigests, []string{rev.Digest}) && slices.Equal(row.MountedDigests, expectedMounted)
		})
		switch want {
		case store.AssignmentPending:
			eventually(t, 5*time.Second, func() bool {
				var failed bool
				check(conn.QueryRow(ctx, `SELECT attempts > 0 FROM vela.actor_config_assignments WHERE actor_uid = 'failing'`).Scan(&failed))
				return failed
			})
			expectedMounted = []string{"a", rev.Digest}
			_, err = conn.Exec(ctx, `UPDATE vela.actor_config_assignments SET mounted_digests = $2 WHERE binding_id = $1`, id, expectedMounted)
		case store.AssignmentReady:
			_, err = conn.Exec(ctx, `UPDATE vela.actor_config_assignments SET base_uid = 'base' WHERE binding_id = $1`, id)
		case store.AssignmentStale:
			_, err = conn.Exec(ctx, `UPDATE vela.config_bundles SET unpacked_bytes = 80 * 1024 * 1024`)
		}
		check(err)
	}
}

type configTestResolver struct{ calls atomic.Int32 }

func (r *configTestResolver) Resolve(context.Context, domain.Request) (actor.Runtime, error) {
	r.calls.Add(1)
	return completedActor{}, nil
}
