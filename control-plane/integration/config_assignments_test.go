//go:build integration

package integration

import (
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/store"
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
}
