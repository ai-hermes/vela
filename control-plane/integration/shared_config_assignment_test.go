//go:build integration

package integration

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"slices"
	"testing"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/api"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/ai-hermes/vela/control-plane/internal/store"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

func TestSharedConfigAssignmentOptInAndFence(t *testing.T) {
	ctx, db, conn := setupNotifyTest(t)
	server := httptest.NewServer(api.API{Store: db, Prober: fakeProber{}, AdminToken: adminToken}.Router())
	defer server.Close()
	const path = "/admin/v1/tenants/integration/agents"
	register := func(name string, optIn bool) store.AssignmentKey {
		t.Helper()
		var registered domain.RegisteredAgent
		call(t, server.URL, http.MethodPost, path, adminToken, domain.Registration{
			Name: name, ClusterID: "substrate", Atespace: "vela-runtime", ActorName: name,
			CredentialRef: "vela", ConfigSwitchOptIn: optIn,
		}, http.StatusCreated, &registered)
		return store.AssignmentKey{BindingID: registered.Binding.ID, ActorUID: registered.Binding.ActorUID}
	}
	call(t, server.URL, http.MethodPost, path, adminToken, domain.Registration{
		Name: "dedicated", IsolationPolicy: "dedicated", ConfigSwitchOptIn: true,
	}, http.StatusBadRequest, nil)
	echo := register("shared-echo", false)
	if _, err := db.EnsureActorConfigAssignment(ctx, echo); !errors.Is(err, pgx.ErrNoRows) {
		t.Fatalf("ensure non-opted-in shared assignment: %v", err)
	}
	if _, err := db.ClaimActorConfigAssignment(ctx, echo, "worker", time.Minute); !errors.Is(err, pgx.ErrNoRows) {
		t.Fatalf("claim non-opted-in shared assignment: %v", err)
	}

	key := register("shared-config", true)
	read := func(status store.AssignmentStatus, fenced bool) store.ActorConfigAssignment {
		t.Helper()
		row, err := db.EnsureActorConfigAssignment(ctx, key)
		if err != nil || row.Status != status || (row.SwitchPhase != nil) != fenced {
			t.Fatalf("assignment = %+v, %v, want %s, fenced=%t", row, err, status, fenced)
		}
		return row
	}
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	write := func(want bool, from, to store.AssignmentStatus, lease store.AssignmentLease, update store.AssignmentUpdate) {
		t.Helper()
		ok, err := db.TransitionActorConfigAssignment(ctx, lease, from, to, update)
		if ok != want || err != nil {
			t.Fatalf("transition %s -> %s = %t, %v, want %t, nil", from, to, ok, err, want)
		}
	}

	read(store.AssignmentPending, false)
	claimed, err := db.ClaimActorConfigAssignment(ctx, key, "worker", time.Minute)
	check(err)
	lease := store.AssignmentLease{AssignmentKey: key, Owner: "worker", Epoch: claimed.FenceEpoch}
	read(store.AssignmentPending, false)
	binding, err := db.GetBinding(ctx, key.BindingID)
	check(err)
	_, err = conn.Exec(ctx, `INSERT INTO vela.binding_config_gates (binding_id, mode, substrate_version, measured_at)
VALUES ($1, 'verify', $2, clock_timestamp())`, key.BindingID, domain.ConfigImageVolumeVersion)
	check(err)
	write(false, store.AssignmentPending, store.AssignmentApplying, lease, store.AssignmentUpdate{})
	rev, err := db.CreateConfigRevision(ctx, binding.TenantID, binding.AgentID, "r1", []byte(`{}`), "test", false)
	check(err)
	_, err = db.ActivateConfigRevision(ctx, binding.TenantID, binding.AgentID, rev.RevisionID, "test", nil)
	check(err)
	_, err = conn.Exec(ctx, `UPDATE vela.binding_config_gates SET mode = 'echo' WHERE binding_id = $1`, key.BindingID)
	check(err)
	write(false, store.AssignmentPending, store.AssignmentApplying, lease, store.AssignmentUpdate{})
	_, err = conn.Exec(ctx, `UPDATE vela.binding_config_gates SET mode = 'verify' WHERE binding_id = $1`, key.BindingID)
	check(err)

	request, _, err := db.CreateRequest(ctx, binding.TenantID, binding.AgentID, "shared-claim", "default", "hello")
	check(err)
	_, err = conn.Exec(ctx, `INSERT INTO vela.dispatch_claims (request_id, binding_id, owner, fence_epoch, expires_at)
VALUES ($1, $2, $3, -1, clock_timestamp() + interval '1 minute')`, request.ID, key.BindingID, uuid.New())
	check(err)
	write(true, store.AssignmentPending, store.AssignmentApplying, lease, store.AssignmentUpdate{})
	read(store.AssignmentApplying, true)
	_, err = conn.Exec(ctx, `UPDATE vela.actor_config_assignments SET lease_expires_at = clock_timestamp()
WHERE binding_id = $1`, key.BindingID)
	check(err)
	read(store.AssignmentApplying, true)
	takeover, err := db.ClaimActorConfigAssignment(ctx, key, "recovery", time.Minute)
	check(err)
	current := store.AssignmentLease{AssignmentKey: key, Owner: "recovery", Epoch: takeover.FenceEpoch}
	if current.Epoch <= lease.Epoch {
		t.Fatalf("takeover epoch = %d, original epoch = %d", current.Epoch, lease.Epoch)
	}
	mounted := store.AssignmentUpdate{MountedDigests: []string{rev.Digest}}
	write(false, store.AssignmentApplying, store.AssignmentReady, current, mounted)
	_, err = conn.Exec(ctx, `DELETE FROM vela.dispatch_claims WHERE request_id = $1`, request.ID)
	check(err)
	write(false, store.AssignmentApplying, store.AssignmentReady, lease, mounted)
	write(true, store.AssignmentApplying, store.AssignmentReady, current, mounted)
	if row := read(store.AssignmentReady, false); !slices.Equal(row.MountedDigests, mounted.MountedDigests) {
		t.Fatalf("mounted digests = %v, want %v", row.MountedDigests, mounted.MountedDigests)
	}
}
