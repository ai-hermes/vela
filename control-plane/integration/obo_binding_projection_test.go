//go:build integration

package integration

import (
	"context"
	"errors"
	"testing"

	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/ai-hermes/vela/control-plane/internal/store"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

func connectOboTestDB(t *testing.T, ctx context.Context) *pgx.Conn {
	t.Helper()
	conn, err := pgx.Connect(ctx, testDatabaseURL)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close(ctx) })
	return conn
}

func insertOboTestAgent(t *testing.T, ctx context.Context, conn *pgx.Conn, tenantID, name, policy string) uuid.UUID {
	t.Helper()
	agentID := uuid.New()
	if _, err := conn.Exec(ctx, `
INSERT INTO vela.agents (id, tenant_id, name, enabled, is_default, isolation_policy, harness_adapter)
VALUES ($1, $2, $3, true, false, $4, 'pi-durable')`, agentID, tenantID, name, policy); err != nil {
		t.Fatal(err)
	}
	return agentID
}

func insertOboTestBinding(t *testing.T, ctx context.Context, conn *pgx.Conn,
	tenantID string, agentID uuid.UUID, clusterID, atespace, actorName, actorUID string,
	aggregateID *string) uuid.UUID {
	t.Helper()
	bindingID := uuid.New()
	var aggregate any
	if aggregateID != nil {
		aggregate = *aggregateID
	}
	if _, err := conn.Exec(ctx, `
INSERT INTO vela.actor_bindings
  (id, tenant_id, agent_id, cluster_id, atespace, actor_name, actor_uid, harness_id, credential_ref, aggregate_id)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, 'vela', $9)`,
		bindingID, tenantID, agentID, clusterID, atespace, actorName, actorUID,
		"obo-test:"+uuid.NewString(), aggregate); err != nil {
		t.Fatal(err)
	}
	return bindingID
}

func TestOboBindingProjectionSharedAndCoordinates(t *testing.T) {
	ctx, db, _ := newRegistry(t)
	conn := connectOboTestDB(t, ctx)

	agentID := insertOboTestAgent(t, ctx, conn, "integration", "obo-shared", "shared")
	uid := uuid.NewString()
	bindingID := insertOboTestBinding(t, ctx, conn, "integration", agentID, "substrate", "test", "obo-shared-actor", uid, nil)

	got, err := db.LookupOboBinding(ctx, "substrate", "test", "obo-shared-actor", uid)
	if err != nil {
		t.Fatalf("LookupOboBinding: %v", err)
	}
	if got.TenantID != "integration" || got.AgentID != agentID || got.BindingID != bindingID || got.ActorUID != uid {
		t.Fatalf("projection = %#v", got)
	}

	for name, coords := range map[string][4]string{
		"wrong cluster":  {"other-cluster", "test", "obo-shared-actor", uid},
		"wrong atespace": {"substrate", "other", "obo-shared-actor", uid},
		"wrong name":     {"substrate", "test", "obo-other-actor", uid},
		"wrong uid":      {"substrate", "test", "obo-shared-actor", uuid.NewString()},
		"empty uid":      {"substrate", "test", "obo-shared-actor", ""},
	} {
		if _, err := db.LookupOboBinding(ctx, coords[0], coords[1], coords[2], coords[3]); !errors.Is(err, store.ErrOboBindingNotFound) {
			t.Fatalf("%s: err = %v, want ErrOboBindingNotFound", name, err)
		}
	}
}

func TestOboBindingProjectionDedicatedStatesAndStaleUID(t *testing.T) {
	ctx, db, _ := newRegistry(t)
	conn := connectOboTestDB(t, ctx)

	agentID := insertOboTestAgent(t, ctx, conn, "integration", "obo-dedicated", "dedicated")
	initialUID := uuid.NewString()
	insertOboTestBinding(t, ctx, conn, "integration", agentID, "substrate", "vela-runtime", "obo-dedicated", initialUID, nil)
	if _, err := db.LookupOboBinding(ctx, "substrate", "vela-runtime", "obo-dedicated", initialUID); !errors.Is(err, store.ErrOboBindingInactive) {
		t.Fatalf("dedicated agent-level binding: err = %v, want ErrOboBindingInactive", err)
	}

	aggregateID := "obo-agg"
	oldUID := uuid.NewString()
	oldBindingID := insertOboTestBinding(t, ctx, conn, "integration", agentID, "substrate", "vela-runtime", "obo-agg-gen1", oldUID, &aggregateID)
	newUID := uuid.NewString()
	newBindingID := insertOboTestBinding(t, ctx, conn, "integration", agentID, "substrate", "vela-runtime", "obo-agg-gen2", newUID, &aggregateID)
	if _, err := conn.Exec(ctx, `
INSERT INTO vela.aggregate_bindings
  (tenant_id, agent_id, aggregate_id, desired_actor_name, state, active_binding_id, generation)
VALUES ('integration', $1, $2, 'obo-agg-gen2', 'active', $3, 2)`,
		agentID, aggregateID, newBindingID); err != nil {
		t.Fatal(err)
	}

	got, err := db.LookupOboBinding(ctx, "substrate", "vela-runtime", "obo-agg-gen2", newUID)
	if err != nil {
		t.Fatalf("active dedicated binding: %v", err)
	}
	if got.TenantID != "integration" || got.AgentID != agentID || got.BindingID != newBindingID || got.ActorUID != newUID {
		t.Fatalf("dedicated projection = %#v", got)
	}
	if _, err := db.LookupOboBinding(ctx, "substrate", "vela-runtime", "obo-agg-gen1", oldUID); !errors.Is(err, store.ErrOboBindingInactive) {
		t.Fatalf("stale UID binding %s: err = %v, want ErrOboBindingInactive", oldBindingID, err)
	}
	if _, err := db.LookupOboBinding(ctx, "substrate", "vela-runtime", "obo-agg-gen2", oldUID); !errors.Is(err, store.ErrOboBindingNotFound) {
		t.Fatalf("mismatched name/UID: err = %v, want ErrOboBindingNotFound", err)
	}

	states := []struct {
		state   string
		allowed bool
	}{
		{"active", true},
		{"suspended", true},
		{"provisioning", false},
		{"suspending", false},
		{"deleting", false},
		{"failed", false},
		{"retired", false},
		{"config_switching", false},
		{"emergency_stopping", false},
		{"emergency_failed", false},
	}
	for _, tc := range states {
		switch tc.state {
		case "config_switching":
			_, err = conn.Exec(ctx, `
UPDATE vela.aggregate_bindings
SET state = 'config_switching', lease_owner = 'test', lease_expires_at = clock_timestamp() + interval '1 minute',
    switch_kind = 'config', switch_phase = 'claimed', suspended_at = NULL, emergency_stop_failures = 0
WHERE tenant_id = 'integration' AND agent_id = $1 AND aggregate_id = $2`, agentID, aggregateID)
		case "emergency_stopping":
			_, err = conn.Exec(ctx, `
UPDATE vela.aggregate_bindings
SET state = 'emergency_stopping', lease_owner = 'test', lease_expires_at = clock_timestamp() + interval '1 minute',
    switch_kind = NULL, switch_phase = NULL, suspended_at = NULL, emergency_stop_failures = 0
WHERE tenant_id = 'integration' AND agent_id = $1 AND aggregate_id = $2`, agentID, aggregateID)
		case "emergency_failed":
			_, err = conn.Exec(ctx, `
UPDATE vela.aggregate_bindings
SET state = 'emergency_failed', lease_owner = NULL, lease_expires_at = NULL,
    switch_kind = NULL, switch_phase = NULL, suspended_at = NULL, emergency_stop_failures = 1
WHERE tenant_id = 'integration' AND agent_id = $1 AND aggregate_id = $2`, agentID, aggregateID)
		default:
			_, err = conn.Exec(ctx, `
UPDATE vela.aggregate_bindings
SET state = $3, lease_owner = NULL, lease_expires_at = NULL,
    switch_kind = NULL, switch_phase = NULL,
    suspended_at = CASE WHEN $3 = 'suspended' THEN clock_timestamp() ELSE NULL END,
    emergency_stop_failures = 0
WHERE tenant_id = 'integration' AND agent_id = $1 AND aggregate_id = $2`, agentID, aggregateID, tc.state)
		}
		if err != nil {
			t.Fatalf("set aggregate state %s: %v", tc.state, err)
		}
		_, err = db.LookupOboBinding(ctx, "substrate", "vela-runtime", "obo-agg-gen2", newUID)
		if tc.allowed && err != nil {
			t.Fatalf("state %s: err = %v, want success", tc.state, err)
		}
		if !tc.allowed && !errors.Is(err, store.ErrOboBindingInactive) {
			t.Fatalf("state %s: err = %v, want ErrOboBindingInactive", tc.state, err)
		}
	}
}

func TestOboBindingProjectionRejectsDisabledAgentAndSuspendedScope(t *testing.T) {
	ctx, db, _ := newRegistry(t)
	conn := connectOboTestDB(t, ctx)

	agentID := insertOboTestAgent(t, ctx, conn, "integration", "obo-inactive", "shared")
	uid := uuid.NewString()
	insertOboTestBinding(t, ctx, conn, "integration", agentID, "substrate", "test", "obo-inactive-actor", uid, nil)
	coords := func() (domain.OboBinding, error) {
		return db.LookupOboBinding(ctx, "substrate", "test", "obo-inactive-actor", uid)
	}
	if _, err := coords(); err != nil {
		t.Fatalf("baseline: %v", err)
	}

	if _, err := conn.Exec(ctx, `UPDATE vela.agents SET enabled = false WHERE id = $1`, agentID); err != nil {
		t.Fatal(err)
	}
	if _, err := coords(); !errors.Is(err, store.ErrOboBindingInactive) {
		t.Fatalf("disabled agent: err = %v, want ErrOboBindingInactive", err)
	}
	if _, err := conn.Exec(ctx, `UPDATE vela.agents SET enabled = true WHERE id = $1`, agentID); err != nil {
		t.Fatal(err)
	}

	if _, err := conn.Exec(ctx, `UPDATE vela.tenants SET suspended_at = clock_timestamp() WHERE id = 'integration'`); err != nil {
		t.Fatal(err)
	}
	if _, err := coords(); !errors.Is(err, store.ErrOboBindingInactive) {
		t.Fatalf("suspended tenant: err = %v, want ErrOboBindingInactive", err)
	}
	if _, err := conn.Exec(ctx, `UPDATE vela.tenants SET suspended_at = NULL WHERE id = 'integration'`); err != nil {
		t.Fatal(err)
	}

	if _, err := conn.Exec(ctx, `UPDATE vela.global_kill_switch SET suspended_at = clock_timestamp()`); err != nil {
		t.Fatal(err)
	}
	if _, err := coords(); !errors.Is(err, store.ErrOboBindingInactive) {
		t.Fatalf("suspended global kill switch: err = %v, want ErrOboBindingInactive", err)
	}
	if _, err := conn.Exec(ctx, `UPDATE vela.global_kill_switch SET suspended_at = NULL`); err != nil {
		t.Fatal(err)
	}

	if _, err := coords(); err != nil {
		t.Fatalf("restored binding: %v", err)
	}
}

func TestOboBindingProjectionRejectsSharedMultiOwnerMapping(t *testing.T) {
	ctx, db, _ := newRegistry(t)
	conn := connectOboTestDB(t, ctx)
	if err := db.CreateTenant(ctx, "obo-other"); err != nil {
		t.Fatal(err)
	}

	firstAgent := insertOboTestAgent(t, ctx, conn, "integration", "obo-shared-first", "shared")
	uid := uuid.NewString()
	insertOboTestBinding(t, ctx, conn, "integration", firstAgent, "substrate", "test", "obo-shared-owner", uid, nil)

	// Simulate a historical duplicate that predates the physical Actor UID
	// uniqueness constraint: the same UID is mapped to a second tenant/Agent.
	if _, err := conn.Exec(ctx, `ALTER TABLE vela.actor_bindings DROP CONSTRAINT actor_bindings_cluster_id_actor_uid_key`); err != nil {
		t.Fatal(err)
	}
	secondAgent := insertOboTestAgent(t, ctx, conn, "obo-other", "obo-shared-second", "shared")
	insertOboTestBinding(t, ctx, conn, "obo-other", secondAgent, "substrate", "test", "obo-shared-owner", uid, nil)

	if _, err := db.LookupOboBinding(ctx, "substrate", "test", "obo-shared-owner", uid); !errors.Is(err, store.ErrOboBindingAmbiguous) {
		t.Fatalf("duplicate shared ownership: err = %v, want ErrOboBindingAmbiguous", err)
	}
}
