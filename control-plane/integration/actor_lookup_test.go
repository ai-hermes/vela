//go:build integration

package integration

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

// lookupGet performs an admin actor-binding lookup and returns the raw status
// code and response body.
func lookupGet(t *testing.T, base, token, query string) (int, []byte) {
	t.Helper()
	req, err := http.NewRequest(http.MethodGet, base+"/admin/v1/actor-bindings/lookup?"+query, nil)
	if err != nil {
		t.Fatal(err)
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	body, err := io.ReadAll(res.Body)
	if err != nil {
		t.Fatal(err)
	}
	return res.StatusCode, body
}

// insertSharedBinding inserts a shared agent + binding directly with a real
// UUID uid (the fake prober only produces non-UUID uids, and actor bindings
// are immutable so an existing row cannot be updated).
func insertSharedBinding(t *testing.T, ctx context.Context, name string) (uuid.UUID, string) {
	t.Helper()
	conn, err := pgx.Connect(ctx, testDatabaseURL)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(ctx)
	agentID := uuid.New()
	bindingID := uuid.New()
	uid := uuid.NewString()
	if _, err := conn.Exec(ctx, `
INSERT INTO vela.agents (id, tenant_id, name, enabled, is_default, isolation_policy, harness_adapter)
VALUES ($1, 'integration', $2, true, false, 'shared', 'pi-durable')`, agentID, name); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.Exec(ctx, `
INSERT INTO vela.actor_bindings
  (id, tenant_id, agent_id, cluster_id, atespace, actor_name, actor_uid, harness_id, credential_ref)
VALUES ($1, 'integration', $2, 'substrate', 'test', $3, $4, 'test:test/' || $3, 'vela')`,
		bindingID, agentID, name, uid); err != nil {
		t.Fatal(err)
	}
	return agentID, uid
}

func TestActorBindingLookupAdminSharedAndDedicated(t *testing.T) {
	ctx, _, server := newRegistry(t)
	conn, err := pgx.Connect(ctx, testDatabaseURL)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(ctx)

	// Shared binding.
	sharedAgentID, sharedUID := insertSharedBinding(t, ctx, "lookup-shared")
	status, body := lookupGet(t, server.URL, adminToken,
		"atespace=test&name=lookup-shared&uid="+sharedUID)
	if status != http.StatusOK {
		t.Fatalf("shared lookup status=%d body=%s", status, body)
	}
	var sharedResult domain.ActorBindingLookup
	if err := json.Unmarshal(body, &sharedResult); err != nil {
		t.Fatal(err)
	}
	if sharedResult.TenantID != "integration" || sharedResult.AgentID != sharedAgentID ||
		sharedResult.Isolation != "shared" {
		t.Fatalf("shared lookup result = %#v", sharedResult)
	}
	if sharedResult.AggregateID != "" || sharedResult.Generation != 0 {
		t.Fatalf("shared lookup exposed aggregate identity: %s", body)
	}

	// Dedicated binding inserted directly (the full lazy provisioning pipeline
	// is covered elsewhere).
	dedicated := registerAgentWithPolicy(t, server.URL, "integration", "lookup-dedicated", "dedicated")
	bindingID := uuid.New()
	dedicatedUID := uuid.NewString()
	if _, err := conn.Exec(ctx, `
INSERT INTO vela.actor_bindings
  (id, tenant_id, agent_id, cluster_id, atespace, actor_name, actor_uid, harness_id, credential_ref, aggregate_id)
VALUES ($1, 'integration', $2, 'substrate', 'vela-runtime', 'agg-abc123', $3, 'test:vela-runtime/agg-abc123', 'vela', 'mem-1')`,
		bindingID, dedicated.Agent.ID, dedicatedUID); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.Exec(ctx, `
INSERT INTO vela.aggregate_bindings
  (tenant_id, agent_id, aggregate_id, desired_actor_name, state, active_binding_id, generation)
VALUES ('integration', $1, 'mem-1', 'agg-abc123', 'active', $2, 3)`,
		dedicated.Agent.ID, bindingID); err != nil {
		t.Fatal(err)
	}

	status, body = lookupGet(t, server.URL, adminToken,
		"atespace=vela-runtime&name=agg-abc123&uid="+dedicatedUID)
	if status != http.StatusOK {
		t.Fatalf("dedicated lookup status=%d body=%s", status, body)
	}
	var dedicatedResult domain.ActorBindingLookup
	if err := json.Unmarshal(body, &dedicatedResult); err != nil {
		t.Fatal(err)
	}
	if dedicatedResult.TenantID != "integration" || dedicatedResult.AgentID != dedicated.Agent.ID ||
		dedicatedResult.Isolation != "dedicated" || dedicatedResult.AggregateID != "mem-1" ||
		dedicatedResult.Generation != 3 {
		t.Fatalf("dedicated lookup result = %#v", dedicatedResult)
	}

	// A minimal response: no credential/harness/cluster details may leak.
	for _, secret := range []string{"credentialRef", "credential_ref", "harnessId", "clusterId", "harness_id", "cluster_id"} {
		if strings.Contains(string(body), secret) {
			t.Fatalf("lookup leaked %q: %s", secret, body)
		}
	}
}

// insertDedicatedBinding inserts a dedicated actor binding plus its aggregate
// binding row in the given state, mirroring the dedicated row inserted by
// TestActorBindingLookupAdminSharedAndDedicated but with a controllable state.
func insertDedicatedBinding(t *testing.T, ctx context.Context, conn *pgx.Conn, agentID uuid.UUID, name, uid, state string) {
	t.Helper()
	bindingID := uuid.New()
	aggregateID := "mem-" + name
	if _, err := conn.Exec(ctx, `
INSERT INTO vela.actor_bindings
  (id, tenant_id, agent_id, cluster_id, atespace, actor_name, actor_uid, harness_id, credential_ref, aggregate_id)
VALUES ($1, 'integration', $2, 'substrate', 'vela-runtime', $3, $4, 'test:vela-runtime/' || $3, 'vela', $5)`,
		bindingID, agentID, name, uid, aggregateID); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.Exec(ctx, `
INSERT INTO vela.aggregate_bindings
  (tenant_id, agent_id, aggregate_id, desired_actor_name, state, active_binding_id, generation)
VALUES ('integration', $1, $2, $3, $4, $5, 3)`,
		agentID, aggregateID, name, state, bindingID); err != nil {
		t.Fatal(err)
	}
}

func TestActorBindingLookupRetiredDeletedAndDisabled(t *testing.T) {
	ctx, _, server := newRegistry(t)
	conn, err := pgx.Connect(ctx, testDatabaseURL)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(ctx)

	// A dedicated aggregate that was retired keeps active_binding_id after
	// RetireAggregateBindingAfterDelete; the lookup must not resolve it.
	dedicated := registerAgentWithPolicy(t, server.URL, "integration", "lookup-retired", "dedicated")
	retiredUID := uuid.NewString()
	insertDedicatedBinding(t, ctx, conn, dedicated.Agent.ID, "agg-retired", retiredUID, "retired")
	if status, body := lookupGet(t, server.URL, adminToken,
		"atespace=vela-runtime&name=agg-retired&uid="+retiredUID); status != http.StatusNotFound {
		t.Fatalf("retired aggregate lookup status=%d body=%s; want 404", status, body)
	}

	// A dedicated aggregate mid-delete must also resolve to no binding.
	deletingUID := uuid.NewString()
	insertDedicatedBinding(t, ctx, conn, dedicated.Agent.ID, "agg-deleting", deletingUID, "deleting")
	if status, body := lookupGet(t, server.URL, adminToken,
		"atespace=vela-runtime&name=agg-deleting&uid="+deletingUID); status != http.StatusNotFound {
		t.Fatalf("deleting aggregate lookup status=%d body=%s; want 404", status, body)
	}

	// A disabled agent fails closed too (no live identity).
	disabledAgentID, disabledUID := insertSharedBinding(t, ctx, "lookup-disabled")
	if _, err := conn.Exec(ctx, `UPDATE vela.agents SET enabled = false WHERE id = $1`, disabledAgentID); err != nil {
		t.Fatal(err)
	}
	if status, body := lookupGet(t, server.URL, adminToken,
		"atespace=test&name=lookup-disabled&uid="+disabledUID); status != http.StatusNotFound {
		t.Fatalf("disabled agent lookup status=%d body=%s; want 404", status, body)
	}
}

func TestActorBindingLookupAdminErrors(t *testing.T) {
	ctx, _, server := newRegistry(t)
	_, sharedUID := insertSharedBinding(t, ctx, "lookup-errors")

	// uid mismatch (or no binding) → 404.
	if status, body := lookupGet(t, server.URL, adminToken,
		"atespace=test&name=lookup-errors&uid="+uuid.NewString()); status != http.StatusNotFound {
		t.Fatalf("uid mismatch status=%d body=%s", status, body)
	}
	// Unknown actor → 404.
	if status, body := lookupGet(t, server.URL, adminToken,
		"atespace=test&name=missing-actor&uid="+uuid.NewString()); status != http.StatusNotFound {
		t.Fatalf("unknown actor status=%d body=%s", status, body)
	}

	for name, query := range map[string]string{
		"missing atespace": "name=lookup-errors&uid=" + sharedUID,
		"missing name":     "atespace=test&uid=" + sharedUID,
		"missing uid":      "atespace=test&name=lookup-errors",
		"invalid uid":      "atespace=test&name=lookup-errors&uid=not-a-uuid",
		"invalid atespace": "atespace=Bad_Space&name=lookup-errors&uid=" + sharedUID,
	} {
		if status, body := lookupGet(t, server.URL, adminToken, query); status != http.StatusBadRequest {
			t.Fatalf("%s status=%d body=%s", name, status, body)
		}
	}

	// Non-admin credentials (and no credentials) must be rejected.
	for name, token := range map[string]string{
		"tenant token": testAPIToken,
		"no token":     "",
		"wrong admin":  "not-the-admin-token",
	} {
		if status, body := lookupGet(t, server.URL, token,
			"atespace=test&name=lookup-errors&uid="+sharedUID); status != http.StatusUnauthorized {
			t.Fatalf("%s status=%d body=%q", name, status, body)
		}
	}
}
