//go:build integration

package integration

import (
	"context"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/ai-hermes/vela/control-plane/internal/actor"
	"github.com/ai-hermes/vela/control-plane/internal/api"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/jackc/pgx/v5"
)

// conflictProber simulates a runtime whose /capabilities.harness does not match
// the requested harnessAdapter, mirroring actor.Resolver.Probe's fail-closed
// behaviour without requiring a real Actor.
type conflictProber struct{}

func (conflictProber) Probe(_ context.Context, in domain.Registration) (domain.Binding, error) {
	requested := domain.NormalizeHarnessAdapter(in.HarnessAdapter)
	if requested != domain.HarnessAdapterPiDurable {
		return domain.Binding{}, actor.ErrHarnessConflict
	}
	return domain.Binding{ClusterID: in.ClusterID, Atespace: in.Atespace, ActorName: in.ActorName,
		ActorUID: "uid-" + in.ActorName, HarnessID: "test:" + in.Atespace + "/" + in.ActorName,
		CredentialRef: in.CredentialRef}, nil
}

func TestRegistrationHarnessAdapterDefaultAndExplicit(t *testing.T) {
	ctx, _, server := newRegistry(t)

	var explicit domain.RegisteredAgent
	call(t, server.URL, "POST", "/admin/v1/tenants/integration/agents", adminToken, map[string]any{
		"name": "openai-agent", "actorName": "openai-agent", "clusterId": "substrate",
		"atespace": "test", "credentialRef": "vela", "harnessAdapter": "openai-agents",
	}, 201, &explicit)
	if explicit.Agent.HarnessAdapter != "openai-agents" {
		t.Fatalf("explicit harnessAdapter = %q", explicit.Agent.HarnessAdapter)
	}

	var defaulted domain.RegisteredAgent
	call(t, server.URL, "POST", "/admin/v1/tenants/integration/agents", adminToken, map[string]any{
		"name": "default-agent", "actorName": "default-agent", "clusterId": "substrate",
		"atespace": "test", "credentialRef": "vela",
	}, 201, &defaulted)
	if defaulted.Agent.HarnessAdapter != "pi-durable" {
		t.Fatalf("default harnessAdapter = %q", defaulted.Agent.HarnessAdapter)
	}

	// The Agent list and GET responses carry the field too.
	var listed struct {
		Agents []domain.RegisteredAgent `json:"agents"`
	}
	call(t, server.URL, "GET", "/admin/v1/tenants/integration/agents", adminToken, nil, 200, &listed)
	byID := make(map[string]string, len(listed.Agents))
	for _, entry := range listed.Agents {
		byID[entry.Agent.ID.String()] = entry.Agent.HarnessAdapter
	}
	if byID[explicit.Agent.ID.String()] != "openai-agents" || byID[defaulted.Agent.ID.String()] != "pi-durable" {
		t.Fatalf("listed harness adapters = %v", byID)
	}
	var detail struct {
		Agent domain.Agent `json:"agent"`
	}
	call(t, server.URL, "GET", "/v1/agents/"+explicit.Agent.ID.String(), testAPIToken, nil, 200, &detail)
	if detail.Agent.HarnessAdapter != "openai-agents" {
		t.Fatalf("GET /v1 agent harnessAdapter = %q", detail.Agent.HarnessAdapter)
	}

	// The column persists and defaults to pi-durable.
	conn, err := pgx.Connect(ctx, testDatabaseURL)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(ctx)
	for id, want := range map[string]string{
		explicit.Agent.ID.String():  "openai-agents",
		defaulted.Agent.ID.String(): "pi-durable",
	} {
		var got string
		if err := conn.QueryRow(ctx, `SELECT harness_adapter FROM vela.agents WHERE id=$1`, id).Scan(&got); err != nil {
			t.Fatal(err)
		}
		if got != want {
			t.Fatalf("persisted harness_adapter for %s = %q, want %q", id, got, want)
		}
	}
}

func TestRegistrationHarnessAdapterValidation(t *testing.T) {
	_, _, server := newRegistry(t)
	for _, adapter := range []string{"Bad_Adapter", "OpenAI-Agents", "-leading", "trailing-", strings.Repeat("a", 64)} {
		var conflict struct {
			Error string `json:"error"`
		}
		call(t, server.URL, "POST", "/admin/v1/tenants/integration/agents", adminToken, map[string]any{
			"name": "bad-" + adapter, "actorName": "bad-" + adapter, "clusterId": "substrate",
			"atespace": "test", "credentialRef": "vela", "harnessAdapter": adapter,
		}, 400, &conflict)
		if conflict.Error != "invalid harnessAdapter" {
			t.Fatalf("invalid %q error = %q", adapter, conflict.Error)
		}
	}

	// Format-valid operator-defined adapter names pass the API/store checks and
	// the relaxed database constraint (profile template checks are covered by
	// the resolver unit tests).
	var custom domain.RegisteredAgent
	call(t, server.URL, "POST", "/admin/v1/tenants/integration/agents", adminToken, map[string]any{
		"name": "custom-agent", "actorName": "custom-agent", "clusterId": "substrate",
		"atespace": "test", "credentialRef": "vela", "harnessAdapter": "custom-adapter",
	}, 201, &custom)
	if custom.Agent.HarnessAdapter != "custom-adapter" {
		t.Fatalf("custom harnessAdapter = %q", custom.Agent.HarnessAdapter)
	}
}

func TestRegistrationHarnessAdapterProbeConflict(t *testing.T) {
	ctx, db, _ := newRegistry(t)
	_ = ctx
	server := httptest.NewServer(api.API{
		Store: db, Health: db, AdminToken: adminToken, Prober: conflictProber{},
		EventPollInterval: 10,
	}.Router())
	t.Cleanup(server.Close)

	var conflict struct {
		Error string `json:"error"`
	}
	// Applies to shared and dedicated Agents alike: the probe runs before the
	// binding is opened regardless of isolationPolicy.
	for _, policy := range []string{"shared", "dedicated"} {
		call(t, server.URL, "POST", "/admin/v1/tenants/integration/agents", adminToken, map[string]any{
			"name": "mismatch-" + policy, "actorName": "mismatch-" + policy,
			"clusterId": "substrate", "atespace": "test", "credentialRef": "vela",
			"isolationPolicy": policy, "harnessAdapter": "openai-agents",
		}, 409, &conflict)
		if conflict.Error != "actor harness does not match the requested harnessAdapter" {
			t.Fatalf("probe conflict error = %q", conflict.Error)
		}
	}
	// A matching request still registers.
	var result domain.RegisteredAgent
	call(t, server.URL, "POST", "/admin/v1/tenants/integration/agents", adminToken, map[string]any{
		"name": "matching", "actorName": "matching", "clusterId": "substrate",
		"atespace": "test", "credentialRef": "vela", "harnessAdapter": "pi-durable",
	}, 201, &result)
	if result.Agent.HarnessAdapter != "pi-durable" {
		t.Fatalf("matching adapter = %q", result.Agent.HarnessAdapter)
	}
	agents, err := db.ListAgents(ctx, "integration")
	if err != nil {
		t.Fatal(err)
	}
	for _, agent := range agents {
		if agent.Name == "mismatch-shared" || agent.Name == "mismatch-dedicated" {
			t.Fatalf("failed registration persisted Agent %q", agent.Name)
		}
	}
}

func TestRegistrationHarnessAdapterImmutableAfterRegistration(t *testing.T) {
	_, _, server := newRegistry(t)
	agent := register(t, server.URL, "integration", "immutable-adapter")
	path := "/admin/v1/tenants/integration/agents/" + agent.Agent.ID.String()
	var conflict struct {
		Error string `json:"error"`
	}
	call(t, server.URL, "PATCH", path, adminToken,
		map[string]any{"enabled": false, "harnessAdapter": "openai-agents"}, 409, &conflict)
	if conflict.Error != "harnessAdapter is immutable after registration" {
		t.Fatalf("immutable harnessAdapter error = %q", conflict.Error)
	}
	call(t, server.URL, "PATCH", path, adminToken,
		map[string]any{"harnessAdapter": "openai-agents"}, 409, nil)
	// The Agent is unchanged and still patchable for enabled.
	var updated struct {
		Agent domain.Agent `json:"agent"`
	}
	call(t, server.URL, "PATCH", path, adminToken, map[string]any{"enabled": false}, 200, &updated)
	if updated.Agent.HarnessAdapter != "pi-durable" {
		t.Fatalf("harnessAdapter changed by PATCH: %q", updated.Agent.HarnessAdapter)
	}
}
