package api

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/ai-hermes/vela/control-plane/internal/actor"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/google/uuid"
)

type adapterRegistrationStore struct {
	RequestStore
	registrations int
	last          domain.Registration
}

func (s *adapterRegistrationStore) RegisterAgent(_ context.Context, tenantID string, input domain.Registration, binding domain.Binding) (domain.RegisteredAgent, error) {
	s.registrations++
	s.last = input
	return domain.RegisteredAgent{
		Agent: domain.Agent{
			ID: uuid.New(), TenantID: tenantID, Name: input.Name, Enabled: true,
			IsolationPolicy: input.IsolationPolicy, HarnessAdapter: input.HarnessAdapter,
		},
		Binding: binding,
	}, nil
}

type probeFunc func(context.Context, domain.Registration) (domain.Binding, error)

func (f probeFunc) Probe(ctx context.Context, input domain.Registration) (domain.Binding, error) {
	return f(ctx, input)
}

func TestRegisterAgentAdapterValidationAndMapping(t *testing.T) {
	const adminToken = "admin-token-0123456789abcdef0123456789"
	store := &adapterRegistrationStore{}
	probeCalls := 0
	prober := probeFunc(func(_ context.Context, input domain.Registration) (domain.Binding, error) {
		probeCalls++
		if input.HarnessAdapter == "custom-adapter" {
			return domain.Binding{
				ClusterID: input.ClusterID, Atespace: input.Atespace, ActorName: input.ActorName,
				ActorUID: "uid-1", HarnessID: "harness-1", CredentialRef: input.CredentialRef,
			}, nil
		}
		return domain.Binding{}, actor.ErrRoute
	})
	server := httptest.NewServer(API{Store: store, AdminToken: adminToken, Prober: prober}.Router())
	defer server.Close()
	post := func(adapter string) (int, string) {
		t.Helper()
		payload, err := json.Marshal(map[string]any{
			"name": "agent-a", "clusterId": "substrate", "atespace": "test",
			"actorName": "agent-a-actor", "credentialRef": "vela", "harnessAdapter": adapter,
		})
		if err != nil {
			t.Fatal(err)
		}
		req, err := http.NewRequest(http.MethodPost, server.URL+"/admin/v1/tenants/acme/agents", bytes.NewReader(payload))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Authorization", "Bearer "+adminToken)
		req.Header.Set("Content-Type", "application/json")
		res, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer res.Body.Close()
		var body bytes.Buffer
		_, _ = body.ReadFrom(res.Body)
		return res.StatusCode, body.String()
	}

	if status, body := post("Bad_Adapter"); status != http.StatusBadRequest || body != `{"error":"invalid harnessAdapter"}` {
		t.Fatalf("invalid format status=%d body=%s", status, body)
	}
	if probeCalls != 0 || store.registrations != 0 {
		t.Fatal("invalid adapter reached probe or store")
	}
	if status, _ := post("custom-adapter"); status != http.StatusCreated {
		t.Fatalf("configured custom adapter status=%d, want 201", status)
	}
	if probeCalls != 1 || store.registrations != 1 || store.last.HarnessAdapter != "custom-adapter" {
		t.Fatalf("custom adapter not registered: probeCalls=%d registrations=%d adapter=%q",
			probeCalls, store.registrations, store.last.HarnessAdapter)
	}
	// A resolver Probe failure for an unconfigured adapter maps to a 4xx and
	// never reaches RegisterAgent.
	if status, _ := post("unconfigured-adapter"); status < 400 || status >= 500 {
		t.Fatalf("unconfigured adapter status=%d, want 4xx", status)
	}
	if store.registrations != 1 {
		t.Fatal("unconfigured adapter created an agent")
	}
}
