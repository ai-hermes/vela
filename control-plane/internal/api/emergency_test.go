package api

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/ai-hermes/vela/control-plane/internal/provision"
	"github.com/ai-hermes/vela/control-plane/internal/store"
	"github.com/google/uuid"
)

type emergencyRecoveryProvisionerStub struct {
	retryResult provision.EmergencyRecoveryResult
	retryErr    error
	forceResult provision.EmergencyRecoveryResult
	forceErr    error
	action      string
	reason      string
}

func (s *emergencyRecoveryProvisionerStub) EnsureAggregateBinding(context.Context, string, uuid.UUID, string) (uuid.UUID, error) {
	return uuid.Nil, nil
}

func (s *emergencyRecoveryProvisionerStub) RetireAggregate(context.Context, string, uuid.UUID, string) (domain.AggregateBinding, error) {
	return domain.AggregateBinding{}, nil
}

func (s *emergencyRecoveryProvisionerStub) ResetAggregate(context.Context, string, uuid.UUID, string) (domain.AggregateBinding, error) {
	return domain.AggregateBinding{}, nil
}

func (s *emergencyRecoveryProvisionerStub) SuspendAggregate(context.Context, string, uuid.UUID, string) error {
	return nil
}

func (s *emergencyRecoveryProvisionerStub) ResumeAggregate(context.Context, string, uuid.UUID, string) error {
	return nil
}

func (s *emergencyRecoveryProvisionerStub) RetryEmergencyStop(_ context.Context, _ string, _ uuid.UUID, _, _ string, reason string) (provision.EmergencyRecoveryResult, error) {
	s.action = "retry"
	s.reason = reason
	return s.retryResult, s.retryErr
}

func (s *emergencyRecoveryProvisionerStub) ForceResetEmergencyAggregate(_ context.Context, _ string, _ uuid.UUID, _, _ string, reason string) (provision.EmergencyRecoveryResult, error) {
	s.action = "force_reset"
	s.reason = reason
	return s.forceResult, s.forceErr
}

func TestEmergencyRecoveryValidation(t *testing.T) {
	agentID := uuid.New()
	path := "/admin/v1/tenants/integration/agents/" + agentID.String() +
		"/aggregate-bindings/emergency/emergency-recovery"
	server := httptest.NewServer(API{
		AdminToken:  "admin-token-32-characters-long",
		Provisioner: &emergencyRecoveryProvisionerStub{},
	}.Router())
	defer server.Close()

	for name, body := range map[string]string{
		"unknown field":     `{"action":"retry","reason":"ok","extra":true}`,
		"bad action":        `{"action":"delete","reason":"ok"}`,
		"empty reason":      `{"action":"retry","reason":"  "}`,
		"long reason":       `{"action":"retry","reason":"` + strings.Repeat("界", 201) + `"}`,
		"trailing document": `{"action":"retry","reason":"ok"} {}`,
	} {
		t.Run(name, func(t *testing.T) {
			req, err := http.NewRequest(http.MethodPost, server.URL+path, strings.NewReader(body))
			if err != nil {
				t.Fatal(err)
			}
			req.Header.Set("Authorization", "Bearer admin-token-32-characters-long")
			req.Header.Set("Content-Type", "application/json")
			res, err := http.DefaultClient.Do(req)
			if err != nil {
				t.Fatal(err)
			}
			defer res.Body.Close()
			if res.StatusCode != http.StatusBadRequest {
				t.Fatalf("status = %d, want 400", res.StatusCode)
			}
		})
	}
}

func TestEmergencyRecoveryDispatchAndConflict(t *testing.T) {
	agentID := uuid.New()
	bindingID := uuid.New()
	now := time.Now().UTC()
	path := "/admin/v1/tenants/integration/agents/" + agentID.String() +
		"/aggregate-bindings/emergency/emergency-recovery"
	stub := &emergencyRecoveryProvisionerStub{
		retryResult: provision.EmergencyRecoveryResult{
			Binding: domain.AggregateBinding{
				TenantID: "integration", AgentID: agentID, AggregateID: "emergency",
				State: "emergency_stopping", ActorName: "actor-1", Generation: 2,
				BindingID: &bindingID, CreatedAt: now, UpdatedAt: now,
			},
			Recovery: provision.EmergencyRecovery{
				Action: "retry", ActorStopped: false, OrphanTracked: false,
				PreviousGeneration: 2, Generation: 2,
			},
		},
	}
	server := httptest.NewServer(API{
		AdminToken:  "admin-token-32-characters-long",
		Provisioner: stub,
	}.Router())
	defer server.Close()

	post := func(body string) *http.Response {
		t.Helper()
		req, err := http.NewRequest(http.MethodPost, server.URL+path, strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Authorization", "Bearer admin-token-32-characters-long")
		req.Header.Set("Content-Type", "application/json")
		res, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		return res
	}

	res := post(`{"action":"retry","reason":"  substrate recovered  "}`)
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		t.Fatalf("retry status = %d, want 200", res.StatusCode)
	}
	var output struct {
		AggregateBinding  domain.AggregateBinding     `json:"aggregateBinding"`
		EmergencyRecovery provision.EmergencyRecovery `json:"emergencyRecovery"`
	}
	if err := json.NewDecoder(res.Body).Decode(&output); err != nil {
		t.Fatal(err)
	}
	if stub.action != "retry" || stub.reason != "substrate recovered" ||
		output.EmergencyRecovery.Action != "retry" || output.EmergencyRecovery.ActorStopped ||
		output.EmergencyRecovery.OrphanTracked ||
		output.AggregateBinding.State != "emergency_stopping" {
		t.Fatalf("retry output = %+v, stub = %+v", output, stub)
	}

	for name, configure := range map[string]func(){
		"retry not allowed": func() {
			stub.retryErr = store.ErrEmergencyRetryNotAllowed
		},
		"live lease": func() {
			stub.retryErr = nil
			stub.forceErr = store.ErrEmergencyLeaseActive
		},
		"not recoverable": func() {
			stub.forceErr = store.ErrEmergencyRecoveryNotAllowed
		},
		"no active binding": func() {
			stub.forceErr = fmt.Errorf("emergency force reset requires an active binding: %w", store.ErrEmergencyRecoveryNotAllowed)
		},
		"not a dedicated binding with an Actor UID": func() {
			stub.forceErr = fmt.Errorf("emergency force reset requires a dedicated binding with an Actor UID: %w", store.ErrEmergencyRecoveryNotAllowed)
		},
	} {
		t.Run(name, func(t *testing.T) {
			stub.retryErr, stub.forceErr = nil, nil
			configure()
			action := "retry"
			if stub.forceErr != nil {
				action = "force_reset"
			}
			response := post(`{"action":"` + action + `","reason":"recover"}`)
			defer response.Body.Close()
			if response.StatusCode != http.StatusConflict {
				t.Fatalf("%s status = %d, want 409", action, response.StatusCode)
			}
		})
	}
}

func TestEmergencyRecoveryAuthAndCSRF(t *testing.T) {
	agentID := uuid.New()
	adminToken := strings.Repeat("a", 32)
	path := "/admin/v1/tenants/integration/agents/" + agentID.String() +
		"/aggregate-bindings/emergency/emergency-recovery"
	sessions := callbackDeliverySessionStore{
		tenantToken: "tenant-cookie",
		tenant: domain.ConsoleSession{
			ID: uuid.New(), CSRFToken: "tenant-csrf", Kind: "tenant", TenantID: "integration",
		},
		adminToken: "admin-cookie",
		admin: domain.ConsoleSession{
			ID: uuid.New(), CSRFToken: "admin-csrf", Kind: "admin",
			CredentialHash: hashCredential(adminToken),
		},
	}
	server := httptest.NewServer(API{
		AdminToken:  adminToken,
		Provisioner: &emergencyRecoveryProvisionerStub{},
		Sessions:    sessions,
	}.Router())
	defer server.Close()

	request := func(headers map[string]string) int {
		t.Helper()
		req, err := http.NewRequest(http.MethodPost, server.URL+path,
			strings.NewReader(`{"action":"retry","reason":"auth check"}`))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Content-Type", "application/json")
		for key, value := range headers {
			req.Header.Set(key, value)
		}
		res, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer res.Body.Close()
		return res.StatusCode
	}

	for name, tc := range map[string]struct {
		headers map[string]string
		want    int
	}{
		"tenant key": {
			headers: map[string]string{"Authorization": "Bearer tenant-key"},
			want:    http.StatusUnauthorized,
		},
		"tenant session cookie": {
			headers: map[string]string{"Cookie": tenantSessionCookie + "=tenant-cookie"},
			want:    http.StatusUnauthorized,
		},
		"admin cookie without csrf": {
			headers: map[string]string{"Cookie": adminSessionCookie + "=admin-cookie"},
			want:    http.StatusForbidden,
		},
	} {
		t.Run(name, func(t *testing.T) {
			if got := request(tc.headers); got != tc.want {
				t.Fatalf("status = %d, want %d", got, tc.want)
			}
		})
	}
}
