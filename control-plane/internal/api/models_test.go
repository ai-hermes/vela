package api

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/ai-hermes/vela/control-plane/internal/actor"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

type modelTestStore struct {
	RequestStore
	agent               domain.Agent
	revision            *domain.ConfigRevision
	revisionErr         error
	binding             domain.Binding
	bindingErr          error
	createdModel        *domain.ModelRef
	createdModelPresent bool
	createCalls         int
}

func (s *modelTestStore) Authenticate(context.Context, string) (string, error) {
	return s.agent.TenantID, nil
}

func (s *modelTestStore) GetAgent(_ context.Context, tenantID string, id uuid.UUID) (domain.Agent, error) {
	if s.agent.ID != id || s.agent.TenantID != tenantID {
		return domain.Agent{}, pgx.ErrNoRows
	}
	return s.agent, nil
}

func (s *modelTestStore) GetActiveConfigRevision(context.Context, string, uuid.UUID) (domain.ConfigRevision, error) {
	if s.revisionErr != nil {
		return domain.ConfigRevision{}, s.revisionErr
	}
	if s.revision == nil {
		return domain.ConfigRevision{}, pgx.ErrNoRows
	}
	return *s.revision, nil
}

func (s *modelTestStore) GetAgentBinding(context.Context, string, uuid.UUID) (domain.Binding, error) {
	if s.bindingErr != nil {
		return domain.Binding{}, s.bindingErr
	}
	return s.binding, nil
}

func (s *modelTestStore) GetBinding(context.Context, uuid.UUID) (domain.Binding, error) {
	if s.bindingErr != nil {
		return domain.Binding{}, s.bindingErr
	}
	return s.binding, nil
}

func (s *modelTestStore) CreateRequest(_ context.Context, tenantID string, agentID uuid.UUID, requestID, aggregateID, prompt string, models ...*domain.ModelRef) (domain.Request, bool, error) {
	s.createCalls++
	if len(models) > 0 {
		s.createdModel = models[0]
	}
	return domain.Request{
		ID: uuid.New(), TenantID: tenantID, AgentID: agentID, RequestID: requestID,
		AggregateID: aggregateID, Prompt: prompt, PromptHash: domain.HashPrompt(prompt),
		Model: s.createdModel, Status: "queued",
	}, true, nil
}

type modelTestRuntime struct {
	capabilities actor.Capabilities
	err          error
	calls        int
}

func (r *modelTestRuntime) Ready(context.Context) error { return nil }
func (r *modelTestRuntime) Submit(context.Context, actor.SubmitRequest) (actor.Submission, error) {
	return actor.Submission{}, errors.New("unused")
}
func (r *modelTestRuntime) Query(context.Context, int64) (json.RawMessage, string, error) {
	return nil, "", errors.New("unused")
}
func (r *modelTestRuntime) Capabilities(context.Context) (actor.Capabilities, error) {
	r.calls++
	return r.capabilities, r.err
}

type modelTestResolver struct {
	runtime actor.Runtime
	calls   int
}

func (r *modelTestResolver) Resolve(context.Context, domain.Request) (actor.Runtime, error) {
	r.calls++
	return r.runtime, nil
}

func newModelTestEnv(t *testing.T) (*modelTestStore, *modelTestRuntime, *modelTestResolver, *httptest.Server, domain.Agent) {
	t.Helper()
	agentID := uuid.New()
	agent := domain.Agent{ID: agentID, TenantID: "tenant-1", Enabled: true, IsolationPolicy: "shared"}
	binding := domain.Binding{ID: uuid.New(), TenantID: "tenant-1", AgentID: agentID, HarnessID: "test:test/agent"}
	store := &modelTestStore{agent: agent, binding: binding}
	runtime := &modelTestRuntime{}
	resolver := &modelTestResolver{runtime: runtime}
	server := httptest.NewServer(API{Store: store, Resolver: resolver}.Router())
	t.Cleanup(server.Close)
	return store, runtime, resolver, server, agent
}

func modelRevision(t *testing.T, raw string) *domain.ConfigRevision {
	t.Helper()
	return &domain.ConfigRevision{Config: json.RawMessage(raw)}
}

func modelRequest(t *testing.T, server *httptest.Server, method, path, body string) (*http.Response, []byte) {
	t.Helper()
	var reader *bytes.Reader
	if body == "" {
		reader = bytes.NewReader(nil)
	} else {
		reader = bytes.NewReader([]byte(body))
	}
	req, err := http.NewRequest(method, server.URL+path, reader)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer tenant-key")
	req.Header.Set("Content-Type", "application/json")
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	var out bytes.Buffer
	if _, err := out.ReadFrom(res.Body); err != nil {
		t.Fatal(err)
	}
	return res, out.Bytes()
}

func TestAgentModelsCatalog(t *testing.T) {
	cases := []struct {
		name           string
		revision       *domain.ConfigRevision
		revisionErr    error
		bindingErr     error
		capabilities   actor.Capabilities
		capErr         error
		wantSelectable bool
		wantProbe      bool
		wantModels     []domain.ModelRef
		wantDefault    *domain.ModelRef
	}{
		{
			name:       "no active revision",
			wantModels: []domain.ModelRef{},
		},
		{
			name:       "allowed models without runtime capability",
			revision:   modelRevision(t, `{"modelParams":{"allowedModels":[{"provider":"p","id":"m"}],"defaultModel":{"provider":"p","id":"m"}}}`),
			wantProbe:  true,
			wantModels: []domain.ModelRef{},
		},
		{
			name:       "capability probe error",
			revision:   modelRevision(t, `{"modelParams":{"allowedModels":[{"provider":"p","id":"m"}]}}`),
			capErr:     errors.New("unavailable"),
			wantProbe:  true,
			wantModels: []domain.ModelRef{},
		},
		{
			name:           "selectable",
			revision:       modelRevision(t, `{"modelParams":{"allowedModels":[{"provider":"p","id":"a"},{"provider":"q","id":"b"}],"defaultModel":{"provider":"q","id":"b"}}}`),
			capabilities:   actor.Capabilities{Features: actor.CapabilitiesFeatures{ModelSelection: true}},
			wantSelectable: true,
			wantProbe:      true,
			wantModels:     []domain.ModelRef{{Provider: "p", ID: "a"}, {Provider: "q", ID: "b"}},
			wantDefault:    &domain.ModelRef{Provider: "q", ID: "b"},
		},
		{
			name:         "legacy malformed modelParams is feature off",
			revision:     modelRevision(t, `{"modelParams":{"allowedModels":"weird"}}`),
			capabilities: actor.Capabilities{Features: actor.CapabilitiesFeatures{ModelSelection: true}},
			wantModels:   []domain.ModelRef{},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			store, runtime, resolver, server, agent := newModelTestEnv(t)
			store.revision = tc.revision
			store.revisionErr = tc.revisionErr
			store.bindingErr = tc.bindingErr
			runtime.capabilities = tc.capabilities
			runtime.err = tc.capErr
			res, body := modelRequest(t, server, http.MethodGet, "/v1/agents/"+agent.ID.String()+"/models", "")
			if res.StatusCode != http.StatusOK {
				t.Fatalf("status = %d body=%s", res.StatusCode, body)
			}
			var decoded struct {
				Selectable bool              `json:"selectable"`
				Models     []domain.ModelRef `json:"models"`
				Default    *domain.ModelRef  `json:"default"`
			}
			if err := json.Unmarshal(body, &decoded); err != nil {
				t.Fatal(err)
			}
			if decoded.Selectable != tc.wantSelectable || decoded.Default == nil != (tc.wantDefault == nil) ||
				(decoded.Default != nil && *decoded.Default != *tc.wantDefault) ||
				len(decoded.Models) != len(tc.wantModels) {
				t.Fatalf("catalog = %+v body=%s, want selectable=%v models=%v default=%v", decoded, body, tc.wantSelectable, tc.wantModels, tc.wantDefault)
			}
			for i := range tc.wantModels {
				if decoded.Models[i] != tc.wantModels[i] {
					t.Fatalf("models[%d] = %+v, want %+v", i, decoded.Models[i], tc.wantModels[i])
				}
			}
			if bytes.Contains(body, []byte(`"models":null`)) || bytes.Contains(body, []byte(`"default":`)) == false {
				t.Fatalf("catalog null/default shape = %s", body)
			}
			if tc.wantProbe != (resolver.calls > 0) {
				t.Fatalf("catalog probe calls = %d, want probe=%v", resolver.calls, tc.wantProbe)
			}
		})
	}
}

func TestAgentModelsTenantScopeAndUnavailableStore(t *testing.T) {
	store, _, _, server, agent := newModelTestEnv(t)
	store.revisionErr = errors.New("database unavailable")
	res, _ := modelRequest(t, server, http.MethodGet, "/v1/agents/"+agent.ID.String()+"/models", "")
	if res.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("unavailable revision status = %d, want 503", res.StatusCode)
	}
	res, _ = modelRequest(t, server, http.MethodGet, "/v1/agents/"+uuid.NewString()+"/models", "")
	if res.StatusCode != http.StatusNotFound {
		t.Fatalf("unknown agent status = %d, want 404", res.StatusCode)
	}
}

func TestCreateRequestModelValidationAndEffectiveModel(t *testing.T) {
	allowedConfig := `{"modelParams":{"allowedModels":[{"provider":"p","id":"a"},{"provider":"q","id":"b"}],"defaultModel":{"provider":"q","id":"b"}}}`
	cases := []struct {
		name       string
		config     string
		capable    bool
		body       string
		wantStatus int
		wantError  string
		wantModel  *domain.ModelRef
	}{
		{
			name: "invalid shape", config: allowedConfig, capable: true,
			body: `{"prompt":"hi","model":"p/a"}`, wantStatus: 400, wantError: "invalid model",
		},
		{
			name: "invalid null shape", config: allowedConfig, capable: true,
			body: `{"prompt":"hi","model":null}`, wantStatus: 400, wantError: "invalid model",
		},
		{
			name: "invalid extra key", config: allowedConfig, capable: true,
			body: `{"prompt":"hi","model":{"provider":"p","id":"a","x":1}}`, wantStatus: 400, wantError: "invalid model",
		},
		{
			name: "invalid empty provider", config: allowedConfig, capable: true,
			body: `{"prompt":"hi","model":{"provider":" ","id":"a"}}`, wantStatus: 400, wantError: "invalid model",
		},
		{
			name: "not allowed", config: allowedConfig, capable: true,
			body: `{"prompt":"hi","model":{"provider":"p","id":"z"}}`, wantStatus: 400, wantError: "model not allowed",
		},
		{
			name: "no allowed models", config: `{"prompt":"old"}`, capable: true,
			body: `{"prompt":"hi","model":{"provider":"p","id":"a"}}`, wantStatus: 400, wantError: "model not allowed",
		},
		{
			name: "capability missing explicit", config: allowedConfig, capable: false,
			body: `{"prompt":"hi","model":{"provider":"p","id":"a"}}`, wantStatus: 400, wantError: "model selection not supported",
		},
		{
			name: "explicit allowed", config: allowedConfig, capable: true,
			body: `{"prompt":"hi","model":{"provider":"p","id":"a"}}`, wantStatus: 202,
			wantModel: &domain.ModelRef{Provider: "p", ID: "a"},
		},
		{
			name: "absent uses default when capable", config: allowedConfig, capable: true,
			body: `{"prompt":"hi"}`, wantStatus: 202,
			wantModel: &domain.ModelRef{Provider: "q", ID: "b"},
		},
		{
			name: "absent default ignored without capability", config: allowedConfig, capable: false,
			body: `{"prompt":"hi"}`, wantStatus: 202, wantModel: nil,
		},
		{
			name: "absent no default", config: `{"modelParams":{"allowedModels":[{"provider":"p","id":"a"}]}}`, capable: true,
			body: `{"prompt":"hi"}`, wantStatus: 202, wantModel: nil,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			store, runtime, _, server, agent := newModelTestEnv(t)
			store.revision = modelRevision(t, tc.config)
			runtime.capabilities = actor.Capabilities{Features: actor.CapabilitiesFeatures{ModelSelection: tc.capable}}
			res, body := modelRequest(t, server, http.MethodPost, "/v1/agents/"+agent.ID.String()+"/requests", tc.body)
			if res.StatusCode != tc.wantStatus {
				t.Fatalf("status = %d, body=%s", res.StatusCode, body)
			}
			if tc.wantError != "" {
				var decoded struct {
					Error string `json:"error"`
				}
				if err := json.Unmarshal(body, &decoded); err != nil || decoded.Error != tc.wantError {
					t.Fatalf("error = %q body=%s, want %q", decoded.Error, body, tc.wantError)
				}
				if store.createCalls != 0 {
					t.Fatalf("rejected request reached store %d times", store.createCalls)
				}
				return
			}
			if store.createCalls != 1 {
				t.Fatalf("create calls = %d, want 1", store.createCalls)
			}
			if !domain.ModelRefEqual(store.createdModel, tc.wantModel) {
				t.Fatalf("persisted model = %+v, want %+v", store.createdModel, tc.wantModel)
			}
			var decoded struct {
				Request map[string]json.RawMessage `json:"request"`
			}
			if err := json.Unmarshal(body, &decoded); err != nil {
				t.Fatal(err)
			}
			raw := string(decoded.Request["model"])
			if tc.wantModel == nil {
				if raw != "null" {
					t.Fatalf("request.model = %s, want null", raw)
				}
			} else {
				var got domain.ModelRef
				if err := json.Unmarshal([]byte(raw), &got); err != nil || got != *tc.wantModel {
					t.Fatalf("request.model = %s, want %+v", raw, *tc.wantModel)
				}
			}
		})
	}
}
