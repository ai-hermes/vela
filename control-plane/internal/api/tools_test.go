package api

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/actor"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

type fakeToolStore struct {
	RequestStore
	request           domain.Request
	getErr            error
	agent             domain.Agent
	aggregate         domain.AggregateBinding
	harvestState      string
	snapshot          domain.ToolSnapshot
	snapshotExists    bool
	snapshotErr       error
	toolCalls         []actor.ToolCallRecord
	recordsGeneration int64
	aggregateView     *domain.AggregateBinding
	touch             func() (bool, error)
	touchErr          error
}

func (s fakeToolStore) Authenticate(context.Context, string) (string, error) {
	return s.request.TenantID, nil
}

func (s fakeToolStore) GetRequest(_ context.Context, tenantID string, id uuid.UUID) (domain.Request, error) {
	if s.getErr != nil {
		return domain.Request{}, s.getErr
	}
	if id != s.request.ID || tenantID != s.request.TenantID {
		return domain.Request{}, pgx.ErrNoRows
	}
	return s.request, nil
}

func (s fakeToolStore) GetAgent(context.Context, string, uuid.UUID) (domain.Agent, error) {
	return s.agent, nil
}

func (s fakeToolStore) GetAggregateBindingView(context.Context, string, uuid.UUID, string) (domain.AggregateBinding, error) {
	if s.aggregateView != nil {
		return *s.aggregateView, nil
	}
	return s.aggregate, nil
}

func (s fakeToolStore) GetRequestHarvestState(context.Context, uuid.UUID) (string, error) {
	return s.harvestState, nil
}

func (s fakeToolStore) GetRequestToolSnapshot(context.Context, uuid.UUID) (domain.ToolSnapshot, bool, error) {
	if s.snapshotErr != nil {
		return domain.ToolSnapshot{}, false, s.snapshotErr
	}
	return s.snapshot, s.snapshotExists, nil
}

func (s fakeToolStore) ListRequestToolCalls(_ context.Context, _ uuid.UUID, generation int64, after, limit int) ([]actor.ToolCallRecord, error) {
	if s.recordsGeneration != 0 && s.recordsGeneration != generation {
		return nil, nil
	}
	if after >= len(s.toolCalls) {
		return nil, nil
	}
	end := after + limit
	if end > len(s.toolCalls) {
		end = len(s.toolCalls)
	}
	return s.toolCalls[after:end], nil
}

func (s fakeToolStore) TouchAggregateActivity(context.Context, string, uuid.UUID, string, uuid.UUID) (bool, error) {
	if s.touch != nil {
		return s.touch()
	}
	if s.touchErr != nil {
		return false, s.touchErr
	}
	if s.aggregateView != nil {
		return s.aggregateView.State == "active", nil
	}
	return s.aggregate.State == "active", nil
}

type fakeToolRuntime struct {
	page     actor.ToolCallPage
	err      error
	readyErr error

	called       bool
	submissionID int64
	limit        int
	cursor       string
	readyCalls   int
	noWakeCalls  int
}

func (r *fakeToolRuntime) Ready(context.Context) error {
	r.readyCalls++
	return r.readyErr
}

func (r *fakeToolRuntime) ReadyWithoutWake(context.Context) error {
	r.noWakeCalls++
	return r.readyErr
}

func (r *fakeToolRuntime) Submit(context.Context, string, string, string) (actor.Submission, error) {
	return actor.Submission{}, errors.New("unused")
}

func (r *fakeToolRuntime) Query(context.Context, int64) (json.RawMessage, string, error) {
	return nil, "", errors.New("unused")
}

func (r *fakeToolRuntime) ToolCalls(_ context.Context, id int64, limit int, cursor string) (actor.ToolCallPage, error) {
	r.called = true
	r.submissionID, r.limit, r.cursor = id, limit, cursor
	return r.page, r.err
}

// wakingOnlyToolRuntime models an older optional tool-history implementation.
// It must not be used by the no-wake API path, even though Ready is available.
type wakingOnlyToolRuntime struct {
	actor.Runtime
	actor.ToolCallRuntime
}

func newWakingOnlyToolRuntime(runtime *fakeToolRuntime) wakingOnlyToolRuntime {
	return wakingOnlyToolRuntime{Runtime: runtime, ToolCallRuntime: runtime}
}

// plainToolRuntime is a valid actor.Runtime without the optional tool-history
// capability, used to assert the API's type-assertion fallback.
type plainToolRuntime struct{}

func (plainToolRuntime) Ready(context.Context) error { return nil }
func (plainToolRuntime) Submit(context.Context, string, string, string) (actor.Submission, error) {
	return actor.Submission{}, errors.New("unused")
}
func (plainToolRuntime) Query(context.Context, int64) (json.RawMessage, string, error) {
	return nil, "", errors.New("unused")
}

type fakeToolResolver struct {
	runtime actor.Runtime
	err     error
}

func (r fakeToolResolver) Resolve(context.Context, domain.Request) (actor.Runtime, error) {
	if r.err != nil {
		return nil, r.err
	}
	return r.runtime, nil
}

type fakeToolSessions struct {
	tenantToken string
	tenant      domain.ConsoleSession
}

func (fakeToolSessions) AuthenticateCredential(context.Context, string) (domain.TenantCredential, error) {
	return domain.TenantCredential{}, errors.New("unused")
}

func (fakeToolSessions) CreateConsoleSession(context.Context, domain.ConsoleSessionInput) (domain.NewConsoleSession, error) {
	return domain.NewConsoleSession{}, errors.New("unused")
}

func (s fakeToolSessions) GetTenantSession(_ context.Context, token string) (domain.ConsoleSession, error) {
	if token == s.tenantToken {
		return s.tenant, nil
	}
	return domain.ConsoleSession{}, pgx.ErrNoRows
}

func (fakeToolSessions) GetAdminSession(context.Context, string, string) (domain.ConsoleSession, error) {
	return domain.ConsoleSession{}, pgx.ErrNoRows
}

func (fakeToolSessions) RevokeConsoleSession(context.Context, uuid.UUID) error { return nil }
func (fakeToolSessions) CleanupConsoleSessions(context.Context) error          { return nil }

func dispatchedToolRequest() domain.Request {
	submissionID := int64(41)
	now := time.Now().UTC()
	return domain.Request{
		ID:                uuid.New(),
		TenantID:          "tenant-1",
		AgentID:           uuid.New(),
		RequestID:         "request-1",
		AggregateID:       "default",
		Status:            "admitted",
		ActorSubmissionID: &submissionID,
		CreatedAt:         now,
		UpdatedAt:         now,
	}
}

func newToolServer(t *testing.T, store RequestStore, resolver actor.RequestResolver, sessions SessionStore, adminToken string) *httptest.Server {
	t.Helper()
	server := httptest.NewServer(API{
		Store: store, Resolver: resolver, Sessions: sessions, AdminToken: adminToken,
	}.Router())
	t.Cleanup(server.Close)
	return server
}

func doToolRequest(t *testing.T, server *httptest.Server, request domain.Request, query string, mutate func(*http.Request)) *http.Response {
	t.Helper()
	httpRequest, err := http.NewRequest(http.MethodGet,
		server.URL+"/v1/requests/"+request.ID.String()+"/tools"+query, nil)
	if err != nil {
		t.Fatal(err)
	}
	if mutate != nil {
		mutate(httpRequest)
	}
	res, err := http.DefaultClient.Do(httpRequest)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = res.Body.Close() })
	return res
}

func bearerTenant(request *http.Request) {
	request.Header.Set("Authorization", "Bearer tenant-key")
}

func readAll(t *testing.T, res *http.Response) (string, error) {
	t.Helper()
	body, err := io.ReadAll(res.Body)
	if err != nil {
		t.Fatal(err)
	}
	return string(body), nil
}

func TestRequestToolsSuccessPassthrough(t *testing.T) {
	request := dispatchedToolRequest()
	next := "next-page"
	runtime := &fakeToolRuntime{page: actor.ToolCallPage{
		Tools: []actor.ToolCallRecord{
			{
				CallID:           "call-1",
				Name:             "read_file",
				Kind:             "model",
				Status:           "done",
				Arguments:        json.RawMessage(`{"path":"/tmp/a"}`),
				Output:           json.RawMessage(`[{"type":"text","text":"contents"}]`),
				Diagnostics:      json.RawMessage(`[{"severity":"warn","message":"slow","code":"W1"}]`),
				StructuredOutput: json.RawMessage(`{"lines":3}`),
			},
			{CallID: "call-2", Name: "nested", Kind: "nested", Status: "error"},
		},
		NextCursor: &next,
	}}
	server := newToolServer(t, fakeToolStore{request: request}, fakeToolResolver{runtime: runtime}, nil, "")

	wrapped, err := encodeToolCursor(toolCursor{Source: toolCursorLive, Runtime: "in-cursor"})
	if err != nil {
		t.Fatal(err)
	}
	res := doToolRequest(t, server, request, "?limit=1&cursor="+url.QueryEscape(wrapped), bearerTenant)
	if res.StatusCode != http.StatusOK {
		t.Fatalf("status = %d", res.StatusCode)
	}
	var body struct {
		Tools      []actor.ToolCallRecord `json:"tools"`
		NextCursor *string                `json:"nextCursor"`
		Source     string                 `json:"source"`
		Truncated  bool                   `json:"truncated"`
	}
	if err := json.NewDecoder(res.Body).Decode(&body); err != nil {
		t.Fatal(err)
	}
	if len(body.Tools) != 2 || body.Tools[0].CallID != "call-1" || body.Tools[1].Name != "nested" {
		t.Fatalf("unexpected tools: %#v", body.Tools)
	}
	if string(body.Tools[0].Arguments) != `{"path":"/tmp/a"}` {
		t.Fatalf("arguments not forwarded verbatim: %s", body.Tools[0].Arguments)
	}
	if string(body.Tools[0].Output) != `[{"type":"text","text":"contents"}]` {
		t.Fatalf("output not forwarded verbatim: %s", body.Tools[0].Output)
	}
	if body.NextCursor == nil {
		t.Fatal("nextCursor = nil, want wrapped runtime cursor")
	}
	pageCursor, err := decodeToolCursor(*body.NextCursor)
	if err != nil {
		t.Fatal(err)
	}
	if pageCursor.Source != toolCursorLive || pageCursor.Runtime != next {
		t.Fatalf("nextCursor = %#v, want live runtime cursor %q", pageCursor, next)
	}
	if body.Source != toolCursorLive || body.Truncated {
		t.Fatalf("source=%q truncated=%v, want live and not truncated", body.Source, body.Truncated)
	}
	if !runtime.called || runtime.submissionID != 41 || runtime.limit != 1 || runtime.cursor != "in-cursor" {
		t.Fatalf("runtime call = called:%v id:%d limit:%d cursor:%q", runtime.called, runtime.submissionID, runtime.limit, runtime.cursor)
	}
	if runtime.readyCalls != 0 || runtime.noWakeCalls != 1 {
		t.Fatalf("readiness calls = waking:%d non-waking:%d", runtime.readyCalls, runtime.noWakeCalls)
	}
}

func TestRequestToolsLimitValidation(t *testing.T) {
	cases := []struct {
		query      string
		want       int
		status     int
		runtimeHit bool
	}{
		{"", 50, http.StatusOK, true},
		{"?limit=1", 1, http.StatusOK, true},
		{"?limit=200", 200, http.StatusOK, true},
		{"?limit=0", 0, http.StatusBadRequest, false},
		{"?limit=201", 0, http.StatusBadRequest, false},
		{"?limit=-3", 0, http.StatusBadRequest, false},
		{"?limit=abc", 0, http.StatusBadRequest, false},
	}
	for _, test := range cases {
		t.Run(test.query, func(t *testing.T) {
			request := dispatchedToolRequest()
			runtime := &fakeToolRuntime{}
			server := newToolServer(t, fakeToolStore{request: request}, fakeToolResolver{runtime: runtime}, nil, "")
			res := doToolRequest(t, server, request, test.query, bearerTenant)
			if res.StatusCode != test.status {
				t.Fatalf("status = %d, want %d", res.StatusCode, test.status)
			}
			if test.status == http.StatusBadRequest {
				var body map[string]string
				_ = json.NewDecoder(res.Body).Decode(&body)
				if body["error"] != "invalid limit" {
					t.Fatalf("error = %q", body["error"])
				}
			}
			if runtime.called != test.runtimeHit {
				t.Fatalf("runtime called = %v, want %v", runtime.called, test.runtimeHit)
			}
			if test.runtimeHit && runtime.limit != test.want {
				t.Fatalf("runtime limit = %d, want %d", runtime.limit, test.want)
			}
		})
	}
}

func TestRequestToolsRequestNotFound(t *testing.T) {
	request := dispatchedToolRequest()
	server := newToolServer(t, fakeToolStore{request: request, getErr: pgx.ErrNoRows}, nil, nil, "")
	res := doToolRequest(t, server, request, "", bearerTenant)
	if res.StatusCode != http.StatusNotFound {
		t.Fatalf("status = %d, want 404", res.StatusCode)
	}
	var body map[string]string
	_ = json.NewDecoder(res.Body).Decode(&body)
	if body["error"] != "request not found" {
		t.Fatalf("error = %q", body["error"])
	}
}

func TestRequestToolsNotDispatched(t *testing.T) {
	request := dispatchedToolRequest()
	request.ActorSubmissionID = nil
	// Resolver is nil: an undispatched request must not touch it.
	server := newToolServer(t, fakeToolStore{request: request}, nil, nil, "")
	res := doToolRequest(t, server, request, "", bearerTenant)
	if res.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200", res.StatusCode)
	}
	raw, _ := readAll(t, res)
	if raw != `{"tools":[],"nextCursor":null,"source":"live","truncated":false}` {
		t.Fatalf("body = %s", raw)
	}
}

func TestRequestToolsUnavailable(t *testing.T) {
	cases := []struct {
		name     string
		resolver actor.RequestResolver
	}{
		{"resolver_nil", nil},
		{"resolve_error", fakeToolResolver{err: errors.New("route failed")}},
		{"ready_error", fakeToolResolver{runtime: &fakeToolRuntime{readyErr: errors.New("not ready")}}},
		{"runtime_without_tools", fakeToolResolver{runtime: plainToolRuntime{}}},
		{"runtime_without_non_waking_ready", fakeToolResolver{runtime: newWakingOnlyToolRuntime(&fakeToolRuntime{})}},
		{"runtime_not_found", fakeToolResolver{runtime: &fakeToolRuntime{err: actor.ErrToolHistoryNotFound}}},
		{"runtime_transport_error", fakeToolResolver{runtime: &fakeToolRuntime{err: errors.New("connection refused")}}},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			request := dispatchedToolRequest()
			server := newToolServer(t, fakeToolStore{request: request}, test.resolver, nil, "")
			res := doToolRequest(t, server, request, "", bearerTenant)
			if res.StatusCode != http.StatusServiceUnavailable {
				t.Fatalf("status = %d, want 503", res.StatusCode)
			}
			var body map[string]string
			_ = json.NewDecoder(res.Body).Decode(&body)
			if body["error"] != "tool history is unavailable" {
				t.Fatalf("error = %q", body["error"])
			}
		})
	}
}

func TestRequestToolsHarnessConflictReturnsConflict(t *testing.T) {
	request := dispatchedToolRequest()
	server := newToolServer(t, fakeToolStore{request: request},
		fakeToolResolver{runtime: &fakeToolRuntime{readyErr: actor.ErrHarnessConflict}}, nil, "")
	res := doToolRequest(t, server, request, "", bearerTenant)
	if res.StatusCode != http.StatusConflict {
		t.Fatalf("status = %d, want 409", res.StatusCode)
	}
	var body map[string]string
	_ = json.NewDecoder(res.Body).Decode(&body)
	if body["error"] != actor.ErrHarnessConflict.Error() {
		t.Fatalf("error = %q", body["error"])
	}
}

func TestRequestToolsEmptyRuntimePageIsArray(t *testing.T) {
	request := dispatchedToolRequest()
	server := newToolServer(t, fakeToolStore{request: request},
		fakeToolResolver{runtime: &fakeToolRuntime{page: actor.ToolCallPage{}}}, nil, "")
	res := doToolRequest(t, server, request, "", bearerTenant)
	if res.StatusCode != http.StatusOK {
		t.Fatalf("status = %d", res.StatusCode)
	}
	raw, _ := readAll(t, res)
	if raw != `{"tools":[],"nextCursor":null,"source":"live","truncated":false}` {
		t.Fatalf("body = %s", raw)
	}
}

func TestRequestToolsAuth(t *testing.T) {
	request := dispatchedToolRequest()
	runtime := &fakeToolRuntime{}
	sessions := fakeToolSessions{
		tenantToken: "tenant-session-token",
		tenant:      domain.ConsoleSession{TenantID: "tenant-1"},
	}
	server := newToolServer(t, fakeToolStore{request: request}, fakeToolResolver{runtime: runtime},
		sessions, "admin-token-that-is-at-least-32-chars")

	t.Run("tenant_session_cookie", func(t *testing.T) {
		res := doToolRequest(t, server, request, "", func(r *http.Request) {
			r.AddCookie(&http.Cookie{Name: tenantSessionCookie, Value: "tenant-session-token"})
		})
		if res.StatusCode != http.StatusOK {
			t.Fatalf("status = %d, want 200", res.StatusCode)
		}
	})
	t.Run("admin_session_cookie_rejected", func(t *testing.T) {
		res := doToolRequest(t, server, request, "", func(r *http.Request) {
			r.AddCookie(&http.Cookie{Name: adminSessionCookie, Value: "admin-session-token"})
		})
		if res.StatusCode != http.StatusUnauthorized {
			t.Fatalf("status = %d, want 401", res.StatusCode)
		}
	})
	t.Run("admin_bearer_rejected", func(t *testing.T) {
		res := doToolRequest(t, server, request, "", func(r *http.Request) {
			r.Header.Set("Authorization", "Bearer admin-token-that-is-at-least-32-chars")
		})
		if res.StatusCode != http.StatusUnauthorized {
			t.Fatalf("status = %d, want 401", res.StatusCode)
		}
	})
}
