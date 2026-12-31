package api

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/actor"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

type fakeCancelStore struct {
	RequestStore
	request         domain.Request
	getErr          error
	binding         domain.AggregateBinding
	cancelRecordErr error
}

func (s fakeCancelStore) RecordSyncCancelAccepted(context.Context, uuid.UUID, uuid.UUID, int64) error {
	return s.cancelRecordErr
}

func (s fakeCancelStore) GetAggregateBindingView(context.Context, string, uuid.UUID, string) (domain.AggregateBinding, error) {
	return s.binding, nil
}

func (s fakeCancelStore) Authenticate(context.Context, string) (string, error) {
	return s.request.TenantID, nil
}

func (s fakeCancelStore) GetRequest(_ context.Context, tenantID string, id uuid.UUID) (domain.Request, error) {
	if s.getErr != nil {
		return domain.Request{}, s.getErr
	}
	if id != s.request.ID || tenantID != s.request.TenantID {
		return domain.Request{}, pgx.ErrNoRows
	}
	return s.request, nil
}

type fakeCancelRuntime struct {
	result       actor.CancelResult
	err          error
	readyErr     error
	called       bool
	submissionID int64
	reason       string
}

func (r *fakeCancelRuntime) Ready(context.Context) error { return r.readyErr }

func (r *fakeCancelRuntime) Submit(context.Context, actor.SubmitRequest) (actor.Submission, error) {
	return actor.Submission{}, errors.New("unused")
}

func (r *fakeCancelRuntime) Query(context.Context, int64) (json.RawMessage, string, error) {
	return nil, "", errors.New("unused")
}

func (r *fakeCancelRuntime) Cancel(_ context.Context, id int64, reason string) (actor.CancelResult, error) {
	r.called = true
	r.submissionID, r.reason = id, reason
	return r.result, r.err
}

// plainCancelRuntime is a valid actor.Runtime without the optional cancel
// capability, used to assert the API's 501 fallback.
type plainCancelRuntime struct{}

func (plainCancelRuntime) Ready(context.Context) error { return nil }
func (plainCancelRuntime) Submit(context.Context, actor.SubmitRequest) (actor.Submission, error) {
	return actor.Submission{}, errors.New("unused")
}
func (plainCancelRuntime) Query(context.Context, int64) (json.RawMessage, string, error) {
	return nil, "", errors.New("unused")
}

type fakeCancelResolver struct {
	runtime actor.Runtime
	err     error
}

func (r fakeCancelResolver) Resolve(context.Context, domain.Request) (actor.Runtime, error) {
	if r.err != nil {
		return nil, r.err
	}
	return r.runtime, nil
}

func admittedCancelRequest() domain.Request {
	submissionID := int64(41)
	now := time.Now().UTC()
	return domain.Request{
		ID:                uuid.New(),
		TenantID:          "tenant-1",
		AgentID:           uuid.New(),
		RequestID:         "request-1",
		AggregateID:       "default",
		Prompt:            "super secret prompt that must not be audited",
		Status:            "admitted",
		ActorSubmissionID: &submissionID,
		CreatedAt:         now,
		UpdatedAt:         now,
	}
}

func newCancelServer(t *testing.T, store RequestStore, resolver actor.RequestResolver, logger *slog.Logger) *httptest.Server {
	t.Helper()
	server := httptest.NewServer(API{
		Store: store, Resolver: resolver, Logger: logger,
	}.Router())
	t.Cleanup(server.Close)
	return server
}

func doCancelRequest(t *testing.T, server *httptest.Server, request domain.Request, body string, mutate func(*http.Request)) *http.Response {
	t.Helper()
	httpRequest, err := http.NewRequest(http.MethodPost,
		server.URL+"/v1/requests/"+request.ID.String()+"/cancel", strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	if body != "" {
		httpRequest.Header.Set("Content-Type", "application/json")
	}
	httpRequest.Header.Set("Authorization", "Bearer tenant-key")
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

func decodeCancelBody(t *testing.T, res *http.Response) map[string]any {
	t.Helper()
	var body map[string]any
	if err := json.NewDecoder(res.Body).Decode(&body); err != nil {
		t.Fatal(err)
	}
	return body
}

func TestCancelDuringAggregateConfigSwitchReturnsUnavailable(t *testing.T) {
	request := admittedCancelRequest()
	request.BindingID = uuid.New()
	store := fakeCancelStore{request: request, binding: domain.AggregateBinding{
		State: "config_switching", BindingID: &request.BindingID,
	}}
	runtime := &fakeCancelRuntime{result: actor.CancelResult{State: "aborted"}}
	server := newCancelServer(t, store, fakeCancelResolver{runtime: runtime}, nil)
	res := doCancelRequest(t, server, request, "", nil)
	if res.StatusCode != http.StatusServiceUnavailable || runtime.called {
		t.Fatalf("cancel during switch returned %d, called Actor=%v", res.StatusCode, runtime.called)
	}
}

func TestCancelSuccessStatusesAndShape(t *testing.T) {
	cases := []struct {
		state      string
		wantStatus int
	}{
		{"settled", http.StatusOK},
		{"aborted", http.StatusAccepted},
		{"already_placed", http.StatusAccepted},
	}
	for _, test := range cases {
		t.Run(test.state, func(t *testing.T) {
			request := admittedCancelRequest()
			runtime := &fakeCancelRuntime{result: actor.CancelResult{State: test.state}}
			server := newCancelServer(t, fakeCancelStore{request: request}, fakeCancelResolver{runtime: runtime}, nil)
			res := doCancelRequest(t, server, request, `{"reason":"user asked"}`, nil)
			if res.StatusCode != test.wantStatus {
				t.Fatalf("status = %d, want %d", res.StatusCode, test.wantStatus)
			}
			var payload struct {
				Request map[string]any `json:"request"`
				Cancel  struct {
					State string `json:"state"`
				} `json:"cancel"`
			}
			if err := json.NewDecoder(res.Body).Decode(&payload); err != nil {
				t.Fatal(err)
			}
			if payload.Cancel.State != test.state {
				t.Fatalf("cancel.state = %q, want %q", payload.Cancel.State, test.state)
			}
			if payload.Request["id"] != request.ID.String() || payload.Request["status"] != "admitted" {
				t.Fatalf("unexpected request payload: %#v", payload.Request)
			}
			if _, ok := payload.Request["prompt"]; ok {
				t.Fatalf("cancel response must not include full prompt: %#v", payload.Request)
			}
			if !runtime.called || runtime.submissionID != 41 || runtime.reason != "user asked" {
				t.Fatalf("runtime call = called:%v id:%d reason:%q", runtime.called, runtime.submissionID, runtime.reason)
			}
		})
	}
}

func TestCancelPreservesRuntimeResponseWhenRecordingFails(t *testing.T) {
	request := admittedCancelRequest()
	store := fakeCancelStore{request: request, cancelRecordErr: errors.New("database unavailable")}
	runtime := &fakeCancelRuntime{result: actor.CancelResult{State: "settled"}}
	server := newCancelServer(t, store, fakeCancelResolver{runtime: runtime}, nil)
	res := doCancelRequest(t, server, request, "", nil)
	if res.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200", res.StatusCode)
	}
	cancel, ok := decodeCancelBody(t, res)["cancel"].(map[string]any)
	if !ok || cancel["state"] != "settled" {
		t.Fatalf("cancel = %#v, want settled", cancel)
	}
}

func TestCancelBodyValidation(t *testing.T) {
	cases := []struct {
		name       string
		body       string
		wantStatus int
		wantReason string
		runtimeHit bool
		wantError  string
	}{
		{"empty_body", "", http.StatusAccepted, "", true, ""},
		{"empty_object", `{}`, http.StatusAccepted, "", true, ""},
		{"reason", `{"reason":"stop"}`, http.StatusAccepted, "stop", true, ""},
		{"max_reason", `{"reason":"` + strings.Repeat("a", 200) + `"}`, http.StatusAccepted, strings.Repeat("a", 200), true, ""},
		{"invalid_json", `{`, http.StatusBadRequest, "", false, "invalid JSON"},
		{"null", `null`, http.StatusBadRequest, "", false, "invalid JSON"},
		{"array", `[]`, http.StatusBadRequest, "", false, "invalid JSON"},
		{"trailing_value", `{} {}`, http.StatusBadRequest, "", false, "invalid JSON"},
		{"unknown_field", `{"reason":"stop","extra":1}`, http.StatusBadRequest, "", false, "invalid JSON"},
		{"wrong_type", `{"reason":123}`, http.StatusBadRequest, "", false, "reason must be a string"},
		{"null_reason", `{"reason":null}`, http.StatusBadRequest, "", false, "reason must be a string"},
		{"too_long", `{"reason":"` + strings.Repeat("a", 201) + `"}`, http.StatusBadRequest, "", false, "reason must be at most 200 characters"},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			request := admittedCancelRequest()
			runtime := &fakeCancelRuntime{result: actor.CancelResult{State: "aborted"}}
			server := newCancelServer(t, fakeCancelStore{request: request}, fakeCancelResolver{runtime: runtime}, nil)
			res := doCancelRequest(t, server, request, test.body, nil)
			if res.StatusCode != test.wantStatus {
				t.Fatalf("status = %d, want %d", res.StatusCode, test.wantStatus)
			}
			if test.wantError != "" {
				body := decodeCancelBody(t, res)
				if body["error"] != test.wantError {
					t.Fatalf("error = %#v, want %q", body["error"], test.wantError)
				}
			}
			if runtime.called != test.runtimeHit {
				t.Fatalf("runtime called = %v, want %v", runtime.called, test.runtimeHit)
			}
			if test.runtimeHit && runtime.reason != test.wantReason {
				t.Fatalf("runtime reason = %q, want %q", runtime.reason, test.wantReason)
			}
		})
	}
}

func TestCancelAuthRequired(t *testing.T) {
	request := admittedCancelRequest()
	runtime := &fakeCancelRuntime{result: actor.CancelResult{State: "aborted"}}
	server := newCancelServer(t, fakeCancelStore{request: request}, fakeCancelResolver{runtime: runtime}, nil)
	res := doCancelRequest(t, server, request, `{}`, func(r *http.Request) {
		r.Header.Del("Authorization")
	})
	if res.StatusCode != http.StatusUnauthorized {
		t.Fatalf("status = %d, want 401", res.StatusCode)
	}
	if runtime.called {
		t.Fatal("runtime must not be called when unauthorized")
	}
}

func TestCancelUnknownRequestReturnsNotFound(t *testing.T) {
	request := admittedCancelRequest()
	server := newCancelServer(t, fakeCancelStore{request: request, getErr: pgx.ErrNoRows}, nil, nil)
	res := doCancelRequest(t, server, request, `{}`, nil)
	if res.StatusCode != http.StatusNotFound {
		t.Fatalf("status = %d, want 404", res.StatusCode)
	}
	body := decodeCancelBody(t, res)
	if body["error"] != "request not found" {
		t.Fatalf("error = %#v", body["error"])
	}
}

func TestCancelQueuedRequestReturnsConflict(t *testing.T) {
	request := admittedCancelRequest()
	request.ActorSubmissionID = nil
	request.Status = "queued"
	// Resolver is nil: a queued request must not touch it.
	server := newCancelServer(t, fakeCancelStore{request: request}, nil, nil)
	res := doCancelRequest(t, server, request, `{}`, nil)
	if res.StatusCode != http.StatusConflict {
		t.Fatalf("status = %d, want 409", res.StatusCode)
	}
	body := decodeCancelBody(t, res)
	if body["error"] != "request has not been submitted to an actor" {
		t.Fatalf("error = %#v", body["error"])
	}
}

func TestCancelUnsupportedRuntimeReturnsNotImplemented(t *testing.T) {
	request := admittedCancelRequest()
	server := newCancelServer(t, fakeCancelStore{request: request}, fakeCancelResolver{runtime: plainCancelRuntime{}}, nil)
	res := doCancelRequest(t, server, request, `{}`, nil)
	if res.StatusCode != http.StatusNotImplemented {
		t.Fatalf("status = %d, want 501", res.StatusCode)
	}
	body := decodeCancelBody(t, res)
	if body["error"] != "cancel is not supported" {
		t.Fatalf("error = %#v", body["error"])
	}
}

func TestCancelUnavailableCases(t *testing.T) {
	cases := []struct {
		name     string
		resolver actor.RequestResolver
	}{
		{"resolver_nil", nil},
		{"resolve_error", fakeCancelResolver{err: errors.New("route failed")}},
		{"ready_error", fakeCancelResolver{runtime: &fakeCancelRuntime{readyErr: errors.New("not ready")}}},
		{"runtime_not_found", fakeCancelResolver{runtime: &fakeCancelRuntime{err: actor.ErrSubmissionNotFound}}},
		{"runtime_transport_error", fakeCancelResolver{runtime: &fakeCancelRuntime{err: errors.New("connection refused")}}},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			request := admittedCancelRequest()
			server := newCancelServer(t, fakeCancelStore{request: request}, test.resolver, nil)
			res := doCancelRequest(t, server, request, `{}`, nil)
			if res.StatusCode != http.StatusServiceUnavailable {
				t.Fatalf("status = %d, want 503", res.StatusCode)
			}
			body := decodeCancelBody(t, res)
			if body["error"] != "cancel is unavailable" {
				t.Fatalf("error = %#v", body["error"])
			}
		})
	}
}

func TestCancelRuntimeUnsupportedErrorReturnsNotImplemented(t *testing.T) {
	request := admittedCancelRequest()
	server := newCancelServer(t, fakeCancelStore{request: request},
		fakeCancelResolver{runtime: &fakeCancelRuntime{err: actor.ErrCancelUnsupported}}, nil)
	res := doCancelRequest(t, server, request, `{}`, nil)
	if res.StatusCode != http.StatusNotImplemented {
		t.Fatalf("status = %d, want 501", res.StatusCode)
	}
	body := decodeCancelBody(t, res)
	if body["error"] != "cancel is not supported" {
		t.Fatalf("error = %#v", body["error"])
	}
}

func TestCancelAuditsSuccessAndFailureWithoutPrompt(t *testing.T) {
	var logBuffer bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logBuffer, nil))
	request := admittedCancelRequest()

	runtime := &fakeCancelRuntime{result: actor.CancelResult{State: "aborted"}}
	server := newCancelServer(t, fakeCancelStore{request: request}, fakeCancelResolver{runtime: runtime}, logger)
	res := doCancelRequest(t, server, request, `{"reason":"secret-reason-body"}`, nil)
	if res.StatusCode != http.StatusAccepted {
		t.Fatalf("status = %d", res.StatusCode)
	}

	entries := map[string]map[string]any{}
	for _, line := range strings.Split(strings.TrimSpace(logBuffer.String()), "\n") {
		if line == "" {
			continue
		}
		var entry map[string]any
		if err := json.Unmarshal([]byte(line), &entry); err != nil {
			t.Fatalf("invalid log line %q: %v", line, err)
		}
		if entry["audit"] == true && entry["audit_event"] == "request.cancel" {
			entries[entry["audit_result"].(string)] = entry
		}
	}
	success, ok := entries["success"]
	if !ok {
		t.Fatalf("missing success audit event: %s", logBuffer.String())
	}
	if success["tenant_id"] != request.TenantID ||
		success["agent_id"] != request.AgentID.String() ||
		success["request_id"] != request.ID.String() ||
		success["state"] != "aborted" {
		t.Fatalf("unexpected success audit fields: %#v", success)
	}
	if success["submission_id"] != float64(41) {
		t.Fatalf("submission_id = %#v", success["submission_id"])
	}
	logs := logBuffer.String()
	for _, forbidden := range []string{request.Prompt, "secret-reason-body", "tenant-key"} {
		if strings.Contains(logs, forbidden) {
			t.Fatalf("audit logs leaked %q: %s", forbidden, logs)
		}
	}

	// Failure attempt (queued request) must also be audited.
	logBuffer.Reset()
	queued := admittedCancelRequest()
	queued.ActorSubmissionID = nil
	queued.Status = "queued"
	server = newCancelServer(t, fakeCancelStore{request: queued}, nil, logger)
	res = doCancelRequest(t, server, queued, `{}`, nil)
	if res.StatusCode != http.StatusConflict {
		t.Fatalf("status = %d", res.StatusCode)
	}
	if !strings.Contains(logBuffer.String(), `"audit_result":"failure"`) ||
		!strings.Contains(logBuffer.String(), `"audit_event":"request.cancel"`) {
		t.Fatalf("missing failure audit event: %s", logBuffer.String())
	}
}

type fakeCapabilitiesRuntime struct {
	*fakeCancelRuntime
	document json.RawMessage
	err      error
}

func (r *fakeCapabilitiesRuntime) CapabilitiesDocument(context.Context) (json.RawMessage, error) {
	return r.document, r.err
}

func TestCancelTerminalRequestShortCircuitsWithoutActor(t *testing.T) {
	request := admittedCancelRequest()
	request.Status = "completed"
	runtime := &fakeCancelRuntime{err: errors.New("actor must not be touched")}
	server := newCancelServer(t, fakeCancelStore{request: request}, fakeCancelResolver{runtime: runtime}, nil)
	res := doCancelRequest(t, server, request, `{}`, nil)
	if res.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200", res.StatusCode)
	}
	body := decodeCancelBody(t, res)
	cancel, _ := body["cancel"].(map[string]any)
	if cancel["state"] != "settled" {
		t.Fatalf("cancel = %#v", body["cancel"])
	}
	if runtime.called {
		t.Fatal("terminal request cancel woke/contacted the Actor")
	}

	// Even a nil resolver (Actor already gone) still returns idempotent 200 settled.
	server = newCancelServer(t, fakeCancelStore{request: request}, nil, nil)
	res = doCancelRequest(t, server, request, `{}`, nil)
	if res.StatusCode != http.StatusOK {
		t.Fatalf("nil resolver status = %d, want 200", res.StatusCode)
	}
	body = decodeCancelBody(t, res)
	cancel, _ = body["cancel"].(map[string]any)
	if cancel["state"] != "settled" {
		t.Fatalf("nil resolver cancel = %#v", body["cancel"])
	}
}

func TestCancelRuntimeBadRequestMapsTo400(t *testing.T) {
	request := admittedCancelRequest()
	runtime := &fakeCancelRuntime{err: fmt.Errorf("%w: reason must be at most 200 characters", actor.ErrCancelInvalid)}
	server := newCancelServer(t, fakeCancelStore{request: request}, fakeCancelResolver{runtime: runtime}, nil)
	res := doCancelRequest(t, server, request, `{}`, nil)
	if res.StatusCode != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400", res.StatusCode)
	}
	body := decodeCancelBody(t, res)
	if body["error"] != "reason must be at most 200 characters" {
		t.Fatalf("error = %#v", body["error"])
	}
}

func TestCancelHarnessConflictMapsTo409(t *testing.T) {
	request := admittedCancelRequest()
	runtime := &fakeCancelRuntime{readyErr: fmt.Errorf("%w: requested pi-durable observed openai-agents", actor.ErrHarnessConflict)}
	server := newCancelServer(t, fakeCancelStore{request: request}, fakeCancelResolver{runtime: runtime}, nil)
	res := doCancelRequest(t, server, request, `{}`, nil)
	if res.StatusCode != http.StatusConflict {
		t.Fatalf("status = %d, want 409", res.StatusCode)
	}
	body := decodeCancelBody(t, res)
	if body["error"] != actor.ErrHarnessConflict.Error() {
		t.Fatalf("error = %#v", body["error"])
	}
}

func TestRequestCapabilities(t *testing.T) {
	request := admittedCancelRequest()
	document := json.RawMessage(`{"protocolVersion":"2","harness":"pi-durable","features":{"cancel":"cooperative"}}`)
	server := newCancelServer(t, fakeCancelStore{request: request},
		fakeCancelResolver{runtime: &fakeCapabilitiesRuntime{document: document}}, nil)
	httpRequest, err := http.NewRequest(http.MethodGet,
		server.URL+"/v1/requests/"+request.ID.String()+"/capabilities", nil)
	if err != nil {
		t.Fatal(err)
	}
	httpRequest.Header.Set("Authorization", "Bearer tenant-key")
	res, err := http.DefaultClient.Do(httpRequest)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200", res.StatusCode)
	}
	var body struct {
		Capabilities struct {
			Harness  string `json:"harness"`
			Features struct {
				Cancel string `json:"cancel"`
			} `json:"features"`
		} `json:"capabilities"`
	}
	if err := json.NewDecoder(res.Body).Decode(&body); err != nil {
		t.Fatal(err)
	}
	if body.Capabilities.Harness != "pi-durable" || body.Capabilities.Features.Cancel != "cooperative" {
		t.Fatalf("capabilities body = %#v", body)
	}

	// Runtime without capabilities support → 501; unavailable document → 503.
	server = newCancelServer(t, fakeCancelStore{request: request},
		fakeCancelResolver{runtime: &fakeCancelRuntime{}}, nil)
	httpRequest, _ = http.NewRequest(http.MethodGet, server.URL+"/v1/requests/"+request.ID.String()+"/capabilities", nil)
	httpRequest.Header.Set("Authorization", "Bearer tenant-key")
	res, err = http.DefaultClient.Do(httpRequest)
	if err != nil {
		t.Fatal(err)
	}
	_ = res.Body.Close()
	if res.StatusCode != http.StatusNotImplemented {
		t.Fatalf("unsupported capabilities status = %d, want 501", res.StatusCode)
	}

	server = newCancelServer(t, fakeCancelStore{request: request},
		fakeCancelResolver{runtime: &fakeCapabilitiesRuntime{err: actor.ErrCapabilitiesUnavailable}}, nil)
	httpRequest, _ = http.NewRequest(http.MethodGet, server.URL+"/v1/requests/"+request.ID.String()+"/capabilities", nil)
	httpRequest.Header.Set("Authorization", "Bearer tenant-key")
	res, err = http.DefaultClient.Do(httpRequest)
	if err != nil {
		t.Fatal(err)
	}
	_ = res.Body.Close()
	if res.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("unavailable capabilities status = %d, want 503", res.StatusCode)
	}
}
