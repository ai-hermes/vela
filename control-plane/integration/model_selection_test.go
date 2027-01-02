//go:build integration

package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/actor"
	"github.com/ai-hermes/vela/control-plane/internal/api"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/ai-hermes/vela/control-plane/internal/store"
	"github.com/ai-hermes/vela/control-plane/internal/stream"
	"github.com/ai-hermes/vela/control-plane/internal/worker"
	"github.com/google/uuid"
)

type modelSelectionRuntime struct {
	mu           sync.Mutex
	capabilities actor.Capabilities
	capErr       error
	submissions  []actor.SubmitRequest
	nextID       int64
}

func (r *modelSelectionRuntime) setCapabilities(capabilities actor.Capabilities) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.capabilities = capabilities
}

func (r *modelSelectionRuntime) Ready(context.Context) error { return nil }

func (r *modelSelectionRuntime) Submit(_ context.Context, input actor.SubmitRequest) (actor.Submission, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.nextID++
	r.submissions = append(r.submissions, input)
	return actor.Submission{SubmissionID: r.nextID, RequestID: input.RequestID}, nil
}

func (r *modelSelectionRuntime) Query(context.Context, int64) (json.RawMessage, string, error) {
	return json.RawMessage(`{"status":"done","answerEntry":{"model":[]}}`), "done", nil
}

func (r *modelSelectionRuntime) Capabilities(context.Context) (actor.Capabilities, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.capabilities, r.capErr
}

func (r *modelSelectionRuntime) submissionCount() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.submissions)
}

func (r *modelSelectionRuntime) submission(index int) actor.SubmitRequest {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.submissions[index]
}

type modelSelectionResolver struct{ runtime actor.Runtime }

func (r modelSelectionResolver) Resolve(context.Context, domain.Request) (actor.Runtime, error) {
	return r.runtime, nil
}

func newModelSelectionServer(t *testing.T, db *store.Store, runtime actor.Runtime) *httptest.Server {
	t.Helper()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	server := httptest.NewServer(api.API{
		Store: db, Health: db, AdminToken: adminToken, Prober: fakeProber{},
		Resolver:          modelSelectionResolver{runtime: runtime},
		EventPollInterval: 10 * time.Millisecond, Logger: logger,
	}.Router())
	t.Cleanup(server.Close)
	return server
}

func activateModelRevision(t *testing.T, base string, agentID uuid.UUID, revisionID string, modelParams map[string]any) {
	t.Helper()
	createRevision(t, base, agentID, map[string]any{
		"revisionId": revisionID,
		"config":     map[string]any{"prompt": "model selection", "modelParams": modelParams},
	}, 201)
	call(t, base, "POST", revisionPath("integration", agentID)+"/"+revisionID+"/activate", adminToken, nil, 200, nil)
}

func modelRefJSON(ref domain.ModelRef) map[string]string {
	return map[string]string{"provider": ref.Provider, "id": ref.ID}
}

func TestModelSelectionConfigRevisionValidationIntegration(t *testing.T) {
	_, db, _ := setupNotifyTest(t)
	runtime := &modelSelectionRuntime{}
	server := newModelSelectionServer(t, db, runtime)
	agent := register(t, server.URL, "integration", "model-config-agent")
	path := revisionPath("integration", agent.Agent.ID)

	many := make([]map[string]string, 0, domain.MaxAllowedModels+1)
	for index := 0; index <= domain.MaxAllowedModels; index++ {
		many = append(many, map[string]string{"provider": "p", "id": "m" + string(rune('a'+index))})
	}
	invalid := []struct {
		name string
		body string
	}{
		{"empty allowedModels", `{"config":{"modelParams":{"allowedModels":[]}}}`},
		{"duplicate allowedModels", `{"config":{"modelParams":{"allowedModels":[{"provider":"p","id":"a"},{"provider":"p","id":"a"}]}}}`},
		{"model ref extra key", `{"config":{"modelParams":{"allowedModels":[{"provider":"p","id":"a","extra":1}]}}}`},
		{"model ref empty provider", `{"config":{"modelParams":{"allowedModels":[{"provider":" ","id":"a"}]}}}`},
		{"model ref too long", `{"config":{"modelParams":{"allowedModels":[{"provider":"` + strings.Repeat("a", 129) + `","id":"a"}]}}}`},
		{"default without allowed", `{"config":{"modelParams":{"defaultModel":{"provider":"p","id":"a"}}}}`},
		{"default not included", `{"config":{"modelParams":{"allowedModels":[{"provider":"p","id":"a"}],"defaultModel":{"provider":"p","id":"b"}}}}`},
	}
	for _, tc := range invalid {
		res := multitenantDo(t, http.MethodPost, server.URL+path, map[string]string{"Authorization": "Bearer " + adminToken}, tc.body)
		if res.status != http.StatusBadRequest {
			t.Fatalf("%s status=%d body=%s, want 400", tc.name, res.status, res.body)
		}
		if !bytes.Contains(res.body, []byte(`"error":"invalid modelParams: `)) {
			t.Fatalf("%s body=%s, want invalid modelParams error", tc.name, res.body)
		}
	}
	tooMany, err := json.Marshal(map[string]any{"config": map[string]any{"modelParams": map[string]any{"allowedModels": many}}})
	if err != nil {
		t.Fatal(err)
	}
	if res := multitenantDo(t, http.MethodPost, server.URL+path, map[string]string{"Authorization": "Bearer " + adminToken}, string(tooMany)); res.status != http.StatusBadRequest ||
		!bytes.Contains(res.body, []byte(`"error":"invalid modelParams: `)) {
		t.Fatalf("too many allowedModels status=%d body=%s", res.status, res.body)
	}

	// Valid revision with custom modelParams property persists canonical config.
	var created struct {
		Revision domain.ConfigRevision `json:"revision"`
	}
	call(t, server.URL, "POST", path, adminToken, map[string]any{
		"revisionId": "rev-models",
		"config": map[string]any{
			"prompt": "model selection",
			"modelParams": map[string]any{
				"allowedModels": []map[string]string{{"provider": "p", "id": "a"}, {"provider": "q", "id": "b"}},
				"defaultModel":  map[string]string{"provider": "q", "id": "b"},
				"caller":        "kept",
			},
		},
	}, 201, &created)
	if !strings.Contains(string(created.Revision.Config), `"caller":"kept"`) {
		t.Fatalf("custom modelParams property dropped: %s", created.Revision.Config)
	}
	call(t, server.URL, "POST", path+"/rev-models/activate", adminToken, nil, 200, &created)
	if created.Revision.Status != "active" {
		t.Fatalf("activated revision = %+v", created.Revision)
	}
}

func TestModelSelectionCatalogAdmissionFingerprintIntegration(t *testing.T) {
	ctx, db, conn := setupNotifyTest(t)
	runtime := &modelSelectionRuntime{}
	server := newModelSelectionServer(t, db, runtime)
	agent := register(t, server.URL, "integration", "model-admission-agent")
	modelA := domain.ModelRef{Provider: "p", ID: "a"}
	modelB := domain.ModelRef{Provider: "q", ID: "b"}
	activateModelRevision(t, server.URL, agent.Agent.ID, "rev-models", map[string]any{
		"allowedModels": []map[string]string{modelRefJSON(modelA), modelRefJSON(modelB)},
		"defaultModel":  modelRefJSON(modelB),
	})
	modelsPath := "/v1/agents/" + agent.Agent.ID.String() + "/models"
	requestsPath := "/v1/agents/" + agent.Agent.ID.String() + "/requests"

	catalog := func() (bool, []domain.ModelRef, *domain.ModelRef) {
		t.Helper()
		var response struct {
			Selectable bool              `json:"selectable"`
			Models     []domain.ModelRef `json:"models"`
			Default    *domain.ModelRef  `json:"default"`
		}
		call(t, server.URL, "GET", modelsPath, testAPIToken, nil, 200, &response)
		return response.Selectable, response.Models, response.Default
	}
	if selectable, models, defaultModel := catalog(); selectable || len(models) != 0 || defaultModel != nil {
		t.Fatalf("catalog without capability = selectable:%v models:%+v default:%+v", selectable, models, defaultModel)
	}
	runtime.setCapabilities(actor.Capabilities{Features: actor.CapabilitiesFeatures{ModelSelection: true}})
	selectable, models, defaultModel := catalog()
	if !selectable || len(models) != 2 || models[0] != modelA || models[1] != modelB ||
		defaultModel == nil || *defaultModel != modelB {
		t.Fatalf("catalog with capability = selectable:%v models:%+v default:%+v", selectable, models, defaultModel)
	}

	post := func(body map[string]any, status int) map[string]any {
		t.Helper()
		raw, err := json.Marshal(body)
		if err != nil {
			t.Fatal(err)
		}
		res := multitenantDo(t, http.MethodPost, server.URL+requestsPath, map[string]string{"Authorization": "Bearer " + testAPIToken}, string(raw))
		if res.status != status {
			t.Fatalf("POST request status=%d want=%d body=%s", res.status, status, res.body)
		}
		var decoded map[string]any
		if len(res.body) > 0 {
			if err := json.Unmarshal(res.body, &decoded); err != nil {
				t.Fatal(err)
			}
		}
		return decoded
	}

	// Invalid model shapes and disallowed models.
	for _, model := range []any{"p/a", nil, map[string]any{"provider": "p", "id": "a", "extra": 1}, map[string]any{"provider": " ", "id": "a"}} {
		got := post(map[string]any{"prompt": "hi", "model": model}, http.StatusBadRequest)
		if got["error"] != "invalid model" {
			t.Fatalf("invalid model %#v error = %#v", model, got["error"])
		}
	}
	if got := post(map[string]any{"prompt": "hi", "model": map[string]string{"provider": "p", "id": "z"}}, http.StatusBadRequest); got["error"] != "model not allowed" {
		t.Fatalf("disallowed model error = %#v", got["error"])
	}

	explicitRes := post(map[string]any{"requestId": "explicit", "prompt": "hi", "model": modelRefJSON(modelA)}, http.StatusAccepted)
	explicitRequest := decodeRequestObject(t, explicitRes)
	if explicitRequest.Model == nil || *explicitRequest.Model != modelA || explicitRes["created"] != true {
		t.Fatalf("explicit response = %+v raw=%#v", explicitRequest, explicitRes)
	}
	// Replay with same model returns the original request.
	replayRes := post(map[string]any{"requestId": "explicit", "prompt": "hi", "model": modelRefJSON(modelA)}, http.StatusAccepted)
	replayRequest := decodeRequestObject(t, replayRes)
	if replayRequest.ID != explicitRequest.ID || replayRes["created"] != false {
		t.Fatalf("replay response = %+v created=%#v", replayRequest, replayRes["created"])
	}
	// Same requestId + different model is a fingerprint mismatch.
	if got := post(map[string]any{"requestId": "explicit", "prompt": "hi", "model": modelRefJSON(modelB)}, http.StatusConflict); got["error"] == "" {
		t.Fatalf("model mismatch response = %#v", got)
	}

	// Absent model resolves to the revision default.
	defaultRes := post(map[string]any{"requestId": "default", "prompt": "hi"}, http.StatusAccepted)
	defaultRequest := decodeRequestObject(t, defaultRes)
	if defaultRequest.Model == nil || *defaultRequest.Model != modelB {
		t.Fatalf("default model request = %+v", defaultRequest)
	}

	var stored []byte
	if err := conn.QueryRow(ctx, `SELECT model FROM vela.agent_requests WHERE id=$1`, explicitRequest.ID).Scan(&stored); err != nil {
		t.Fatal(err)
	}
	var storedRef domain.ModelRef
	if err := json.Unmarshal(stored, &storedRef); err != nil || storedRef != modelA {
		t.Fatalf("persisted model = %s (%v), want %+v", stored, err, modelA)
	}
	var detail struct {
		Request map[string]json.RawMessage `json:"request"`
	}
	call(t, server.URL, "GET", "/v1/requests/"+explicitRequest.ID.String(), testAPIToken, nil, 200, &detail)
	if string(detail.Request["model"]) != `{"provider":"p","id":"a"}` {
		t.Fatalf("detail request.model = %s", detail.Request["model"])
	}

	// Natural-key replay is checked before model validation and capability gating.
	runtime.setCapabilities(actor.Capabilities{})
	replayWithoutCapability := post(map[string]any{"requestId": "explicit", "prompt": "hi", "model": modelRefJSON(modelA)}, http.StatusAccepted)
	if replayRequest := decodeRequestObject(t, replayWithoutCapability); replayRequest.ID != explicitRequest.ID ||
		replayWithoutCapability["created"] != false {
		t.Fatalf("replay after capability loss = %+v created=%#v", replayRequest, replayWithoutCapability["created"])
	}
	if got := post(map[string]any{"requestId": "explicit", "prompt": "hi", "model": map[string]string{"provider": "p", "id": "z"}}, http.StatusConflict); got["error"] == "" {
		t.Fatalf("replay with different model response = %#v", got)
	}

	// Capability loss rejects explicit model selection and drops default.
	if got := post(map[string]any{"requestId": "unsupported", "prompt": "hi", "model": modelRefJSON(modelA)}, http.StatusBadRequest); got["error"] != "model selection not supported" {
		t.Fatalf("capability loss error = %#v", got["error"])
	}
	noDefaultRes := post(map[string]any{"requestId": "nodefault", "prompt": "hi"}, http.StatusAccepted)
	if req := decodeRequestObject(t, noDefaultRes); req.Model != nil {
		t.Fatalf("request without capability persisted default model: %+v", req)
	}
}

func decodeRequestObject(t *testing.T, response map[string]any) domain.Request {
	t.Helper()
	raw, err := json.Marshal(response["request"])
	if err != nil {
		t.Fatal(err)
	}
	var request domain.Request
	if err := json.Unmarshal(raw, &request); err != nil {
		t.Fatal(err)
	}
	return request
}

type staticDispatchStream struct {
	mu       sync.Mutex
	messages []stream.Message
	acks     []string
}

func (s *staticDispatchStream) Claim(context.Context, time.Duration, string, int64) ([]stream.Message, string, error) {
	return nil, "0-0", nil
}

func (s *staticDispatchStream) Read(ctx context.Context, _ time.Duration, _ int64) ([]stream.Message, error) {
	s.mu.Lock()
	if len(s.messages) > 0 {
		messages := s.messages
		s.messages = nil
		s.mu.Unlock()
		return messages, nil
	}
	s.mu.Unlock()
	<-ctx.Done()
	return nil, ctx.Err()
}

func (s *staticDispatchStream) Ack(_ context.Context, id string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.acks = append(s.acks, id)
	return nil
}

func dispatchOneModelRequest(t *testing.T, ctx context.Context, db *store.Store, runtime *modelSelectionRuntime, requestID uuid.UUID) {
	t.Helper()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	queue := &staticDispatchStream{messages: []stream.Message{{
		ID: "1-0", Values: map[string]any{"aggregate_id": requestID.String()},
	}}}
	runCtx, cancel := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() {
		done <- (&worker.Dispatcher{
			Store: db, Stream: queue, Resolver: modelSelectionResolver{runtime: runtime},
			MinIdle: time.Second, Logger: logger,
		}).Run(runCtx)
	}()
	eventually(t, 5*time.Second, func() bool {
		current, err := db.GetRequestByID(ctx, requestID)
		return err == nil && current.Status == "admitted"
	})
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("dispatcher stopped: %v", err)
	}
}

func TestModelSelectionDispatchBodyIntegration(t *testing.T) {
	ctx, db, _ := setupNotifyTest(t)
	runtime := &modelSelectionRuntime{}
	server := newModelSelectionServer(t, db, runtime)
	agent := register(t, server.URL, "integration", "model-dispatch-agent")
	model := &domain.ModelRef{Provider: "p", ID: "a"}

	runtime.setCapabilities(actor.Capabilities{Features: actor.CapabilitiesFeatures{ModelSelection: true}})
	first, created, err := db.CreateRequest(ctx, "integration", agent.Agent.ID, "model-capable", "default", "hello", model)
	if err != nil || !created {
		t.Fatalf("create model request created=%v err=%v", created, err)
	}
	dispatchOneModelRequest(t, ctx, db, runtime, first.ID)
	if runtime.submissionCount() != 1 || !domain.ModelRefEqual(runtime.submission(0).Model, model) {
		t.Fatalf("capable dispatch submission = %+v", runtime.submission(0))
	}

	runtime.setCapabilities(actor.Capabilities{})
	second, created, err := db.CreateRequest(ctx, "integration", agent.Agent.ID, "model-incapable", "default", "hello", model)
	if err != nil || !created {
		t.Fatalf("create second request created=%v err=%v", created, err)
	}
	dispatchOneModelRequest(t, ctx, db, runtime, second.ID)
	if runtime.submissionCount() != 2 || runtime.submission(1).Model != nil {
		t.Fatalf("incapable dispatch submission = %+v", runtime.submission(1))
	}
}

func TestSubagentChildModelDoesNotInheritParentIntegration(t *testing.T) {
	ctx, db, conn := setupNotifyTest(t)
	server := newConfigRevisionServer(t, ctx, db, nil, nil)
	agentParent := register(t, server.URL, "integration", "model-subagent-parent")
	agentPlain := register(t, server.URL, "integration", "model-subagent-plain")
	agentDefault := register(t, server.URL, "integration", "model-subagent-default")
	createRevision(t, server.URL, agentParent.Agent.ID, map[string]any{
		"revisionId": "rev-parent-alias",
		"config": map[string]any{"subagents": map[string]string{
			"plain": agentPlain.Agent.ID.String(), "defaulted": agentDefault.Agent.ID.String(),
		}},
	}, 201)
	call(t, server.URL, "POST", revisionPath("integration", agentParent.Agent.ID)+"/rev-parent-alias/activate", adminToken, nil, 200, nil)
	defaultModel := domain.ModelRef{Provider: "q", ID: "child-default"}
	activateModelRevision(t, server.URL, agentDefault.Agent.ID, "rev-child", map[string]any{
		"allowedModels": []map[string]string{modelRefJSON(defaultModel)},
		"defaultModel":  modelRefJSON(defaultModel),
	})

	parentModel := &domain.ModelRef{Provider: "p", ID: "parent-model"}
	parent, created, err := db.CreateRequest(ctx, "integration", agentParent.Agent.ID, "model-parent", "default", "parent prompt", parentModel)
	if err != nil || !created {
		t.Fatalf("create parent created=%v err=%v", created, err)
	}
	if _, err := conn.Exec(ctx, `UPDATE vela.agent_requests SET status='admitted', actor_submission_id=900 WHERE id=$1`, parent.ID); err != nil {
		t.Fatal(err)
	}
	issued := dbClock(t, ctx, conn)
	observeAt(t, ctx, db, conn, parent.ID, 900, issued,
		subagentPending("p-plain", "plain", "plain child"),
		subagentPending("p-defaulted", "defaulted", "default child"))

	plainWait := loadSubagentWait(t, ctx, conn, subagentWaitID(t, ctx, conn, parent.ID, "p-plain"))
	defaultWait := loadSubagentWait(t, ctx, conn, subagentWaitID(t, ctx, conn, parent.ID, "p-defaulted"))
	if !plainWait.ChildRequestID.Valid || !defaultWait.ChildRequestID.Valid {
		t.Fatalf("child requests missing: plain=%+v defaulted=%+v", plainWait, defaultWait)
	}
	var plainModel, defaultStored []byte
	if err := conn.QueryRow(ctx, `SELECT model FROM vela.agent_requests WHERE id=$1`, plainWait.ChildRequestID.UUID).Scan(&plainModel); err != nil {
		t.Fatal(err)
	}
	if len(bytes.TrimSpace(plainModel)) > 0 && string(bytes.TrimSpace(plainModel)) != "null" {
		t.Fatalf("plain child inherited parent model: %s", plainModel)
	}
	if err := conn.QueryRow(ctx, `SELECT model FROM vela.agent_requests WHERE id=$1`, defaultWait.ChildRequestID.UUID).Scan(&defaultStored); err != nil {
		t.Fatal(err)
	}
	var storedRef domain.ModelRef
	if err := json.Unmarshal(defaultStored, &storedRef); err != nil || storedRef != defaultModel {
		t.Fatalf("defaulted child model = %s (%v), want %+v", defaultStored, err, defaultModel)
	}
}
