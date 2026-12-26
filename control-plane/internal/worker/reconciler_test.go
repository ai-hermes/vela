package worker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/actor"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/google/uuid"
)

type reconcileStoreStub struct {
	requests  []domain.Request
	mu        sync.Mutex
	staged    []domain.SettleRequestInput
	bypassed  []domain.SettleRequestInput
	completed []uuid.UUID
	failed    []failedRecord
	observed  []domain.RequestObservation
	opened    []domain.OpenedWait
}

type failedRecord struct {
	id      uuid.UUID
	result  json.RawMessage
	message string
	harvest json.RawMessage
}

func (s *reconcileStoreStub) ListAdmitted(_ context.Context, after uuid.UUID, limit int) ([]domain.Request, error) {
	var result []domain.Request
	for _, r := range s.requests {
		if r.ID.String() > after.String() && len(result) < limit {
			result = append(result, r)
		}
	}
	return result, nil
}
func (s *reconcileStoreStub) ObserveRequest(_ context.Context, observation domain.RequestObservation) (domain.ObservationResult, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.observed = append(s.observed, observation)
	return domain.ObservationResult{Applied: true, Opened: append([]domain.OpenedWait(nil), s.opened...)}, nil
}
func (s *reconcileStoreStub) StageRequestSettlement(_ context.Context, input domain.SettleRequestInput, _ time.Duration) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.staged = append(s.staged, input)
	s.settle(input, nil)
	return nil
}
func (s *reconcileStoreStub) SettleRequestWithHarvest(_ context.Context, input domain.SettleRequestInput, harvest json.RawMessage) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.bypassed = append(s.bypassed, input)
	s.settle(input, harvest)
	return nil
}

// ClaimPendingHarvests hands staged inputs to a test Harvester. The stub
// already recorded the terminal transition when staging, so completion only
// needs to report success.
func (s *reconcileStoreStub) ClaimPendingHarvests(_ context.Context, owner string, _ time.Duration, limit int) ([]domain.HarvestClaim, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	count := len(s.staged)
	if limit > 0 && count > limit {
		count = limit
	}
	claims := make([]domain.HarvestClaim, 0, count)
	for _, input := range s.staged[:count] {
		claims = append(claims, domain.HarvestClaim{
			Request: domain.Request{ID: input.ID}, Settlement: input, LeaseOwner: owner,
		})
	}
	s.staged = s.staged[count:]
	return claims, nil
}

func (s *reconcileStoreStub) CompleteHarvest(_ context.Context, _ domain.HarvestClaim, _ json.RawMessage, _ bool) (bool, error) {
	return true, nil
}

func (s *reconcileStoreStub) ReleaseHarvestClaim(context.Context, domain.HarvestClaim) (bool, error) {
	return true, nil
}

func (s *reconcileStoreStub) settle(input domain.SettleRequestInput, harvest json.RawMessage) {
	if input.Status == "completed" {
		s.completed = append(s.completed, input.ID)
		return
	}
	s.failed = append(s.failed, failedRecord{id: input.ID, result: input.Result, message: input.LastError, harvest: harvest})
	// Mirror a durable store: a failed request is no longer admitted and must
	// not be listed for reconciliation again.
	kept := s.requests[:0]
	for _, r := range s.requests {
		if r.ID != input.ID {
			kept = append(kept, r)
		}
	}
	s.requests = kept
}

type fairResolver struct{ bad uuid.UUID }

func (r fairResolver) Resolve(_ context.Context, req domain.Request) (actor.Runtime, error) {
	if req.BindingID == r.bad {
		return nil, errors.New("offline")
	}
	return doneRuntime{}, nil
}

type doneRuntime struct{}

func (doneRuntime) Ready(context.Context) error { return nil }
func (doneRuntime) Submit(context.Context, string, string, string) (actor.Submission, error) {
	return actor.Submission{}, nil
}
func (doneRuntime) Query(context.Context, int64) (json.RawMessage, string, error) {
	return json.RawMessage(`{"status":"done"}`), "done", nil
}
func TestReconciliationCursorPassesUnavailableFrontPage(t *testing.T) {
	s := &reconcileStoreStub{}
	bad, good := uuid.New(), uuid.New()
	submission := int64(1)
	for i := 1; i <= 101; i++ {
		id := uuid.Nil
		id[15] = byte(i)
		binding := bad
		if i == 101 {
			binding = good
		}
		s.requests = append(s.requests, domain.Request{ID: id, BindingID: binding, ActorSubmissionID: &submission})
	}
	r := &Reconciler{Store: s, Resolver: fairResolver{bad}, Interval: time.Millisecond, Logger: slog.New(slog.NewTextHandler(io.Discard, nil))}
	r.once(context.Background())
	r.once(context.Background())
	if len(s.completed) != 1 || s.completed[0] != s.requests[100].ID {
		t.Fatal("bad front page starved healthy route")
	}
	r.once(context.Background())
	if r.cursor != uuid.Nil {
		t.Fatal("cursor did not wrap")
	}
}

// scriptedRuntime answers per submission ID so one group can mix terminal,
// in-flight, and lost submissions.
type scriptedRuntime struct {
	answers map[int64]scriptedAnswer
	queried []int64
}

type scriptedAnswer struct {
	raw    string
	status string
	err    error
}

func (scriptedRuntime) Ready(context.Context) error { return nil }
func (scriptedRuntime) Submit(context.Context, string, string, string) (actor.Submission, error) {
	return actor.Submission{}, nil
}
func (s *scriptedRuntime) Query(_ context.Context, id int64) (json.RawMessage, string, error) {
	s.queried = append(s.queried, id)
	answer := s.answers[id]
	if answer.err != nil {
		return nil, "", answer.err
	}
	return json.RawMessage(answer.raw), answer.status, nil
}

type harnessConflictRuntime struct{}

func (harnessConflictRuntime) Ready(context.Context) error {
	return fmt.Errorf("%w: requested pi-durable observed openai-agents", actor.ErrHarnessConflict)
}
func (harnessConflictRuntime) Submit(context.Context, string, string, string) (actor.Submission, error) {
	return actor.Submission{}, nil
}
func (harnessConflictRuntime) Query(context.Context, int64) (json.RawMessage, string, error) {
	return nil, "", errors.New("Query must not run after harness conflict")
}

func TestReconcilerFailsAdmittedRequestsOnHarnessConflict(t *testing.T) {
	store := &reconcileStoreStub{}
	binding := uuid.New()
	store.requests = admitted(binding, 11, 12)
	r := newTestReconciler(store, harnessConflictRuntime{})
	r.once(context.Background())
	if len(store.completed) != 0 {
		t.Fatalf("harness conflict completed requests: %v", store.completed)
	}
	if len(store.failed) != 2 {
		t.Fatalf("harness conflict failed %d requests, want 2", len(store.failed))
	}
	for _, failed := range store.failed {
		if !strings.Contains(string(failed.result), `"status":"actor_failed"`) ||
			!strings.Contains(failed.message, "harness") {
			t.Fatalf("unexpected failure record: result=%s message=%q", failed.result, failed.message)
		}
	}
}

func TestReconcilerStagesTerminalRuntimeStates(t *testing.T) {
	store := &reconcileStoreStub{}
	binding := uuid.New()
	store.requests = admitted(binding, 21, 22, 23)
	runtime := &scriptedRuntime{answers: map[int64]scriptedAnswer{
		21: {raw: `{"status":"done"}`, status: "done"},
		22: {raw: `{"status":"unanswered","reason":"nothing_to_answer"}`, status: "unanswered"},
		23: {raw: `{"status":"failed","reason":"boom"}`, status: "failed"},
	}}
	r := newTestReconciler(store, runtime)
	r.once(context.Background())
	if len(store.bypassed) != 0 {
		t.Fatalf("terminal runtime states bypassed harvest: %v", store.bypassed)
	}
	if len(store.staged) != 3 {
		t.Fatalf("staged settlements = %d, want 3", len(store.staged))
	}
	statuses := map[uuid.UUID]string{}
	for _, input := range store.staged {
		statuses[input.ID] = input.Status
	}
	completed, failed := 0, 0
	for _, status := range statuses {
		switch status {
		case "completed":
			completed++
		case "failed":
			failed++
		}
	}
	if completed != 1 || failed != 2 {
		t.Fatalf("staged statuses = %d completed, %d failed; want 1 and 2", completed, failed)
	}
}

func TestReconcilerDirectFailureRecordsUnavailableHarvest(t *testing.T) {
	store := &reconcileStoreStub{}
	binding := uuid.New()
	store.requests = admitted(binding, 31)
	r := newTestReconciler(store, harnessConflictRuntime{})
	r.HarvestSteps = []HarvestStep{&fakeHarvestStep{name: "toolCalls"}}
	r.once(context.Background())
	if len(store.staged) != 0 {
		t.Fatalf("unreachable actor staged harvest: %v", store.staged)
	}
	if len(store.failed) != 1 {
		t.Fatalf("failed requests = %d, want 1", len(store.failed))
	}
	if got := string(store.failed[0].harvest); got != `{"toolCalls":"unavailable"}` {
		t.Fatalf("harvest = %s", got)
	}
}

type fixedRuntimeResolver struct{ runtime actor.Runtime }

func (r fixedRuntimeResolver) Resolve(context.Context, domain.Request) (actor.Runtime, error) {
	return r.runtime, nil
}

func newTestReconciler(store ReconcileStore, runtime actor.Runtime) *Reconciler {
	return &Reconciler{
		Store: store, Resolver: fixedRuntimeResolver{runtime},
		Interval: time.Millisecond, Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	}
}

func admitted(binding uuid.UUID, submissions ...int64) []domain.Request {
	requests := make([]domain.Request, 0, len(submissions))
	for _, submission := range submissions {
		id := submission
		requests = append(requests, domain.Request{
			ID: uuid.New(), BindingID: binding, ActorSubmissionID: &id,
			IssuedAt: time.Now().UTC(),
		})
	}
	return requests
}

func TestUnansweredSubmissionFailsRequestWithoutLeakingDetail(t *testing.T) {
	binding := uuid.New()
	requests := admitted(binding, 1, 2)
	store := &reconcileStoreStub{}
	runtime := &scriptedRuntime{answers: map[int64]scriptedAnswer{
		1: {raw: `{"status":"unanswered","reason":"nothing_to_answer","detail":{"internalPath":"/etc/secret"}}`, status: "unanswered"},
		2: {raw: `{"status":"done"}`, status: "done"},
	}}
	r := newTestReconciler(store, runtime)

	r.reconcileGroup(context.Background(), requests)

	if len(store.failed) != 1 || store.failed[0].id != requests[0].ID {
		t.Fatalf("unanswered submission was not failed: %+v", store.failed)
	}
	failure := store.failed[0]
	if !strings.Contains(failure.message, "nothing_to_answer") {
		t.Fatalf("failure message lost the reason: %q", failure.message)
	}
	if strings.Contains(string(failure.result), "internalPath") || strings.Contains(string(failure.result), "detail") {
		t.Fatalf("tenant-visible result leaked Actor detail: %s", failure.result)
	}
	if len(store.completed) != 1 || store.completed[0] != requests[1].ID {
		t.Fatal("a later request in the same binding was not reconciled")
	}
}

func TestUnknownSubmissionDoesNotStallItsBinding(t *testing.T) {
	binding := uuid.New()
	requests := admitted(binding, 1, 2)
	store := &reconcileStoreStub{}
	runtime := &scriptedRuntime{answers: map[int64]scriptedAnswer{
		1: {err: actor.ErrSubmissionNotFound},
		2: {raw: `{"status":"done"}`, status: "done"},
	}}
	r := newTestReconciler(store, runtime)
	r.NotFoundLimit = 2

	r.reconcileGroup(context.Background(), requests)
	if len(store.failed) != 0 {
		t.Fatalf("first miss failed the request too early: %+v", store.failed)
	}
	if len(store.completed) != 1 || store.completed[0] != requests[1].ID {
		t.Fatal("unknown submission stalled the rest of its binding")
	}

	r.reconcileGroup(context.Background(), requests)
	if len(store.failed) != 1 || store.failed[0].id != requests[0].ID {
		t.Fatalf("repeated miss did not fail the request: %+v", store.failed)
	}
	if !strings.Contains(store.failed[0].message, "no longer has this submission") {
		t.Fatalf("unexpected failure message: %q", store.failed[0].message)
	}
}

func TestTransportErrorStillStopsTheGroup(t *testing.T) {
	binding := uuid.New()
	requests := admitted(binding, 1, 2)
	store := &reconcileStoreStub{}
	runtime := &scriptedRuntime{answers: map[int64]scriptedAnswer{
		1: {err: errors.New("actor query returned 503")},
		2: {raw: `{"status":"done"}`, status: "done"},
	}}
	r := newTestReconciler(store, runtime)

	r.reconcileGroup(context.Background(), requests)

	if len(runtime.queried) != 1 {
		t.Fatalf("broken Actor was queried %d times, want 1", len(runtime.queried))
	}
	if len(store.completed) != 0 || len(store.failed) != 0 {
		t.Fatal("broken Actor settled requests")
	}
}

func TestInFlightSubmissionKeepsWaiting(t *testing.T) {
	binding := uuid.New()
	requests := admitted(binding, 1)
	store := &reconcileStoreStub{}
	runtime := &scriptedRuntime{answers: map[int64]scriptedAnswer{
		1: {raw: `{"status":"placed"}`, status: "placed"},
	}}
	r := newTestReconciler(store, runtime)

	r.reconcileGroup(context.Background(), requests)

	if len(store.completed) != 0 || len(store.failed) != 0 {
		t.Fatal("an in-flight submission was settled")
	}
}

func TestOversizeResponseFailsRequestAndContinuesBinding(t *testing.T) {
	binding := uuid.New()
	requests := admitted(binding, 1, 2)
	store := &reconcileStoreStub{requests: append([]domain.Request(nil), requests...)}
	runtime := &scriptedRuntime{answers: map[int64]scriptedAnswer{
		1: {err: fmt.Errorf("%w: 512 bytes", actor.ErrResponseTooLarge)},
		2: {raw: `{"status":"done"}`, status: "done"},
	}}
	r := newTestReconciler(store, runtime)

	r.reconcileGroup(context.Background(), requests)

	if len(store.failed) != 1 || store.failed[0].id != requests[0].ID {
		t.Fatalf("oversize submission was not failed: %+v", store.failed)
	}
	failure := store.failed[0]
	if !strings.Contains(string(failure.result), "actor_failed") ||
		failure.message != "actor response exceeded limit" {
		t.Fatalf("unexpected oversize failure: result=%s message=%q", failure.result, failure.message)
	}
	if len(store.completed) != 1 || store.completed[0] != requests[1].ID {
		t.Fatal("oversize response stalled the rest of its binding")
	}
	if len(runtime.queried) != 2 || runtime.queried[0] != 1 || runtime.queried[1] != 2 {
		t.Fatalf("queries = %v, want [1 2] exactly once each", runtime.queried)
	}

	// The failed request is terminal: the store no longer admits it, so a
	// later pass must not query it again.
	runtime.queried = nil
	r.reconcileGroup(context.Background(), store.requests)
	if len(runtime.queried) != 1 || runtime.queried[0] != 2 {
		t.Fatalf("terminal request was queried again: %v", runtime.queried)
	}
}

func TestReconcilerObservesPendingInputsFromCurrentGET(t *testing.T) {
	binding := uuid.New()
	requests := admitted(binding, 41)
	store := &reconcileStoreStub{}
	runtime := &scriptedRuntime{answers: map[int64]scriptedAnswer{
		41: {
			raw:    `{"status":"placed","pendingInputs":[{"id":"pi_1","kind":"tool_approval","callId":"call_1","name":"bash","arguments":{"command":"ls"},"summary":"approve","expiresAt":1700000000000}]}`,
			status: "placed",
		},
	}}
	r := newTestReconciler(store, runtime)

	r.reconcileGroup(context.Background(), requests)

	if len(store.observed) != 1 {
		t.Fatalf("observed %d observations, want 1", len(store.observed))
	}
	observation := store.observed[0]
	if observation.RequestID != requests[0].ID || observation.SubmissionID != 41 ||
		observation.RuntimeState != "" || !observation.IssuedAt.Equal(requests[0].IssuedAt) {
		t.Fatalf("unexpected observation: %+v", observation)
	}
	if len(observation.PendingInputs) != 1 {
		t.Fatalf("pending inputs = %d, want 1", len(observation.PendingInputs))
	}
	pending := observation.PendingInputs[0]
	if pending.ID != "pi_1" || pending.Kind != "tool_approval" || pending.CallID != "call_1" ||
		pending.Name != "bash" || pending.Summary != "approve" ||
		!strings.Contains(string(pending.Arguments), `"command":"ls"`) {
		t.Fatalf("unexpected pending input: %+v", pending)
	}
	if len(store.completed) != 0 || len(store.failed) != 0 {
		t.Fatal("pending submission was settled")
	}
}

// v2 §4.1 GET state is optional on non-terminal submissions; only an
// explicit well-known value is forwarded to the store.
func TestReconcilerUsesExplicitGETStateWhenProvided(t *testing.T) {
	binding := uuid.New()
	requests := admitted(binding, 42)
	store := &reconcileStoreStub{}
	runtime := &scriptedRuntime{answers: map[int64]scriptedAnswer{
		42: {
			raw:    `{"status":"placed","state":"interrupted","pendingInputs":[{"id":"pi_1","kind":"tool_approval"}]}`,
			status: "placed",
		},
	}}
	r := newTestReconciler(store, runtime)

	r.reconcileGroup(context.Background(), requests)

	if len(store.observed) != 1 {
		t.Fatalf("observed %d observations, want 1", len(store.observed))
	}
	observation := store.observed[0]
	if observation.RuntimeState != "interrupted" || !observation.IssuedAt.Equal(requests[0].IssuedAt) {
		t.Fatalf("unexpected observation: %+v", observation)
	}
}

func TestReconcilerObservesAbsentPendingInputsAndSkipsTerminal(t *testing.T) {
	binding := uuid.New()
	requests := admitted(binding, 51, 52)
	store := &reconcileStoreStub{}
	runtime := &scriptedRuntime{answers: map[int64]scriptedAnswer{
		51: {raw: `{"status":"placed"}`, status: "placed"},
		52: {raw: `{"status":"done"}`, status: "done"},
	}}
	r := newTestReconciler(store, runtime)

	r.reconcileGroup(context.Background(), requests)

	if len(store.observed) != 1 {
		t.Fatalf("observed %d observations, want 1", len(store.observed))
	}
	observation := store.observed[0]
	if observation.RequestID != requests[0].ID || observation.RuntimeState != "" ||
		len(observation.PendingInputs) != 0 || !observation.IssuedAt.Equal(requests[0].IssuedAt) {
		t.Fatalf("unexpected observation: %+v", observation)
	}
	if len(store.completed) != 1 || store.completed[0] != requests[1].ID {
		t.Fatalf("terminal request not completed: %+v", store.completed)
	}
}

func TestReconcilerAuditsOpenedWaitsWithoutArguments(t *testing.T) {
	binding := uuid.New()
	requests := admitted(binding, 61)
	requests[0].TenantID = "tenant-a"
	requests[0].AgentID = uuid.New()
	waitID := uuid.New()
	store := &reconcileStoreStub{opened: []domain.OpenedWait{{
		ID: waitID, PendingID: "pi_secret", Kind: "tool_approval", Name: "bash",
	}}}
	runtime := &scriptedRuntime{answers: map[int64]scriptedAnswer{
		61: {
			raw:    `{"status":"placed","pendingInputs":[{"id":"pi_secret","kind":"tool_approval","name":"bash","arguments":{"command":"secret-argument-value"}}]}`,
			status: "placed",
		},
	}}
	var logs strings.Builder
	r := &Reconciler{
		Store: store, Resolver: fixedRuntimeResolver{runtime},
		Interval: time.Millisecond, Logger: slog.New(slog.NewJSONHandler(&logs, nil)),
	}

	r.reconcileGroup(context.Background(), requests)

	output := logs.String()
	for _, want := range []string{
		`"audit":true`, `"audit_event":"request.wait.open"`, `"audit_result":"success"`,
		`"tenant_id":"tenant-a"`, `"agent_id":"` + requests[0].AgentID.String() + `"`,
		`"request_id":"` + requests[0].ID.String() + `"`, `"wait_id":"` + waitID.String() + `"`,
		`"pending_id":"pi_secret"`, `"kind":"tool_approval"`, `"name":"bash"`,
	} {
		if !strings.Contains(output, want) {
			t.Fatalf("audit log missing %s: %s", want, output)
		}
	}
	if strings.Contains(output, "secret-argument-value") || strings.Contains(output, "arguments") {
		t.Fatalf("audit log leaked wait arguments: %s", output)
	}
}
