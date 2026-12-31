package worker

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"slices"
	"testing"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/actor"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/ai-hermes/vela/control-plane/internal/stream"
	"github.com/google/uuid"
)

type fenceTestStore struct {
	binding domain.Binding
	record  domain.AggregateBindingRecord
	events  *[]string
}

func (s *fenceTestStore) GetBinding(context.Context, uuid.UUID) (domain.Binding, error) {
	return s.binding, nil
}

func (s *fenceTestStore) TouchAggregateActivity(context.Context, string, uuid.UUID, string, uuid.UUID) (bool, error) {
	*s.events = append(*s.events, "touch")
	return s.record.State == "active", nil
}

func (s *fenceTestStore) GetAggregateBinding(context.Context, string, uuid.UUID, string) (domain.AggregateBindingRecord, error) {
	*s.events = append(*s.events, "inspect")
	return s.record, nil
}

type fenceTestResumer struct {
	events *[]string
	store  *fenceTestStore
	calls  int
}

func (r *fenceTestResumer) ResumeAggregate(context.Context, string, uuid.UUID, string) error {
	r.calls++
	*r.events = append(*r.events, "resume")
	if r.store != nil {
		r.store.record.State = "active"
	}
	return nil
}

func (r *fenceTestResumer) RecoverAggregate(context.Context, string, uuid.UUID, string) error {
	*r.events = append(*r.events, "recover")
	return nil
}

type fenceOrderRuntime struct {
	events      *[]string
	inputErr    error
	readyErr    error
	submitCalls int
	inputCalls  int
}

func (r *fenceOrderRuntime) Ready(context.Context) error {
	*r.events = append(*r.events, "ready")
	return r.readyErr
}
func (r *fenceOrderRuntime) Submit(context.Context, actor.SubmitRequest) (actor.Submission, error) {
	r.submitCalls++
	*r.events = append(*r.events, "submit")
	return actor.Submission{SubmissionID: 7, RequestID: "req"}, nil
}
func (r *fenceOrderRuntime) Query(context.Context, int64) (json.RawMessage, string, error) {
	return nil, "", errors.New("not used")
}
func (r *fenceOrderRuntime) Input(_ context.Context, submissionID int64, _ actor.InputRequest) (actor.InputResult, error) {
	r.inputCalls++
	*r.events = append(*r.events, "input")
	if r.inputErr != nil {
		return actor.InputResult{}, r.inputErr
	}
	return actor.InputResult{SubmissionID: submissionID, InputID: "in-1", Accepted: true}, nil
}
func (r *fenceOrderRuntime) Cancel(context.Context, int64, string) (actor.CancelResult, error) {
	*r.events = append(*r.events, "cancel")
	return actor.CancelResult{State: "aborted"}, nil
}

func fenceWaitFixture(store *fenceTestStore) (domain.RequestWait, domain.Request) {
	waitID := uuid.New()
	pending, kind := "pi_1", "approve"
	submission := int64(9)
	wait := domain.RequestWait{
		ID: waitID, PendingID: &pending, ResolutionKind: &kind,
		Resolution: json.RawMessage(`{}`), SubmissionID: &submission,
	}
	request := domain.Request{
		ID: uuid.New(), TenantID: "tenant", AgentID: uuid.New(), BindingID: store.binding.ID,
		Status: "admitted", ActorSubmissionID: &submission,
	}
	return wait, request
}

func newFenceStore(state string, events *[]string) *fenceTestStore {
	binding := domain.Binding{ID: uuid.New(), AggregateID: "agg-1"}
	bindingID := binding.ID
	return &fenceTestStore{
		binding: binding,
		record: domain.AggregateBindingRecord{
			TenantID: "tenant", AggregateID: "agg-1", State: state, ActiveBindingID: &bindingID,
		},
		events: events,
	}
}

type emergencyDispatchStore struct {
	*dispatchStoreStub
	*fenceTestStore
	covered func() bool
}

func (s emergencyDispatchStore) GetBinding(ctx context.Context, id uuid.UUID) (domain.Binding, error) {
	return s.fenceTestStore.GetBinding(ctx, id)
}

func (s emergencyDispatchStore) EmergencyCancellationPending(context.Context, domain.Request) (bool, error) {
	return s.covered(), nil
}

func TestDispatcherChecksEmergencyCutoffBeforeDedicatedActorOperations(t *testing.T) {
	for _, tc := range []struct {
		name, state string
		checks      int
		events      []string
	}{
		{name: "covered hibernated request never wakes Actor", state: "suspended", checks: 1, events: []string{"cutoff"}},
		{name: "switch set during failed readiness prevents recovery", state: "active", checks: 2, events: []string{"cutoff", "touch", "ready", "cutoff"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var events []string
			fence := newFenceStore(tc.state, &events)
			request := domain.Request{ID: uuid.New(), BindingID: fence.binding.ID, Status: "queued"}
			checks := 0
			store := emergencyDispatchStore{
				dispatchStoreStub: &dispatchStoreStub{request: request},
				fenceTestStore:    fence,
				covered: func() bool {
					events = append(events, "cutoff")
					checks++
					return checks >= tc.checks
				},
			}
			queue := &dispatchStreamStub{}
			runtime := &fenceOrderRuntime{events: &events, readyErr: errors.New("actor unavailable")}
			dispatcher := testDispatcher(store, queue, runtime)
			dispatcher.Resumer = &fenceTestResumer{events: &events, store: fence}
			dispatcher.process(context.Background(), stream.Message{
				ID: "1-0", Values: map[string]any{"aggregate_id": request.ID.String()},
			})
			if !slices.Equal(events, tc.events) || !slices.Equal(queue.acks, []string{"1-0"}) || store.dispatchCalls != 0 {
				t.Fatalf("events = %v, want %v; ACKs = %v; dispatch failures = %d", events, tc.events, queue.acks, store.dispatchCalls)
			}
		})
	}
}

func TestSubmissionInputHandlerFenceOrderAndStates(t *testing.T) {
	t.Run("active touches before ready and input and refreshes after success", func(t *testing.T) {
		events := []string{}
		store := newFenceStore("active", &events)
		runtime := &fenceOrderRuntime{events: &events}
		handler := SubmissionInputHandler{Store: store, Resolver: waitTestResolver{runtime: runtime}, Resumer: &fenceTestResumer{events: &events}}
		wait, request := fenceWaitFixture(store)
		if err := handler.Deliver(context.Background(), wait, request); err != nil {
			t.Fatal(err)
		}
		want := []string{"touch", "ready", "input", "touch"}
		if len(events) != len(want) {
			t.Fatalf("events = %v, want %v", events, want)
		}
		for i := range want {
			if events[i] != want[i] {
				t.Fatalf("events = %v, want %v", events, want)
			}
		}
	})

	t.Run("suspended resumes before ready and input", func(t *testing.T) {
		events := []string{}
		store := newFenceStore("suspended", &events)
		runtime := &fenceOrderRuntime{events: &events}
		resumer := &fenceTestResumer{events: &events, store: store}
		handler := SubmissionInputHandler{Store: store, Resolver: waitTestResolver{runtime: runtime}, Resumer: resumer}
		wait, request := fenceWaitFixture(store)
		if err := handler.Deliver(context.Background(), wait, request); err != nil {
			t.Fatal(err)
		}
		want := []string{"touch", "inspect", "resume", "ready", "input", "touch"}
		if len(events) != len(want) {
			t.Fatalf("events = %v, want %v", events, want)
		}
		for i := range want {
			if events[i] != want[i] {
				t.Fatalf("events = %v, want %v", events, want)
			}
		}
		if resumer.calls != 1 || runtime.inputCalls != 1 {
			t.Fatalf("resume calls=%d input calls=%d", resumer.calls, runtime.inputCalls)
		}
	})

	t.Run("suspending defers without runtime call", func(t *testing.T) {
		events := []string{}
		store := newFenceStore("suspending", &events)
		runtime := &fenceOrderRuntime{events: &events}
		resumer := &fenceTestResumer{events: &events, store: store}
		handler := SubmissionInputHandler{Store: store, Resolver: waitTestResolver{runtime: runtime}, Resumer: resumer}
		wait, request := fenceWaitFixture(store)
		err := handler.Deliver(context.Background(), wait, request)
		if !errors.Is(err, ErrAggregateSuspending) {
			t.Fatalf("error = %v, want ErrAggregateSuspending", err)
		}
		if len(events) != 2 || events[0] != "touch" || events[1] != "inspect" {
			t.Fatalf("events = %v, want only touch+inspect", events)
		}
		if resumer.calls != 0 {
			t.Fatalf("suspending called resume %d times", resumer.calls)
		}
	})

	t.Run("immediate delivery never wakes a fenced aggregate", func(t *testing.T) {
		for _, state := range []string{"suspended", "suspending", "config_switching"} {
			events := []string{}
			store := newFenceStore(state, &events)
			runtime := &fenceOrderRuntime{events: &events}
			resumer := &fenceTestResumer{events: &events, store: store}
			handler := SubmissionInputHandler{Store: store, Resolver: waitTestResolver{runtime: runtime}, Resumer: resumer}
			submission := int64(9)
			request := domain.Request{
				ID: uuid.New(), TenantID: "tenant", AgentID: uuid.New(), BindingID: store.binding.ID,
				Status: "admitted", ActorSubmissionID: &submission,
			}
			_, _, err := handler.DeliverInputImmediate(context.Background(), request, submission, actor.InputRequest{
				IdempotencyKey: "cpi:test", Kind: "message", Payload: []byte(`{"text":"hi"}`),
			})
			if !errors.Is(err, actor.ErrInputUnavailable) {
				t.Fatalf("%s error = %v, want ErrInputUnavailable", state, err)
			}
			if !IsAggregateDeferred(err) {
				t.Fatalf("%s consumed a delivery attempt: %v", state, err)
			}
			if len(events) != 2 || events[0] != "touch" || events[1] != "inspect" {
				t.Fatalf("%s events = %v, want touch+inspect only", state, events)
			}
			if resumer.calls != 0 {
				t.Fatalf("%s immediate delivery resumed", state)
			}
		}
	})
}

type errResolutionHandler struct{ err error }

func (h errResolutionHandler) Deliver(context.Context, domain.RequestWait, domain.Request) error {
	return h.err
}

type suspendingWaitStore struct {
	retryConflict int
	retryDelivery int
	accepted      int
	voided        int
}

func (s *suspendingWaitStore) ClaimDueWaits(context.Context, string, time.Duration, int) ([]domain.WaitClaim, error) {
	waitID := uuid.New()
	return []domain.WaitClaim{{
		Wait: domain.RequestWait{
			ID: waitID, TenantID: "tenant", AgentID: uuid.New(),
			SubjectType: "submission_input", Kind: "tool_approval", State: "delivering",
		},
		ClaimGen: 1,
	}}, nil
}
func (s *suspendingWaitStore) AcceptWait(context.Context, uuid.UUID, int64) (bool, error) {
	s.accepted++
	return true, nil
}
func (s *suspendingWaitStore) RetryWaitDelivery(context.Context, uuid.UUID, int64, time.Time, string) (bool, error) {
	s.retryDelivery++
	return true, nil
}
func (s *suspendingWaitStore) RetryWaitConflict(context.Context, uuid.UUID, int64, time.Time, string) (bool, error) {
	s.retryConflict++
	return true, nil
}
func (s *suspendingWaitStore) VoidWaitDelivery(context.Context, uuid.UUID, int64, string, string) (bool, error) {
	s.voided++
	return true, nil
}
func (s *suspendingWaitStore) VoidWaitDeliveryStatus(context.Context, uuid.UUID, int64, int, string, string) (bool, error) {
	s.voided++
	return true, nil
}
func (s *suspendingWaitStore) ClearWaitDelivery(context.Context, uuid.UUID, int64, string) (bool, error) {
	return false, nil
}
func (s *suspendingWaitStore) GetRequestByID(context.Context, uuid.UUID) (domain.Request, error) {
	return domain.Request{ID: uuid.New(), Status: "admitted"}, nil
}

func TestWaitDelivererDefersSuspendingAggregateWithoutCountingAttempt(t *testing.T) {
	store := &suspendingWaitStore{}
	deliverer := &WaitDeliverer{
		Store:    store,
		Handlers: ResolutionHandlers{"submission_input": errResolutionHandler{err: ErrAggregateSuspending}},
		Logger:   slog.New(slog.NewTextHandler(io.Discard, nil)),
		Batch:    1, RetryBase: time.Second, RetryMax: time.Minute,
	}
	if err := deliverer.Once(context.Background()); err != nil {
		t.Fatal(err)
	}
	if store.retryConflict != 1 || store.retryDelivery != 0 || store.accepted != 0 || store.voided != 0 {
		t.Fatalf("suspending deferral store calls conflict=%d delivery=%d accepted=%d voided=%d",
			store.retryConflict, store.retryDelivery, store.accepted, store.voided)
	}
}

type fenceDispatchStore struct {
	*dispatchStoreStub
	record domain.AggregateBindingRecord
	events *[]string
}

func (s *fenceDispatchStore) TouchAggregateActivity(context.Context, string, uuid.UUID, string, uuid.UUID) (bool, error) {
	*s.events = append(*s.events, "touch")
	return s.record.State == "active", nil
}
func (s *fenceDispatchStore) GetAggregateBinding(context.Context, string, uuid.UUID, string) (domain.AggregateBindingRecord, error) {
	*s.events = append(*s.events, "inspect")
	return s.record, nil
}

func newFenceDispatcher(state string) (*Dispatcher, *fenceDispatchStore, *fenceOrderRuntime, *fenceTestResumer, *dispatchStreamStub, *[]string) {
	events := &[]string{}
	requestID, bindingID, agentID := uuid.New(), uuid.New(), uuid.New()
	store := &fenceDispatchStore{
		dispatchStoreStub: &dispatchStoreStub{
			request: domain.Request{
				ID: requestID, TenantID: "tenant", AgentID: agentID, BindingID: bindingID,
				RequestID: "req", AggregateID: "agg-1", Prompt: "hello", Status: "queued",
			},
			binding: domain.Binding{ID: bindingID, TenantID: "tenant", AgentID: agentID, AggregateID: "agg-1"},
		},
		record: domain.AggregateBindingRecord{TenantID: "tenant", AggregateID: "agg-1", State: state, ActiveBindingID: &bindingID},
		events: events,
	}
	runtime := &fenceOrderRuntime{events: events}
	resumer := &fenceTestResumer{events: events}
	queue := &dispatchStreamStub{}
	dispatcher := &Dispatcher{
		Store: store, Stream: queue, Resolver: staticResolver{runtime}, Resumer: resumer,
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	}
	return dispatcher, store, runtime, resumer, queue, events
}

func TestDispatcherFenceSuspendedResumesBeforeSubmit(t *testing.T) {
	dispatcher, store, runtime, resumer, queue, events := newFenceDispatcher("suspended")
	message := stream.Message{ID: "1-0", Values: map[string]any{"aggregate_id": store.request.ID.String()}}
	dispatcher.process(context.Background(), message)
	if !store.admitted || len(queue.acks) != 1 || runtime.submitCalls != 1 || resumer.calls != 1 {
		t.Fatalf("suspended dispatch admitted=%v acks=%v submit=%d resume=%d",
			store.admitted, queue.acks, runtime.submitCalls, resumer.calls)
	}
	want := []string{"touch", "inspect", "resume", "ready", "submit", "touch"}
	if len(*events) != len(want) {
		t.Fatalf("events = %v, want %v", *events, want)
	}
	for i := range want {
		if (*events)[i] != want[i] {
			t.Fatalf("events = %v, want %v", *events, want)
		}
	}
}

func TestDispatcherFenceSuspendingBacksOffWithoutRuntime(t *testing.T) {
	dispatcher, store, runtime, resumer, queue, events := newFenceDispatcher("suspending")
	message := stream.Message{ID: "1-0", Values: map[string]any{"aggregate_id": store.request.ID.String()}}
	dispatcher.process(context.Background(), message)
	if runtime.submitCalls != 0 || store.admitted || len(queue.acks) != 0 {
		t.Fatalf("suspending dispatch called runtime/submitted: submit=%d admitted=%v acks=%v",
			runtime.submitCalls, store.admitted, queue.acks)
	}
	if resumer.calls != 0 {
		t.Fatalf("suspending dispatch resumed aggregate %d times", resumer.calls)
	}
	if store.deferCalls != 1 || store.dispatchCalls != 0 || store.request.DispatchAttempts != 0 {
		t.Fatalf("suspending dispatch must defer without counting an attempt: defer=%d failureCalls=%d attempts=%d",
			store.deferCalls, store.dispatchCalls, store.request.DispatchAttempts)
	}
	if store.request.DispatchNextAttemptAt == nil {
		t.Fatal("suspending dispatch did not schedule a retry")
	}
	if len(*events) != 2 || (*events)[0] != "touch" || (*events)[1] != "inspect" {
		t.Fatalf("events = %v, want touch+inspect only", *events)
	}
}

type fenceCancelStore struct {
	binding      domain.Binding
	record       domain.AggregateBindingRecord
	events       *[]string
	deferred     int
	failures     int
	accepted     int
	unconfirmed  int
	claim        domain.CancelClaim
	settleQueued []domain.SettledCancellation
}

func (s *fenceCancelStore) SettleQueuedCancellations(context.Context, int) ([]domain.SettledCancellation, error) {
	return nil, nil
}
func (s *fenceCancelStore) ClaimCancelCandidates(context.Context, time.Duration, int) ([]domain.CancelClaim, error) {
	if s.claim.Request.ID == uuid.Nil {
		return nil, nil
	}
	claim := s.claim
	s.claim.Request.ID = uuid.Nil
	return []domain.CancelClaim{claim}, nil
}
func (s *fenceCancelStore) RecordCancelFailure(context.Context, uuid.UUID, int64, time.Time) (int, bool, error) {
	s.failures++
	return 1, true, nil
}
func (s *fenceCancelStore) MarkCancelAccepted(context.Context, uuid.UUID, int64) (bool, error) {
	s.accepted++
	return true, nil
}
func (s *fenceCancelStore) SettleCancelUnconfirmed(context.Context, uuid.UUID, int64, string) (bool, error) {
	s.unconfirmed++
	return true, nil
}
func (s *fenceCancelStore) GetBinding(context.Context, uuid.UUID) (domain.Binding, error) {
	return s.binding, nil
}
func (s *fenceCancelStore) TouchAggregateActivity(context.Context, string, uuid.UUID, string, uuid.UUID) (bool, error) {
	*s.events = append(*s.events, "touch")
	return s.record.State == "active", nil
}
func (s *fenceCancelStore) GetAggregateBinding(context.Context, string, uuid.UUID, string) (domain.AggregateBindingRecord, error) {
	*s.events = append(*s.events, "inspect")
	return s.record, nil
}
func (s *fenceCancelStore) DeferCancel(context.Context, uuid.UUID, int64, time.Time) (bool, error) {
	s.deferred++
	*s.events = append(*s.events, "defer")
	return true, nil
}

func newFenceCanceler(state string) (*Canceler, *fenceCancelStore, *fenceOrderRuntime, *fenceTestResumer, *[]string) {
	events := &[]string{}
	bindingID := uuid.New()
	binding := domain.Binding{ID: bindingID, AggregateID: "agg-1"}
	submission := int64(9)
	request := domain.Request{
		ID: uuid.New(), TenantID: "tenant", AgentID: uuid.New(), BindingID: bindingID,
		Status: "admitted", ActorSubmissionID: &submission, CancelReason: func() *string { v := "aggregate_deleted"; return &v }(),
	}
	store := &fenceCancelStore{
		binding: binding,
		record: domain.AggregateBindingRecord{
			TenantID: "tenant", AggregateID: "agg-1", State: state, ActiveBindingID: &bindingID,
		},
		events: events,
		claim:  domain.CancelClaim{Request: request, ClaimGen: 1, Attempt: 0},
	}
	runtime := &fenceOrderRuntime{events: events}
	resumer := &fenceTestResumer{events: events}
	canceler := &Canceler{
		Store: store, Resolver: waitTestResolver{runtime: runtime}, Resumer: resumer,
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil)), Batch: 1,
		RetryBase: time.Second, RetryMax: time.Minute,
	}
	return canceler, store, runtime, resumer, events
}

func TestCancelerFenceSuspendedResumesBeforeCancel(t *testing.T) {
	canceler, store, runtime, resumer, events := newFenceCanceler("suspended")
	if err := canceler.Once(context.Background()); err != nil {
		t.Fatal(err)
	}
	if store.accepted != 1 || store.failures != 0 || resumer.calls != 1 {
		t.Fatalf("cancel accepted=%d failures=%d resume=%d", store.accepted, store.failures, resumer.calls)
	}
	want := []string{"touch", "inspect", "resume", "ready", "cancel", "touch"}
	if len(*events) != len(want) {
		t.Fatalf("events = %v, want %v", *events, want)
	}
	for i := range want {
		if (*events)[i] != want[i] {
			t.Fatalf("events = %v, want %v", *events, want)
		}
	}
	if runtime.submitCalls != 0 {
		t.Fatal("canceler submitted a request")
	}
}

func TestCancelerFenceSuspendingDefersWithoutRuntimeOrFailure(t *testing.T) {
	canceler, store, _, resumer, events := newFenceCanceler("suspending")
	if err := canceler.Once(context.Background()); err != nil {
		t.Fatal(err)
	}
	if store.deferred != 1 || store.failures != 0 || store.accepted != 0 || store.unconfirmed != 0 {
		t.Fatalf("suspending cancel defer=%d failures=%d accepted=%d unconfirmed=%d",
			store.deferred, store.failures, store.accepted, store.unconfirmed)
	}
	if resumer.calls != 0 {
		t.Fatalf("suspending cancel resumed %d times", resumer.calls)
	}
	if len(*events) != 3 || (*events)[0] != "touch" || (*events)[1] != "inspect" || (*events)[2] != "defer" {
		t.Fatalf("events = %v, want touch+inspect+defer only", *events)
	}
}

func TestCancelerDefersConfigSwitch(t *testing.T) {
	canceler, store, _, _, events := newFenceCanceler("config_switching")
	if err := canceler.Once(context.Background()); err != nil {
		t.Fatal(err)
	}
	if store.deferred != 1 || store.failures != 0 || !slices.Equal(*events, []string{"touch", "inspect", "defer"}) {
		t.Fatalf("config switch cancel defer=%d failures=%d events=%v", store.deferred, store.failures, *events)
	}
}

type r1ReconcileStore struct {
	*reconcileStoreStub
	record domain.AggregateBindingRecord
}

func (s *r1ReconcileStore) GetAggregateBinding(context.Context, string, uuid.UUID, string) (domain.AggregateBindingRecord, error) {
	return s.record, nil
}

type countingRuntime struct {
	readyCalls int
	queryCalls int
}

func (r *countingRuntime) Ready(context.Context) error { r.readyCalls++; return nil }
func (r *countingRuntime) Submit(context.Context, actor.SubmitRequest) (actor.Submission, error) {
	return actor.Submission{}, errors.New("not used")
}
func (r *countingRuntime) Query(context.Context, int64) (json.RawMessage, string, error) {
	r.queryCalls++
	return json.RawMessage(`{"status":"done"}`), "done", nil
}

func TestReconcilerDefersMixedGroupDuringConfigSwitch(t *testing.T) {
	binding := uuid.New()
	requests := admitted(binding, 11, 12)
	requests[0].RuntimeState = "interrupted"
	requests[1].RuntimeState = "running"
	store := &r1ReconcileStore{
		reconcileStoreStub: &reconcileStoreStub{requests: requests},
		record:             domain.AggregateBindingRecord{State: "config_switching", ActiveBindingID: &binding},
	}
	runtime := &countingRuntime{}
	r := &Reconciler{Store: store, Resolver: fixedRuntimeResolver{runtime}, Logger: slog.Default()}
	r.reconcileGroup(context.Background(), requests)
	if runtime.readyCalls != 0 || runtime.queryCalls != 0 {
		t.Fatalf("config switch woke mixed group: ready=%d queries=%d", runtime.readyCalls, runtime.queryCalls)
	}
	store.record.State = "active"
	r.reconcileGroup(context.Background(), requests)
	if runtime.readyCalls != 1 || runtime.queryCalls != len(requests) {
		t.Fatalf("released switch did not poll mixed group: ready=%d queries=%d", runtime.readyCalls, runtime.queryCalls)
	}
}

func TestReconcilerR1SkipsSuspendedOrSuspendingInterruptedRequests(t *testing.T) {
	for _, state := range []string{"suspended", "suspending"} {
		t.Run(state, func(t *testing.T) {
			binding := uuid.New()
			requests := admitted(binding, 11)
			requests[0].TenantID = "tenant"
			requests[0].AgentID = uuid.New()
			requests[0].AggregateID = "agg-1"
			requests[0].RuntimeState = "interrupted"
			store := &r1ReconcileStore{
				reconcileStoreStub: &reconcileStoreStub{requests: append([]domain.Request(nil), requests...)},
				record: domain.AggregateBindingRecord{
					TenantID: "tenant", AgentID: requests[0].AgentID, AggregateID: "agg-1",
					State: state, ActiveBindingID: &binding,
				},
			}
			runtime := &countingRuntime{}
			r := &Reconciler{
				Store: store, Resolver: fixedRuntimeResolver{runtime},
				Interval: time.Millisecond, Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
			}
			r.reconcileGroup(context.Background(), requests)
			if runtime.readyCalls != 0 || runtime.queryCalls != 0 {
				t.Fatalf("%s interrupted request was polled: ready=%d query=%d", state, runtime.readyCalls, runtime.queryCalls)
			}
			if len(store.observed) != 0 || len(store.completed) != 0 || len(store.failed) != 0 {
				t.Fatalf("%s interrupted request changed store state: observed=%d completed=%d failed=%d",
					state, len(store.observed), len(store.completed), len(store.failed))
			}
		})
	}

	// Active aggregates still poll and settle normally.
	binding := uuid.New()
	requests := admitted(binding, 12)
	requests[0].TenantID = "tenant"
	requests[0].AgentID = uuid.New()
	requests[0].AggregateID = "agg-1"
	requests[0].RuntimeState = "interrupted"
	store := &r1ReconcileStore{
		reconcileStoreStub: &reconcileStoreStub{requests: append([]domain.Request(nil), requests...)},
		record: domain.AggregateBindingRecord{
			TenantID: "tenant", AgentID: requests[0].AgentID, AggregateID: "agg-1",
			State: "active", ActiveBindingID: &binding,
		},
	}
	runtime := &countingRuntime{}
	r := &Reconciler{
		Store: store, Resolver: fixedRuntimeResolver{runtime},
		Interval: time.Millisecond, Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	}
	r.reconcileGroup(context.Background(), requests)
	if runtime.readyCalls != 1 || runtime.queryCalls != 1 || len(store.completed) != 1 {
		t.Fatalf("active aggregate did not poll: ready=%d query=%d completed=%d",
			runtime.readyCalls, runtime.queryCalls, len(store.completed))
	}
}
