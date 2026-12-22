package worker

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/actor"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/google/uuid"
)

type waitTestRuntime struct {
	readyErr    error
	inputCalls  []actor.InputRequest
	inputSubID  int64
	inputErr    error
	cancelState string
	cancelErr   error
	cancelCalls int
}

func (r *waitTestRuntime) Ready(context.Context) error { return r.readyErr }
func (r *waitTestRuntime) Submit(context.Context, string, string, string) (actor.Submission, error) {
	return actor.Submission{}, errors.New("not used")
}
func (r *waitTestRuntime) Query(context.Context, int64) (json.RawMessage, string, error) {
	return nil, "", errors.New("not used")
}
func (r *waitTestRuntime) Input(_ context.Context, submissionID int64, input actor.InputRequest) (actor.InputResult, error) {
	r.inputSubID = submissionID
	r.inputCalls = append(r.inputCalls, input)
	if r.inputErr != nil {
		return actor.InputResult{}, r.inputErr
	}
	return actor.InputResult{SubmissionID: submissionID, InputID: "in-1", Accepted: true}, nil
}
func (r *waitTestRuntime) Cancel(context.Context, int64, string) (actor.CancelResult, error) {
	r.cancelCalls++
	if r.cancelErr != nil {
		return actor.CancelResult{}, r.cancelErr
	}
	return actor.CancelResult{State: r.cancelState}, nil
}

type waitTestResolver struct {
	runtime actor.Runtime
	err     error
}

func (r waitTestResolver) Resolve(context.Context, domain.Request) (actor.Runtime, error) {
	return r.runtime, r.err
}

type waitTestBindings struct {
	binding domain.Binding
	err     error
}

func (b waitTestBindings) GetBinding(context.Context, uuid.UUID) (domain.Binding, error) {
	return b.binding, b.err
}

type waitTestResumer struct {
	resumed   []string
	recovered []string
	resumeErr error
}

func (r *waitTestResumer) ResumeAggregate(_ context.Context, _ string, _ uuid.UUID, aggregateID string) error {
	r.resumed = append(r.resumed, aggregateID)
	return r.resumeErr
}
func (r *waitTestResumer) RecoverAggregate(_ context.Context, _ string, _ uuid.UUID, aggregateID string) error {
	r.recovered = append(r.recovered, aggregateID)
	return nil
}

func TestSubmissionInputHandlerBuildsInputAndResumesDedicatedActor(t *testing.T) {
	runtime := &waitTestRuntime{}
	binding := domain.Binding{ID: uuid.New(), AggregateID: "agg-1"}
	resumer := &waitTestResumer{}
	handler := SubmissionInputHandler{
		Store: waitTestBindings{binding: binding}, Resolver: waitTestResolver{runtime: runtime}, Resumer: resumer,
	}
	waitID := uuid.New()
	pending := "pi_1"
	kind := "approve"
	submission := int64(9)
	wait := domain.RequestWait{
		ID: waitID, PendingID: &pending, ResolutionKind: &kind,
		Resolution: json.RawMessage(`{"arguments":{"command":"ls"}}`), SubmissionID: &submission,
	}
	request := domain.Request{
		ID: uuid.New(), TenantID: "tenant", AgentID: uuid.New(), BindingID: binding.ID,
		Status: "admitted", ActorSubmissionID: &submission,
	}
	if err := handler.Deliver(context.Background(), wait, request); err != nil {
		t.Fatal(err)
	}
	if len(resumer.resumed) != 1 || resumer.resumed[0] != "agg-1" {
		t.Fatalf("resume calls = %v", resumer.resumed)
	}
	if len(runtime.inputCalls) != 1 || runtime.inputSubID != 9 {
		t.Fatalf("input calls = %+v submission=%d", runtime.inputCalls, runtime.inputSubID)
	}
	sent := runtime.inputCalls[0]
	if sent.IdempotencyKey != "cpw:"+waitID.String() || sent.Target != "pi_1" || sent.Kind != "approve" ||
		string(sent.Payload) != `{"arguments":{"command":"ls"}}` {
		t.Fatalf("input request = %+v payload=%s", sent, sent.Payload)
	}
}

func TestSubmissionInputHandlerClassifiesRuntimeRejections(t *testing.T) {
	cases := []struct {
		name      string
		err       error
		permanent bool
	}{
		{"conflict_retryable", actor.ErrInputConflict, false},
		{"unavailable_retryable", actor.ErrInputUnavailable, false},
		{"not_found_permanent", actor.ErrSubmissionNotFound, true},
		{"invalid_permanent", actor.ErrInputInvalid, true},
		{"unsupported_permanent", actor.ErrInputUnsupported, true},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			runtime := &waitTestRuntime{inputErr: test.err}
			handler := SubmissionInputHandler{Store: waitTestBindings{binding: domain.Binding{ID: uuid.New()}}, Resolver: waitTestResolver{runtime: runtime}}
			pending, kind, submission := "pi", "approve", int64(1)
			wait := domain.RequestWait{ID: uuid.New(), PendingID: &pending, ResolutionKind: &kind, Resolution: json.RawMessage(`{}`), SubmissionID: &submission}
			request := domain.Request{ID: uuid.New(), TenantID: "t", AgentID: uuid.New(), Status: "admitted", ActorSubmissionID: &submission}
			err := handler.Deliver(context.Background(), wait, request)
			if err == nil || isPermanentDeliveryError(err) != test.permanent {
				t.Fatalf("error = %v permanent=%v want %v", err, isPermanentDeliveryError(err), test.permanent)
			}
		})
	}
}

func TestResolutionHandlerRegistryPlaceholdersUnsupported(t *testing.T) {
	handlers := NewResolutionHandlers(waitTestBindings{}, waitTestResolver{runtime: &waitTestRuntime{}}, nil)
	if _, ok := handlers["submission_input"]; !ok {
		t.Fatal("submission_input handler not registered")
	}
	for _, subject := range []string{"config_revision", "policy_decision", "unknown"} {
		handler, ok := handlers[subject]
		if !ok {
			if subject != "unknown" {
				t.Fatalf("%s handler not registered", subject)
			}
			continue
		}
		err := handler.Deliver(context.Background(), domain.RequestWait{}, domain.Request{})
		if !errors.Is(err, ErrResolutionUnsupported) || !isPermanentDeliveryError(err) {
			t.Fatalf("%s error = %v, want unsupported permanent", subject, err)
		}
	}
}

func TestDeliveryBackoffExponentialAndCapped(t *testing.T) {
	cases := map[int]time.Duration{
		0: 2 * time.Second, 1: 2 * time.Second, 2: 4 * time.Second, 3: 8 * time.Second,
		4: 10 * time.Second, 5: 10 * time.Second, 40: 10 * time.Second,
	}
	for attempts, want := range cases {
		if got := deliveryBackoff(attempts, 2*time.Second, 10*time.Second); got != want {
			t.Errorf("deliveryBackoff(%d) = %v, want %v", attempts, got, want)
		}
	}
}

type loopTimeoutStore struct {
	mu    sync.Mutex
	calls int
}

func (s *loopTimeoutStore) ExpireDueWaits(context.Context, int) ([]domain.ExpiredWait, error) {
	s.mu.Lock()
	s.calls++
	s.mu.Unlock()
	return nil, nil
}
func (s *loopTimeoutStore) count() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.calls
}

func TestWaitTimeoutScannerRunStopsOnContextAndKeepsPolling(t *testing.T) {
	store := &loopTimeoutStore{}
	scanner := &WaitTimeoutScanner{Store: store, Interval: 5 * time.Millisecond}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- scanner.Run(ctx) }()
	deadline := time.Now().Add(time.Second)
	for store.count() < 2 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("Run returned %v", err)
	}
	if store.count() < 2 {
		t.Fatalf("scanner did not poll repeatedly: calls=%d", store.count())
	}
}

type loopCancelStore struct {
	mu    sync.Mutex
	calls int
}

func (s *loopCancelStore) SettleQueuedCancellations(context.Context, int) ([]domain.SettledCancellation, error) {
	s.mu.Lock()
	s.calls++
	s.mu.Unlock()
	return nil, nil
}
func (s *loopCancelStore) ClaimCancelCandidates(context.Context, time.Duration, int) ([]domain.CancelClaim, error) {
	return nil, nil
}
func (s *loopCancelStore) ScheduleCancelRetry(context.Context, uuid.UUID, int, time.Time) (bool, error) {
	return false, nil
}
func (s *loopCancelStore) SettleCancelUnconfirmed(context.Context, uuid.UUID, int, string) (bool, error) {
	return false, nil
}
func (s *loopCancelStore) GetBinding(context.Context, uuid.UUID) (domain.Binding, error) {
	return domain.Binding{}, nil
}
func (s *loopCancelStore) count() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.calls
}

func TestCancelerRunStopsOnContextAndKeepsPolling(t *testing.T) {
	store := &loopCancelStore{}
	canceler := &Canceler{Store: store, Interval: 5 * time.Millisecond}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- canceler.Run(ctx) }()
	deadline := time.Now().Add(time.Second)
	for store.count() < 2 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("Run returned %v", err)
	}
	if store.count() < 2 {
		t.Fatalf("canceler did not poll repeatedly: calls=%d", store.count())
	}
}

type loopDeliveryStore struct {
	mu    sync.Mutex
	calls int
}

func (s *loopDeliveryStore) ClaimDueWaits(context.Context, string, time.Duration, int) ([]domain.WaitClaim, error) {
	s.mu.Lock()
	s.calls++
	s.mu.Unlock()
	return nil, nil
}
func (s *loopDeliveryStore) AcceptWait(context.Context, uuid.UUID, int64) (bool, error) {
	return false, nil
}
func (s *loopDeliveryStore) RetryWaitDelivery(context.Context, uuid.UUID, int64, time.Time, string) (bool, error) {
	return false, nil
}
func (s *loopDeliveryStore) VoidWaitDelivery(context.Context, uuid.UUID, int64, string, string) (bool, error) {
	return false, nil
}
func (s *loopDeliveryStore) GetRequestByID(context.Context, uuid.UUID) (domain.Request, error) {
	return domain.Request{}, nil
}
func (s *loopDeliveryStore) count() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.calls
}

func TestWaitDelivererRunStopsOnContextAndKeepsPolling(t *testing.T) {
	store := &loopDeliveryStore{}
	deliverer := &WaitDeliverer{Store: store, Handlers: ResolutionHandlers{}, Interval: 5 * time.Millisecond}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- deliverer.Run(ctx) }()
	deadline := time.Now().Add(time.Second)
	for store.count() < 2 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("Run returned %v", err)
	}
	if store.count() < 2 {
		t.Fatalf("deliverer did not poll repeatedly: calls=%d", store.count())
	}
}
