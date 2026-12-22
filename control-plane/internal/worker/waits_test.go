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
	"github.com/ai-hermes/vela/control-plane/internal/metrics"
	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus/testutil"
)

type waitTestRuntime struct {
	readyErr    error
	inputCalls  []actor.InputRequest
	inputSubID  int64
	inputErr    error
	queryRaw    string
	queryStatus string
	queryErr    error
	queryCalls  int
	cancelState string
	cancelErr   error
	cancelCalls int
}

func (r *waitTestRuntime) Ready(context.Context) error { return r.readyErr }
func (r *waitTestRuntime) Submit(context.Context, string, string, string) (actor.Submission, error) {
	return actor.Submission{}, errors.New("not used")
}
func (r *waitTestRuntime) Query(context.Context, int64) (json.RawMessage, string, error) {
	r.queryCalls++
	if r.queryErr != nil {
		return nil, "", r.queryErr
	}
	if r.queryRaw == "" {
		return nil, "", errors.New("not used")
	}
	status := r.queryStatus
	if status == "" {
		status = "running"
	}
	return json.RawMessage(r.queryRaw), status, nil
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

func TestSubmissionInputHandlerConflictVerification(t *testing.T) {
	pending, kind, submission := "pi_1", "approve", int64(1)
	wait := domain.RequestWait{ID: uuid.New(), PendingID: &pending, ResolutionKind: &kind, Resolution: json.RawMessage(`{}`), SubmissionID: &submission}
	request := domain.Request{ID: uuid.New(), TenantID: "t", AgentID: uuid.New(), Status: "admitted", ActorSubmissionID: &submission}
	for _, test := range []struct {
		name      string
		queryRaw  string
		queryErr  error
		wantErr   error
		wantPerma bool
	}{
		{name: "target_present", queryRaw: `{"status":"running","pendingInputs":[{"id":"pi_1"}]}`, wantErr: actor.ErrInputConflict},
		{name: "target_gone", queryRaw: `{"status":"running","pendingInputs":[{"id":"other"}]}`, wantErr: ErrWaitTargetDisappeared},
		{name: "query_failed", queryErr: errors.New("transport down"), wantErr: actor.ErrInputConflict},
	} {
		t.Run(test.name, func(t *testing.T) {
			runtime := &waitTestRuntime{inputErr: actor.ErrInputConflict, queryRaw: test.queryRaw, queryErr: test.queryErr}
			handler := SubmissionInputHandler{Store: waitTestBindings{binding: domain.Binding{ID: uuid.New()}}, Resolver: waitTestResolver{runtime: runtime}}
			err := handler.Deliver(context.Background(), wait, request)
			if !errors.Is(err, test.wantErr) {
				t.Fatalf("error = %v, want %v", err, test.wantErr)
			}
			if runtime.queryCalls != 1 {
				t.Fatalf("query calls = %d, want 1", runtime.queryCalls)
			}
			if isPermanentDeliveryError(err) != test.wantPerma {
				t.Fatalf("permanent = %v, want %v", isPermanentDeliveryError(err), test.wantPerma)
			}
		})
	}
}

func TestSubmissionInputHandlerTargetNotFoundNotPermanent(t *testing.T) {
	runtime := &waitTestRuntime{inputErr: actor.ErrInputTargetNotFound}
	handler := SubmissionInputHandler{Store: waitTestBindings{binding: domain.Binding{ID: uuid.New()}}, Resolver: waitTestResolver{runtime: runtime}}
	pending, kind, submission := "pi_1", "approve", int64(1)
	wait := domain.RequestWait{ID: uuid.New(), PendingID: &pending, ResolutionKind: &kind, Resolution: json.RawMessage(`{}`), SubmissionID: &submission}
	request := domain.Request{ID: uuid.New(), TenantID: "t", AgentID: uuid.New(), Status: "admitted", ActorSubmissionID: &submission}
	err := handler.Deliver(context.Background(), wait, request)
	if !errors.Is(err, actor.ErrInputTargetNotFound) || isPermanentDeliveryError(err) {
		t.Fatalf("error = %v permanent=%v", err, isPermanentDeliveryError(err))
	}
}

func TestResolutionHandlerRegistryPlaceholdersUnsupported(t *testing.T) {
	handlers := NewResolutionHandlers(waitTestBindings{}, waitTestResolver{runtime: &waitTestRuntime{}}, nil)
	if _, ok := handlers["submission_input"]; !ok {
		t.Fatal("submission_input handler not registered")
	}
	for _, subject := range []string{"config_revision", "unknown"} {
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
func (s *loopCancelStore) RecordCancelFailure(context.Context, uuid.UUID, int64, time.Time) (int, bool, error) {
	return 0, false, nil
}
func (s *loopCancelStore) MarkCancelAccepted(context.Context, uuid.UUID, int64) (bool, error) {
	return false, nil
}
func (s *loopCancelStore) SettleCancelUnconfirmed(context.Context, uuid.UUID, int64, string) (bool, error) {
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
func (s *loopDeliveryStore) RetryWaitConflict(context.Context, uuid.UUID, int64, time.Time, string) (bool, error) {
	return false, nil
}
func (s *loopDeliveryStore) VoidWaitDelivery(context.Context, uuid.UUID, int64, string, string) (bool, error) {
	return false, nil
}
func (s *loopDeliveryStore) VoidWaitDeliveryStatus(context.Context, uuid.UUID, int64, int, string, string) (bool, error) {
	return false, nil
}
func (s *loopDeliveryStore) ClearWaitDelivery(context.Context, uuid.UUID, int64, string) (bool, error) {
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

type metricDeliveryStore struct {
	claimed bool
}

func (s *metricDeliveryStore) ClaimDueWaits(context.Context, string, time.Duration, int) ([]domain.WaitClaim, error) {
	if s.claimed {
		return nil, nil
	}
	s.claimed = true
	return []domain.WaitClaim{{
		Wait: domain.RequestWait{
			ID: uuid.New(), TenantID: "tenant", AgentID: uuid.New(),
			SubjectType: "submission_input", Kind: "tool_approval", State: "delivering",
		},
		ClaimGen: 1,
	}}, nil
}
func (s *metricDeliveryStore) AcceptWait(context.Context, uuid.UUID, int64) (bool, error) {
	return true, nil
}
func (s *metricDeliveryStore) RetryWaitDelivery(context.Context, uuid.UUID, int64, time.Time, string) (bool, error) {
	return false, nil
}
func (s *metricDeliveryStore) RetryWaitConflict(context.Context, uuid.UUID, int64, time.Time, string) (bool, error) {
	return false, nil
}
func (s *metricDeliveryStore) VoidWaitDelivery(context.Context, uuid.UUID, int64, string, string) (bool, error) {
	return false, nil
}
func (s *metricDeliveryStore) VoidWaitDeliveryStatus(context.Context, uuid.UUID, int64, int, string, string) (bool, error) {
	return false, nil
}
func (s *metricDeliveryStore) ClearWaitDelivery(context.Context, uuid.UUID, int64, string) (bool, error) {
	return false, nil
}
func (s *metricDeliveryStore) GetRequestByID(context.Context, uuid.UUID) (domain.Request, error) {
	return domain.Request{Status: "admitted"}, nil
}

type metricTimeoutStore struct{}

func (metricTimeoutStore) ExpireDueWaits(context.Context, int) ([]domain.ExpiredWait, error) {
	return []domain.ExpiredWait{{ID: uuid.New(), TenantID: "tenant", AgentID: uuid.New(), Kind: "tool_approval"}}, nil
}

type metricCancelStore struct{}

func (metricCancelStore) SettleQueuedCancellations(context.Context, int) ([]domain.SettledCancellation, error) {
	return []domain.SettledCancellation{{ID: uuid.New(), TenantID: "tenant", AgentID: uuid.New()}}, nil
}
func (metricCancelStore) ClaimCancelCandidates(context.Context, time.Duration, int) ([]domain.CancelClaim, error) {
	return nil, nil
}
func (metricCancelStore) RecordCancelFailure(context.Context, uuid.UUID, int64, time.Time) (int, bool, error) {
	return 0, false, nil
}
func (metricCancelStore) MarkCancelAccepted(context.Context, uuid.UUID, int64) (bool, error) {
	return false, nil
}
func (metricCancelStore) SettleCancelUnconfirmed(context.Context, uuid.UUID, int64, string) (bool, error) {
	return false, nil
}
func (metricCancelStore) GetBinding(context.Context, uuid.UUID) (domain.Binding, error) {
	return domain.Binding{}, nil
}

func TestWaitWorkerMetrics(t *testing.T) {
	m := metrics.Default()
	deliveryBefore := testutil.ToFloat64(m.WaitDeliveries.WithLabelValues("accepted"))
	deliverer := &WaitDeliverer{
		Store: &metricDeliveryStore{}, Handlers: ResolutionHandlers{"submission_input": okResolutionHandler{}},
		Batch: 1,
	}
	if err := deliverer.Once(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got := testutil.ToFloat64(m.WaitDeliveries.WithLabelValues("accepted")); got != deliveryBefore+1 {
		t.Fatalf("wait delivery accepted metric = %v, want %v", got, deliveryBefore+1)
	}

	timeoutBefore := testutil.ToFloat64(m.WaitTimeouts)
	if err := (&WaitTimeoutScanner{Store: metricTimeoutStore{}, Batch: 1}).Once(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got := testutil.ToFloat64(m.WaitTimeouts); got != timeoutBefore+1 {
		t.Fatalf("wait timeout metric = %v, want %v", got, timeoutBefore+1)
	}

	cancelBefore := testutil.ToFloat64(m.WaitCancels.WithLabelValues("cancelled"))
	terminalBefore := testutil.ToFloat64(m.RequestsTerminal.WithLabelValues("failed"))
	if err := (&Canceler{Store: metricCancelStore{}, Batch: 1}).Once(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got := testutil.ToFloat64(m.WaitCancels.WithLabelValues("cancelled")); got != cancelBefore+1 {
		t.Fatalf("wait cancel metric = %v, want %v", got, cancelBefore+1)
	}
	if got := testutil.ToFloat64(m.RequestsTerminal.WithLabelValues("failed")); got != terminalBefore+1 {
		t.Fatalf("canceler terminal metric = %v, want %v", got, terminalBefore+1)
	}
}

type okResolutionHandler struct{}

func (okResolutionHandler) Deliver(context.Context, domain.RequestWait, domain.Request) error {
	return nil
}

type policyFailureStore struct {
	claim            domain.WaitClaim
	policyVoidCalls  int
	policyVoidStatus int
	genericVoidCalls int
	lastError        string
}

func (s *policyFailureStore) ClaimDueWaits(context.Context, string, time.Duration, int) ([]domain.WaitClaim, error) {
	if s.claim.Wait.ID == uuid.Nil {
		return nil, nil
	}
	claim := s.claim
	s.claim.Wait.ID = uuid.Nil
	return []domain.WaitClaim{claim}, nil
}
func (s *policyFailureStore) AcceptWait(context.Context, uuid.UUID, int64) (bool, error) {
	return false, nil
}
func (s *policyFailureStore) RetryWaitDelivery(context.Context, uuid.UUID, int64, time.Time, string) (bool, error) {
	return true, nil
}
func (s *policyFailureStore) RetryWaitConflict(context.Context, uuid.UUID, int64, time.Time, string) (bool, error) {
	return true, nil
}
func (s *policyFailureStore) VoidWaitDelivery(context.Context, uuid.UUID, int64, string, string) (bool, error) {
	s.genericVoidCalls++
	return true, nil
}
func (s *policyFailureStore) VoidWaitDeliveryStatus(context.Context, uuid.UUID, int64, int, string, string) (bool, error) {
	s.genericVoidCalls++
	return true, nil
}
func (s *policyFailureStore) ClearWaitDelivery(context.Context, uuid.UUID, int64, string) (bool, error) {
	return false, nil
}
func (s *policyFailureStore) GetRequestByID(context.Context, uuid.UUID) (domain.Request, error) {
	return domain.Request{Status: "admitted"}, nil
}
func (s *policyFailureStore) VoidPolicyDecisionDelivery(_ context.Context, _ uuid.UUID, _ int64, status int, lastError string) (bool, error) {
	s.policyVoidCalls++
	s.policyVoidStatus = status
	s.lastError = lastError
	return true, nil
}

type failingResolutionHandler struct{ err error }

func (h failingResolutionHandler) Deliver(context.Context, domain.RequestWait, domain.Request) error {
	return h.err
}

func TestPolicyContinuationRetryExhaustionUsesPolicyFailurePath(t *testing.T) {
	now := time.Now()
	requestID := uuid.New()
	store := &policyFailureStore{claim: domain.WaitClaim{
		Wait: domain.RequestWait{
			ID: uuid.New(), TenantID: "tenant", AgentID: uuid.New(),
			SubjectType: "policy_decision", Kind: "policy", State: "delivering",
			RequestUUID: &requestID,
		},
		ClaimGen: 2,
	}}
	deliverer := &WaitDeliverer{
		Store: store,
		Handlers: ResolutionHandlers{
			"policy_decision": failingResolutionHandler{err: errors.New("temporary continuation failure")},
		},
		MaxAttempts: 1, Batch: 1, RetryBase: time.Second, RetryMax: time.Minute, Now: func() time.Time { return now },
	}
	if err := deliverer.Once(context.Background()); err != nil {
		t.Fatal(err)
	}
	if store.policyVoidCalls != 1 || store.genericVoidCalls != 0 {
		t.Fatalf("policy void calls=%d generic void calls=%d", store.policyVoidCalls, store.genericVoidCalls)
	}
	if store.policyVoidStatus != 503 || store.lastError == "" {
		t.Fatalf("policy void status=%d lastError=%q", store.policyVoidStatus, store.lastError)
	}
}
