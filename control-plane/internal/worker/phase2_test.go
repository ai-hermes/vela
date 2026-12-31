package worker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/actor"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/ai-hermes/vela/control-plane/internal/stream"
	"github.com/google/uuid"
)

type resumeStub struct {
	resumeCalls  int
	recoverCalls int
	resumeErr    error
	recoverErr   error
}

func (r *resumeStub) ResumeAggregate(context.Context, string, uuid.UUID, string) error {
	r.resumeCalls++
	return r.resumeErr
}
func (r *resumeStub) RecoverAggregate(context.Context, string, uuid.UUID, string) error {
	r.recoverCalls++
	return r.recoverErr
}

func TestDispatcherResumesSuspendedDedicatedBindingBeforeDispatch(t *testing.T) {
	requestID := uuid.New()
	bindingID, agentID := uuid.New(), uuid.New()
	store := &dispatchStoreStub{
		request: domain.Request{
			ID: requestID, TenantID: "tenant", AgentID: agentID, BindingID: bindingID,
			RequestID: "req-1", AggregateID: "agg-a", Prompt: "hello", Status: "queued",
		},
		binding: domain.Binding{ID: bindingID, TenantID: "tenant", AgentID: agentID, AggregateID: "agg-a"},
	}
	queue := &dispatchStreamStub{}
	runtime := &actorStub{submission: actor.Submission{SubmissionID: 2, RequestID: "req-1"}}
	resumer := &resumeStub{}
	dispatcher := testDispatcher(store, queue, runtime)
	dispatcher.Resumer = resumer
	dispatcher.process(context.Background(), stream.Message{
		ID: "1-0", Values: map[string]any{"aggregate_id": requestID.String()},
	})
	if resumer.resumeCalls != 1 || resumer.recoverCalls != 0 {
		t.Fatalf("resume calls=%d recover=%d", resumer.resumeCalls, resumer.recoverCalls)
	}
	if !store.admitted || len(queue.acks) != 1 {
		t.Fatalf("dedicated request not admitted: admitted=%v acks=%v", store.admitted, queue.acks)
	}
}

func TestDispatcherResumeFailureUsesDispatchRetry(t *testing.T) {
	requestID := uuid.New()
	bindingID, agentID := uuid.New(), uuid.New()
	store := &dispatchStoreStub{
		request: domain.Request{
			ID: requestID, TenantID: "tenant", AgentID: agentID, BindingID: bindingID,
			RequestID: "req-1", AggregateID: "agg-a", Prompt: "hello", Status: "queued",
		},
		binding: domain.Binding{ID: bindingID, TenantID: "tenant", AgentID: agentID, AggregateID: "agg-a"},
	}
	queue := &dispatchStreamStub{}
	runtime := &actorStub{submission: actor.Submission{SubmissionID: 2, RequestID: "req-1"}}
	resumer := &resumeStub{resumeErr: errors.New("resume unavailable")}
	dispatcher := testDispatcher(store, queue, runtime)
	dispatcher.Resumer = resumer
	dispatcher.process(context.Background(), stream.Message{
		ID: "1-0", Values: map[string]any{"aggregate_id": requestID.String()},
	})
	if runtime.submitCalls != 0 || store.admitted || len(queue.acks) != 0 {
		t.Fatalf("failed resume still dispatched: submit=%d admitted=%v acks=%v", runtime.submitCalls, store.admitted, queue.acks)
	}
	if store.dispatchCalls != 1 || store.request.DispatchAttempts != 1 {
		t.Fatalf("resume failure not retried via dispatch backoff: calls=%d attempts=%d", store.dispatchCalls, store.request.DispatchAttempts)
	}
}

func TestDispatcherHarnessConflictFailsPermanentlyWithoutRecover(t *testing.T) {
	requestID := uuid.New()
	bindingID, agentID := uuid.New(), uuid.New()
	store := &dispatchStoreStub{
		request: domain.Request{
			ID: requestID, TenantID: "tenant", AgentID: agentID, BindingID: bindingID,
			RequestID: "req-1", AggregateID: "agg-a", Prompt: "hello", Status: "queued",
		},
		binding: domain.Binding{ID: bindingID, TenantID: "tenant", AgentID: agentID, AggregateID: "agg-a"},
	}
	queue := &dispatchStreamStub{}
	runtime := &actorStub{readyError: fmt.Errorf("%w: requested pi-durable observed openai-agents", actor.ErrHarnessConflict)}
	resumer := &resumeStub{}
	dispatcher := testDispatcher(store, queue, runtime)
	dispatcher.Resumer = resumer
	dispatcher.process(context.Background(), stream.Message{
		ID: "1-0", Values: map[string]any{"aggregate_id": requestID.String()},
	})
	if resumer.recoverCalls != 0 {
		t.Fatalf("harness conflict triggered recover: %d", resumer.recoverCalls)
	}
	if runtime.submitCalls != 0 || store.admitted || store.dispatchCalls != 0 {
		t.Fatalf("harness conflict was retried/dispatched: submit=%d admitted=%v failures=%d",
			runtime.submitCalls, store.admitted, store.dispatchCalls)
	}
	if !store.failed || store.failureMessage != actor.ErrHarnessConflict.Error() {
		t.Fatalf("harness conflict was not terminal: failed=%v message=%q", store.failed, store.failureMessage)
	}
	if len(queue.acks) != 1 {
		t.Fatalf("terminal harness-conflict request was not ACKed: %#v", queue.acks)
	}
}

type readySequenceRuntime struct {
	readyCalls int
	failFirst  int
	submitted  bool
}

func (r *readySequenceRuntime) Ready(context.Context) error {
	r.readyCalls++
	if r.readyCalls <= r.failFirst {
		return errors.New("actor suspended")
	}
	return nil
}
func (r *readySequenceRuntime) Submit(context.Context, actor.SubmitRequest) (actor.Submission, error) {
	r.submitted = true
	return actor.Submission{SubmissionID: 9, RequestID: "req-1"}, nil
}
func (r *readySequenceRuntime) Query(context.Context, int64) (json.RawMessage, string, error) {
	return nil, "", nil
}

func TestDispatcherRecoversSuspendedActorRaceUsingDBState(t *testing.T) {
	requestID := uuid.New()
	bindingID, agentID := uuid.New(), uuid.New()
	store := &dispatchStoreStub{
		request: domain.Request{
			ID: requestID, TenantID: "tenant", AgentID: agentID, BindingID: bindingID,
			RequestID: "req-1", AggregateID: "agg-a", Prompt: "hello", Status: "queued",
		},
		binding: domain.Binding{ID: bindingID, TenantID: "tenant", AgentID: agentID, AggregateID: "agg-a"},
	}
	queue := &dispatchStreamStub{}
	runtime := &readySequenceRuntime{failFirst: 1}
	resumer := &resumeStub{}
	dispatcher := testDispatcher(store, queue, runtime)
	dispatcher.Resolver = fixedRuntimeResolver{runtime}
	dispatcher.Resumer = resumer
	dispatcher.process(context.Background(), stream.Message{
		ID: "1-0", Values: map[string]any{"aggregate_id": requestID.String()},
	})
	if resumer.resumeCalls != 1 || resumer.recoverCalls != 1 {
		t.Fatalf("resume=%d recover=%d", resumer.resumeCalls, resumer.recoverCalls)
	}
	if runtime.readyCalls != 2 || !runtime.submitted || !store.admitted || len(queue.acks) != 1 {
		t.Fatalf("race recovery did not dispatch: ready=%d submitted=%v admitted=%v acks=%v",
			runtime.readyCalls, runtime.submitted, store.admitted, queue.acks)
	}
}

type lifecycleStub struct {
	calls []string
}

func (l *lifecycleStub) ReclaimExpiredProvisioning(context.Context) (int, error) {
	l.calls = append(l.calls, "reclaim")
	return 0, errors.New("reclaim failed")
}
func (l *lifecycleStub) ReclaimExpiredSuspending(context.Context) (int, error) {
	l.calls = append(l.calls, "reclaim-suspending")
	return 1, nil
}
func (l *lifecycleStub) RetryFailed(context.Context, int) (int, error) {
	l.calls = append(l.calls, "retry")
	return 1, nil
}
func (l *lifecycleStub) SuspendIdle(context.Context, int) (int, error) {
	l.calls = append(l.calls, "suspend")
	return 1, nil
}
func (l *lifecycleStub) ReconcileEgress(context.Context, int) (int, error) {
	l.calls = append(l.calls, "egress")
	return 1, nil
}
func (l *lifecycleStub) ReconcileIdentity(context.Context, int) (int, error) {
	l.calls = append(l.calls, "identity")
	return 1, nil
}
func (l *lifecycleStub) DeleteIdle(context.Context, int) (int, error) {
	l.calls = append(l.calls, "delete")
	return 1, nil
}

func TestReconcilerRunsLifecycleTasksIndependently(t *testing.T) {
	store := &reconcileStoreStub{}
	lifecycle := &lifecycleStub{}
	r := &Reconciler{
		Store: store, Resolver: fixedRuntimeResolver{doneRuntime{}},
		Lifecycle: lifecycle, Interval: time.Millisecond,
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	}
	r.once(context.Background())
	want := []string{"reclaim", "reclaim-suspending", "retry", "suspend", "egress", "identity", "delete"}
	if len(lifecycle.calls) != len(want) {
		t.Fatalf("lifecycle calls = %v, want %v", lifecycle.calls, want)
	}
	for i := range want {
		if lifecycle.calls[i] != want[i] {
			t.Fatalf("lifecycle order = %v, want %v", lifecycle.calls, want)
		}
	}
}
