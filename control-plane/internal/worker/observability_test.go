package worker

import (
	"context"
	"testing"

	"github.com/ai-hermes/vela/control-plane/internal/actor"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/ai-hermes/vela/control-plane/internal/metrics"
	"github.com/ai-hermes/vela/control-plane/internal/stream"
	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus/testutil"
)

func TestDispatcherMetricsCountAttemptsAndFailures(t *testing.T) {
	m := metrics.Default()
	beforeAttempts := testutil.ToFloat64(m.DispatchAttempts)
	id := uuid.New()
	store := &dispatchStoreStub{request: domain.Request{
		ID: id, RequestID: "req-1", AggregateID: "group-a", Prompt: "hello", Status: "queued",
	}}
	streamStub := &dispatchStreamStub{}
	runtime := &actorStub{submission: actor.Submission{SubmissionID: 7, RequestID: "req-1"}}
	dispatcher := testDispatcher(store, streamStub, runtime)
	dispatcher.process(context.Background(), stream.Message{
		ID: "1-0", Values: map[string]any{"aggregate_id": id.String()},
	})
	if got := testutil.ToFloat64(m.DispatchAttempts); got != beforeAttempts+1 {
		t.Fatalf("dispatch attempts = %v, want %v", got, beforeAttempts+1)
	}

	readyBefore := testutil.ToFloat64(m.DispatchFailures.WithLabelValues("ready"))
	deferredBefore := testutil.ToFloat64(m.DispatchDeferred.WithLabelValues("ready"))
	failing := &dispatchStoreStub{request: domain.Request{
		ID: uuid.New(), RequestID: "req-2", Status: "queued",
	}}
	testDispatcher(failing, &dispatchStreamStub{}, &actorStub{readyError: context.DeadlineExceeded}).process(
		context.Background(), stream.Message{
			ID: "2-0", Values: map[string]any{"aggregate_id": failing.request.ID.String()},
		})
	if got := testutil.ToFloat64(m.DispatchFailures.WithLabelValues("ready")); got != readyBefore+1 {
		t.Fatalf("ready failures = %v, want %v", got, readyBefore+1)
	}
	if got := testutil.ToFloat64(m.DispatchDeferred.WithLabelValues("ready")); got != deferredBefore+1 {
		t.Fatalf("ready deferred = %v, want %v", got, deferredBefore+1)
	}
}

func TestReconcilerMetricsCountTerminalStates(t *testing.T) {
	m := metrics.Default()
	beforeCompleted := testutil.ToFloat64(m.RequestsTerminal.WithLabelValues("completed"))
	beforeFailed := testutil.ToFloat64(m.RequestsTerminal.WithLabelValues("failed"))
	binding := uuid.New()
	requests := admitted(binding, 1, 2)
	store := &reconcileStoreStub{}
	runtime := &scriptedRuntime{answers: map[int64]scriptedAnswer{
		1: {raw: `{"status":"unanswered","reason":"nothing_to_answer"}`, status: "unanswered"},
		2: {raw: `{"status":"done"}`, status: "done"},
	}}
	newTestReconciler(store, runtime).reconcileGroup(context.Background(), requests)
	// Terminal transitions belong to the harvest worker: it settles the staged
	// requests after every harvest step has run.
	harvester := &Harvester{Store: store}
	harvester.once(context.Background())
	harvester.once(context.Background())
	if got := testutil.ToFloat64(m.RequestsTerminal.WithLabelValues("completed")); got != beforeCompleted+1 {
		t.Fatalf("completed terminal counter = %v, want %v", got, beforeCompleted+1)
	}
	if got := testutil.ToFloat64(m.RequestsTerminal.WithLabelValues("failed")); got != beforeFailed+1 {
		t.Fatalf("failed terminal counter = %v, want %v", got, beforeFailed+1)
	}
}
