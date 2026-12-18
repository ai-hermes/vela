package worker

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/actor"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/ai-hermes/vela/control-plane/internal/stream"
	"github.com/google/uuid"
)

func TestDispatcherACKsOnlyAfterAdmissionIsRecorded(t *testing.T) {
	id := uuid.New()
	store := &dispatchStoreStub{
		request: domain.Request{ID: id, RequestID: "req-1", AggregateID: "group-a", Prompt: "hello", Status: "queued"},
	}
	streamStub := &dispatchStreamStub{}
	actorStub := &actorStub{submission: actor.Submission{SubmissionID: 7, RequestID: "req-1"}}
	dispatcher := testDispatcher(store, streamStub, actorStub)

	dispatcher.process(context.Background(), stream.Message{
		ID: "1-0", Values: map[string]any{"aggregate_id": id.String()},
	})

	if !store.admitted {
		t.Fatal("admission was not recorded")
	}
	if actorStub.lastAggregateID != "group-a" {
		t.Fatalf("aggregateId passed to actor = %q, want group-a", actorStub.lastAggregateID)
	}
	if len(streamStub.acks) != 1 || streamStub.acks[0] != "1-0" {
		t.Fatalf("unexpected ACKs: %#v", streamStub.acks)
	}
}

func TestDispatcherDoesNotACKWhenAdmissionRecordFails(t *testing.T) {
	id := uuid.New()
	store := &dispatchStoreStub{
		request:        domain.Request{ID: id, RequestID: "req-1", Prompt: "hello", Status: "queued"},
		admissionError: errors.New("postgres unavailable"),
	}
	streamStub := &dispatchStreamStub{}
	dispatcher := testDispatcher(store, streamStub,
		&actorStub{submission: actor.Submission{SubmissionID: 7, RequestID: "req-1"}})

	dispatcher.process(context.Background(), stream.Message{
		ID: "1-0", Values: map[string]any{"aggregate_id": id.String()},
	})

	if len(streamStub.acks) != 0 {
		t.Fatalf("message was ACKed before durable admission record: %#v", streamStub.acks)
	}
}

func TestDispatcherDoesNotACKUncertainActorResult(t *testing.T) {
	id := uuid.New()
	store := &dispatchStoreStub{
		request: domain.Request{ID: id, RequestID: "req-1", AggregateID: "group-a", Prompt: "hello", Status: "queued"},
	}
	streamStub := &dispatchStreamStub{}
	dispatcher := testDispatcher(store, streamStub, &actorStub{submitError: context.DeadlineExceeded})

	dispatcher.process(context.Background(), stream.Message{
		ID: "1-0", Values: map[string]any{"aggregate_id": id.String()},
	})

	if len(streamStub.acks) != 0 {
		t.Fatalf("uncertain admission was ACKed: %#v", streamStub.acks)
	}
	if store.lastError == "" {
		t.Fatal("dispatch error was not recorded")
	}
}

func TestDispatcherReadinessFailureNeverSubmitsOrACKs(t *testing.T) {
	for _, cause := range []error{
		context.DeadlineExceeded,
		errors.New("actor identity does not match pinned binding"),
		errors.New("actor health returned 401"),
	} {
		t.Run(cause.Error(), func(t *testing.T) {
			id := uuid.New()
			s := &dispatchStoreStub{request: domain.Request{ID: id, RequestID: "same", Status: "queued"}}
			queue := &dispatchStreamStub{}
			runtime := &actorStub{readyError: cause}
			testDispatcher(s, queue, runtime).process(context.Background(), stream.Message{
				ID: "1-0", Values: map[string]any{"aggregate_id": id.String()},
			})
			if runtime.submitCalls != 0 || s.admitted || len(queue.acks) != 0 {
				t.Fatal("unverified Actor was submitted to or request was ACKed")
			}
			if s.lastError != "dispatch deferred; retrying the pinned Actor" {
				t.Fatal("tenant error must not expose transport diagnostics")
			}
		})
	}
}

func TestAdmissionRecordFailureRetriesSamePinnedRequest(t *testing.T) {
	id := uuid.New()
	s := &dispatchStoreStub{
		request: domain.Request{ID: id, TenantID: "tenant", AgentID: uuid.New(), BindingID: uuid.New(),
			RequestID: "original", AggregateID: "default", Prompt: "persisted prompt", Status: "queued"},
		admissionError: errors.New("postgres unavailable"),
	}
	queue := &dispatchStreamStub{}
	runtime := &deduplicatingActor{submissions: make(map[string]int64)}
	message := stream.Message{ID: "1-0", Values: map[string]any{
		"aggregate_id": id.String(), "prompt": "untrusted", "binding_id": uuid.NewString(),
		"payload": `{"requestId":"forged","prompt":"untrusted","harnessId":"wrong"}`,
	}}
	first := testDispatcher(s, queue, runtime)
	first.process(context.Background(), message)
	if len(queue.acks) != 0 || len(runtime.submissions) != 1 {
		t.Fatal("uncertain admission was ACKed or was not accepted by Actor")
	}
	// Simulate a replacement dispatcher reclaiming the same message after
	// the first died between durable Actor admission and the PG update.
	s.admissionError = nil
	replacement := testDispatcher(s, queue, runtime)
	replacement.process(context.Background(), message)
	if len(queue.acks) != 1 || !s.admitted || len(runtime.submissions) != 1 || runtime.calls != 2 {
		t.Fatal("reclaim did not recover a single durable submission")
	}
	if _, ok := runtime.submissions["original:persisted prompt:default"]; !ok {
		t.Fatal("redis payload overrode PG request identity or prompt")
	}
}

type deduplicatingActor struct {
	submissions map[string]int64
	calls       int
}

func (a *deduplicatingActor) Ready(context.Context) error { return nil }
func (a *deduplicatingActor) Query(context.Context, int64) (json.RawMessage, string, error) {
	return nil, "", nil
}
func (a *deduplicatingActor) Submit(_ context.Context, id, prompt, aggregateID string) (actor.Submission, error) {
	a.calls++
	key := id + ":" + prompt + ":" + aggregateID
	if _, ok := a.submissions[key]; !ok {
		a.submissions[key] = int64(len(a.submissions) + 1)
	}
	return actor.Submission{SubmissionID: a.submissions[key], RequestID: id}, nil
}

func testDispatcher(store DispatchStore, redis DispatchStream, actorClient actor.Runtime) *Dispatcher {
	return &Dispatcher{
		Store: store, Stream: redis, Resolver: staticResolver{actorClient},
		MinIdle: time.Second, Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	}
}

type staticResolver struct{ runtime actor.Runtime }

func (r staticResolver) Resolve(context.Context, domain.Request) (actor.Runtime, error) {
	return r.runtime, nil
}

type dispatchStoreStub struct {
	request        domain.Request
	admitted       bool
	admissionError error
	lastError      string
}

func (s *dispatchStoreStub) GetRequestByID(context.Context, uuid.UUID) (domain.Request, error) {
	return s.request, nil
}

func (s *dispatchStoreStub) MarkAdmitted(context.Context, uuid.UUID, int64) error {
	if s.admissionError != nil {
		return s.admissionError
	}
	s.admitted = true
	return nil
}

func (s *dispatchStoreStub) MarkDispatchError(_ context.Context, _ uuid.UUID, message string) error {
	s.lastError = message
	return nil
}

type dispatchStreamStub struct{ acks []string }

func (s *dispatchStreamStub) Read(context.Context, time.Duration, int64) ([]stream.Message, error) {
	return nil, nil
}

func (s *dispatchStreamStub) Claim(context.Context, time.Duration, string, int64) ([]stream.Message, string, error) {
	return nil, "0-0", nil
}

func (s *dispatchStreamStub) Ack(_ context.Context, id string) error {
	s.acks = append(s.acks, id)
	return nil
}

type actorStub struct {
	submission      actor.Submission
	readyError      error
	submitError     error
	submitCalls     int
	lastAggregateID string
}

func (a *actorStub) Ready(context.Context) error { return a.readyError }
func (a *actorStub) Query(context.Context, int64) (json.RawMessage, string, error) {
	return nil, "", nil
}

func (a *actorStub) Submit(_ context.Context, _ string, _ string, aggregateID string) (actor.Submission, error) {
	a.submitCalls++
	a.lastAggregateID = aggregateID
	return a.submission, a.submitError
}
