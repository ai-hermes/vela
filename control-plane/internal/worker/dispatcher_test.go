package worker

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/actor"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/ai-hermes/vela/control-plane/internal/store"
	"github.com/ai-hermes/vela/control-plane/internal/stream"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

func TestDispatcherSubmissionIdentityAndDedicatedWarning(t *testing.T) {
	for _, test := range []struct {
		name, bindingAggregate string
		missing, warn          bool
	}{
		{name: "shared", missing: true},
		{name: "dedicated legacy", bindingAggregate: "conversation", missing: true, warn: true},
		{name: "dedicated supporting", bindingAggregate: "conversation"},
	} {
		t.Run(test.name, func(t *testing.T) {
			request := domain.Request{ID: uuid.New(), BindingID: uuid.New(), TenantID: "tenant", AgentID: uuid.New(),
				RequestID: "req", AggregateID: "conversation", Status: "queued"}
			binding := domain.Binding{ID: request.BindingID, TenantID: request.TenantID, AgentID: request.AgentID,
				AggregateID: test.bindingAggregate}
			store := &dispatchStoreStub{request: request, binding: binding}
			runtime := &actorStub{
				submission:      actor.Submission{SubmissionID: 1, RequestID: request.RequestID},
				missingIdentity: test.missing,
			}
			var logs bytes.Buffer
			dispatcher := testDispatcher(store, &dispatchStreamStub{}, runtime)
			dispatcher.Logger = slog.New(slog.NewTextHandler(&logs, nil))
			dispatcher.Resumer = &resumeStub{}
			dispatcher.process(context.Background(), stream.Message{
				ID: "1-0", Values: map[string]any{"aggregate_id": request.ID.String()},
			})
			if !store.admitted || runtime.submitCalls != 1 ||
				runtime.lastSubmission.TenantID != binding.TenantID || runtime.lastSubmission.AgentID != binding.AgentID {
				t.Fatalf("admitted = %t, submit calls = %d, input = %+v", store.admitted, runtime.submitCalls, runtime.lastSubmission)
			}
			if warned := strings.Contains(logs.String(), "dedicated actor lacks submissionIdentity"); warned != test.warn {
				t.Fatalf("warning = %t, want %t, logs: %s", warned, test.warn, logs.String())
			}
		})
	}
}

func TestDispatcherRejectsMismatchedSubmissionBinding(t *testing.T) {
	for _, test := range []struct {
		name, field      string
		mismatch         func(*domain.Request)
		changeDuringWake bool
	}{
		{"wrong binding id", "bindingId", func(req *domain.Request) { req.BindingID = uuid.New() }, false},
		{"wrong tenant", "tenantId", func(req *domain.Request) { req.TenantID = "other" }, false},
		{"wrong agent", "agentId", func(req *domain.Request) { req.AgentID = uuid.New() }, false},
		{"wrong harness", "harnessId", func(req *domain.Request) { req.HarnessID = "other" }, false},
		{"changed during wake", "tenantId", func(req *domain.Request) { req.TenantID = "other" }, true},
	} {
		t.Run(test.name, func(t *testing.T) {
			request := domain.Request{ID: uuid.New(), BindingID: uuid.New(), TenantID: "tenant", AgentID: uuid.New(),
				RequestID: "req", AggregateID: "conversation", Status: "queued"}
			binding := domain.Binding{ID: request.BindingID, TenantID: request.TenantID, AgentID: request.AgentID,
				AggregateID: request.AggregateID}
			base := &dispatchStoreStub{request: request, binding: binding}
			var store DispatchStore = base
			if test.changeDuringWake {
				test.mismatch(&request)
				store = &cancelRaceDispatchStore{dispatchStoreStub: base, second: request}
			} else {
				test.mismatch(&base.request)
			}
			runtime := &actorStub{}
			resumer := &resumeStub{}
			queue := &dispatchStreamStub{}
			dispatcher := testDispatcher(store, queue, runtime)
			dispatcher.Resumer = resumer
			dispatcher.process(context.Background(), stream.Message{
				ID: "1-0", Values: map[string]any{"aggregate_id": request.ID.String()},
			})
			if runtime.submitCalls != 0 || base.admitted || !base.failed || base.dispatchCalls != 0 || len(queue.acks) != 1 || queue.acks[0] != "1-0" {
				t.Fatalf("mismatched binding: submits=%d admitted=%t failed=%t retries=%d acks=%v",
					runtime.submitCalls, base.admitted, base.failed, base.dispatchCalls, queue.acks)
			}
			if want := "request does not match pinned binding: " + test.field + " differs"; base.lastError != want {
				t.Fatalf("lastError = %q, want %q", base.lastError, want)
			}
			if !test.changeDuringWake && resumer.resumeCalls != 0 {
				t.Fatal("dispatcher resumed an aggregate for a mismatched binding")
			}
		})
	}
}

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
	if store.dispatchCalls != 0 {
		t.Fatalf("successful dispatch recorded %d failures", store.dispatchCalls)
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
	if store.dispatchCalls != 1 || store.request.DispatchAttempts != 1 {
		t.Fatalf("dispatch failure was not recorded: calls=%d attempts=%d", store.dispatchCalls, store.request.DispatchAttempts)
	}
	if store.nextAttemptAt.IsZero() || !store.nextAttemptAt.After(time.Now()) {
		t.Fatalf("next attempt was not scheduled in the future: %v", store.nextAttemptAt)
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
	if store.dispatchCalls != 1 || store.request.DispatchAttempts != 1 {
		t.Fatalf("attempt not incremented: calls=%d attempts=%d", store.dispatchCalls, store.request.DispatchAttempts)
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
			if s.request.DispatchAttempts != 1 {
				t.Fatalf("attempts = %d, want 1", s.request.DispatchAttempts)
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
		"payload": `{"requestId":"forged","prompt":"untrusted","harnessId":"wrong","tenantId":"other","agentId":"forged"}`,
	}}
	first := testDispatcher(s, queue, runtime)
	first.process(context.Background(), message)
	if len(queue.acks) != 0 || len(runtime.submissions) != 1 {
		t.Fatal("uncertain admission was ACKed or was not accepted by Actor")
	}
	if s.request.DispatchAttempts != 1 {
		t.Fatalf("attempts = %d, want 1", s.request.DispatchAttempts)
	}
	// Simulate a replacement dispatcher reclaiming the same message after
	// the first died between durable Actor admission and the PG update, and
	// after the retry backoff has elapsed.
	s.request.DispatchNextAttemptAt = nil
	s.admissionError = nil
	replacement := testDispatcher(s, queue, runtime)
	replacement.process(context.Background(), message)
	if len(queue.acks) != 1 || !s.admitted || len(runtime.submissions) != 1 || len(runtime.inputs) != 2 {
		t.Fatal("reclaim did not recover a single durable submission")
	}
	want := actor.SubmitRequest{
		RequestID: "original", Prompt: "persisted prompt", AggregateID: "default",
		TenantID: s.request.TenantID, AgentID: s.request.AgentID,
	}
	for _, input := range runtime.inputs {
		if input != want {
			t.Fatalf("replayed submission = %+v, want %+v", input, want)
		}
	}
}

func TestDispatcherConfigMismatchMarksStaleAndRetries(t *testing.T) {
	id, bindingID := uuid.New(), uuid.New()
	created := time.Now()
	storeStub := &dispatchStoreStub{
		request: domain.Request{ID: id, BindingID: bindingID, TenantID: "tenant", AgentID: uuid.New(),
			RequestID: "req", Status: "queued", CreatedAt: created},
		binding:   domain.Binding{ID: bindingID, TenantID: "tenant", ActorUID: "actor-uid", ClusterID: "cluster"},
		configPin: &domain.ConfigReference{RevisionID: "rev", Digest: "sha256:abc"},
		gate:      domain.BindingConfigGate{Mode: "verify", SubstrateVersion: domain.ConfigImageVolumeVersion, MeasuredAt: time.Now()},
	}
	storeStub.binding.AgentID = storeStub.request.AgentID
	queue := &dispatchStreamStub{}
	runtime := &actorStub{submitError: fmt.Errorf("%w: config mismatch", actor.ErrConfigMismatch)}
	dispatcher := testDispatcher(storeStub, queue, runtime)
	dispatcher.Now = func() time.Time { return created.Add(time.Second) }
	dispatcher.process(context.Background(), stream.Message{
		ID: "1-0", Values: map[string]any{"aggregate_id": id.String()},
	})
	if !storeStub.staleMarked || storeStub.staleBinding != bindingID || storeStub.staleReason != store.ConfigMismatchReason {
		t.Fatalf("assignment stale mark = %t/%s/%q", storeStub.staleMarked, storeStub.staleBinding, storeStub.staleReason)
	}
	if storeStub.failed || storeStub.admitted || runtime.submitCalls != 1 || len(queue.acks) != 0 {
		t.Fatalf("config mismatch failed=%t admitted=%t submits=%d acks=%v",
			storeStub.failed, storeStub.admitted, runtime.submitCalls, queue.acks)
	}
	if storeStub.dispatchCalls != 0 || storeStub.request.DispatchAttempts != 0 ||
		storeStub.deferCalls != 1 || !storeStub.nextAttemptAt.After(dispatcher.Now()) {
		t.Fatalf("config mismatch retry failures=%d attempts=%d defers=%d next=%v",
			storeStub.dispatchCalls, storeStub.request.DispatchAttempts, storeStub.deferCalls, storeStub.nextAttemptAt)
	}
}

func TestDispatcherConfigMismatchWithoutMaterializationUsesAttempts(t *testing.T) {
	id := uuid.New()
	created := time.Now().Add(-defaultConfigWait - time.Second)
	storeStub := &dispatchStoreStub{
		request: domain.Request{ID: id, BindingID: uuid.New(), TenantID: "tenant", AgentID: uuid.New(),
			RequestID: "req", Status: "queued", CreatedAt: created},
		configPin: &domain.ConfigReference{RevisionID: "rev", Digest: "sha256:abc"},
		gate:      domain.BindingConfigGate{Mode: "echo"},
	}
	queue := &dispatchStreamStub{}
	runtime := &actorStub{submitError: fmt.Errorf("%w: config mismatch", actor.ErrConfigMismatch)}
	dispatcher := testDispatcher(storeStub, queue, runtime)
	dispatcher.MaxAttempts = 1
	dispatcher.Now = time.Now
	dispatcher.process(context.Background(), stream.Message{
		ID: "1-0", Values: map[string]any{"aggregate_id": id.String()},
	})
	if !storeStub.failed || storeStub.dispatchCalls != 1 || storeStub.request.DispatchAttempts != 1 ||
		storeStub.failureResult == `{"status":"actor_failed","reason":"config_revision_unavailable"}` ||
		len(queue.acks) != 1 {
		t.Fatalf("unmaterialized mismatch failed=%t failures=%d attempts=%d result=%q acks=%v",
			storeStub.failed, storeStub.dispatchCalls, storeStub.request.DispatchAttempts, storeStub.failureResult, queue.acks)
	}
}

func TestDispatcherConfigMismatchUnknownOutcomeDoesNotSettle(t *testing.T) {
	id := uuid.New()
	created := time.Now().Add(-defaultConfigWait - time.Second)
	storeStub := &dispatchStoreStub{
		request: domain.Request{ID: id, BindingID: uuid.New(), TenantID: "tenant", AgentID: uuid.New(),
			RequestID: "req", Status: "queued", CreatedAt: created},
		configPin:   &domain.ConfigReference{RevisionID: "rev", Digest: "sha256:abc"},
		gate:        domain.BindingConfigGate{Mode: "verify", SubstrateVersion: domain.ConfigImageVolumeVersion, MeasuredAt: time.Now()},
		settleError: store.ErrDispatchOutcomeUnknown,
	}
	queue := &dispatchStreamStub{}
	runtime := &actorStub{submitError: fmt.Errorf("%w: config mismatch", actor.ErrConfigMismatch)}
	dispatcher := testDispatcher(storeStub, queue, runtime)
	dispatcher.Now = time.Now
	dispatcher.process(context.Background(), stream.Message{
		ID: "1-0", Values: map[string]any{"aggregate_id": id.String()},
	})
	if storeStub.failed || storeStub.admitted || len(queue.acks) != 0 || storeStub.deferCalls != 1 ||
		!storeStub.nextAttemptAt.After(dispatcher.Now()) {
		t.Fatalf("unknown outcome settled/failed=%t defers=%d next=%v acks=%v",
			storeStub.failed, storeStub.deferCalls, storeStub.nextAttemptAt, queue.acks)
	}
}

func TestDispatcherConfigWaitTimeoutSettlesUnavailableRevision(t *testing.T) {
	id := uuid.New()
	created := time.Now().Add(-defaultConfigWait - time.Second)
	storeStub := &dispatchStoreStub{request: domain.Request{
		ID: id, BindingID: uuid.New(), TenantID: "tenant", AgentID: uuid.New(),
		RequestID: "req", Status: "queued", CreatedAt: created,
	}, configPin: &domain.ConfigReference{RevisionID: "rev", Digest: "sha256:abc"},
		gate: domain.BindingConfigGate{Mode: "verify", SubstrateVersion: domain.ConfigImageVolumeVersion, MeasuredAt: time.Now()}}
	queue := &dispatchStreamStub{}
	runtime := &actorStub{submitError: fmt.Errorf("%w: config mismatch", actor.ErrConfigMismatch)}
	dispatcher := testDispatcher(storeStub, queue, runtime)
	dispatcher.Now = time.Now
	dispatcher.process(context.Background(), stream.Message{
		ID: "1-0", Values: map[string]any{"aggregate_id": id.String()},
	})
	if !storeStub.failed || storeStub.failureResult != `{"status":"actor_failed","reason":"config_revision_unavailable"}` ||
		storeStub.lastError != "config revision unavailable" || len(queue.acks) != 1 {
		t.Fatalf("config wait timeout failed=%t result=%s lastError=%q acks=%v",
			storeStub.failed, storeStub.failureResult, storeStub.lastError, queue.acks)
	}
}

func TestDeferFencedDispatchTimesOutOnlyMaterializedConfigWait(t *testing.T) {
	id := uuid.New()
	created := time.Now().Add(-defaultConfigWait - time.Second)
	request := domain.Request{ID: id, BindingID: uuid.New(), RequestID: "req", Status: "queued", CreatedAt: created}
	binding := domain.Binding{ID: request.BindingID, ClusterID: "cluster"}
	verifyGate := domain.BindingConfigGate{Mode: "verify", SubstrateVersion: domain.ConfigImageVolumeVersion, MeasuredAt: time.Now()}
	pin := &domain.ConfigReference{RevisionID: "rev", Digest: "sha256:abc"}
	cases := []struct {
		name   string
		pin    *domain.ConfigReference
		gate   domain.BindingConfigGate
		kind   string
		cause  error
		allow  bool
		settle bool
	}{
		{"pinned verify config fence", pin, verifyGate, "config", domain.ErrAggregateConfigSwitching, true, true},
		{"pinned verify not mounted", pin, verifyGate, "", store.ErrDispatchConfigNotMounted, true, true},
		{"unpinned config fence", nil, verifyGate, "config", domain.ErrAggregateConfigSwitching, true, false},
		{"echo binding", pin, domain.BindingConfigGate{Mode: "echo"}, "config", domain.ErrAggregateConfigSwitching, true, false},
		{"egress fence", pin, verifyGate, "egress", domain.ErrAggregateConfigSwitching, true, false},
		{"recover fence", pin, verifyGate, "recover", domain.ErrAggregateConfigSwitching, true, false},
		{"suspending fence", pin, verifyGate, "config", ErrAggregateSuspending, true, false},
		{"state changed", pin, verifyGate, "config", domain.ErrAggregateStateChanged, true, false},
		{"post-Submit unknown", pin, verifyGate, "config", domain.ErrAggregateConfigSwitching, false, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			storeStub := &dispatchStoreStub{request: request, configPin: tc.pin, gate: tc.gate, switchKind: tc.kind}
			queue := &dispatchStreamStub{}
			dispatcher := testDispatcher(storeStub, queue, &actorStub{})
			dispatcher.Now = time.Now
			if !dispatcher.deferFencedDispatch(context.Background(), stream.Message{ID: "1-0"}, request,
				binding, dispatcher.Logger, tc.cause, tc.allow) {
				t.Fatal("fence wait was not handled")
			}
			if tc.settle {
				if !storeStub.failed || storeStub.failureResult != `{"status":"actor_failed","reason":"config_revision_unavailable"}` ||
					storeStub.lastError != "config revision unavailable" || len(queue.acks) != 1 {
					t.Fatalf("fence timeout failed=%t result=%s lastError=%q acks=%v",
						storeStub.failed, storeStub.failureResult, storeStub.lastError, queue.acks)
				}
				return
			}
			if storeStub.failed || storeStub.deferCalls != 1 || storeStub.request.DispatchAttempts != 0 || len(queue.acks) != 0 {
				t.Fatalf("unexpected config settlement failed=%t defers=%d attempts=%d acks=%v",
					storeStub.failed, storeStub.deferCalls, storeStub.request.DispatchAttempts, queue.acks)
			}
		})
	}
}

func TestDispatcherSkipsAttemptBeforeBackoffElapses(t *testing.T) {
	id := uuid.New()
	next := time.Now().Add(time.Minute)
	store := &dispatchStoreStub{request: domain.Request{
		ID: id, RequestID: "same", Status: "queued",
		DispatchAttempts: 2, DispatchNextAttemptAt: &next,
	}}
	queue := &dispatchStreamStub{}
	runtime := &actorStub{submission: actor.Submission{SubmissionID: 1, RequestID: "same"}}
	testDispatcher(store, queue, runtime).process(context.Background(), stream.Message{
		ID: "1-0", Values: map[string]any{"aggregate_id": id.String()},
	})
	if runtime.submitCalls != 0 || store.admitted || len(queue.acks) != 0 {
		t.Fatal("request was dispatched before its backoff elapsed")
	}
	if store.dispatchCalls != 0 || store.request.DispatchAttempts != 2 {
		t.Fatalf("skipped request changed attempts: calls=%d attempts=%d", store.dispatchCalls, store.request.DispatchAttempts)
	}
}

func TestDispatcherRetriesAfterBackoffElapses(t *testing.T) {
	id := uuid.New()
	next := time.Now().Add(-time.Second)
	store := &dispatchStoreStub{request: domain.Request{
		ID: id, RequestID: "same", Status: "queued",
		DispatchAttempts: 1, DispatchNextAttemptAt: &next,
	}}
	queue := &dispatchStreamStub{}
	runtime := &actorStub{submission: actor.Submission{SubmissionID: 4, RequestID: "same"}}
	testDispatcher(store, queue, runtime).process(context.Background(), stream.Message{
		ID: "1-0", Values: map[string]any{"aggregate_id": id.String()},
	})
	if !store.admitted || len(queue.acks) != 1 {
		t.Fatal("request was not admitted after backoff elapsed")
	}
}

func TestDispatcherFailsRequestOnceMaxAttemptsReached(t *testing.T) {
	id := uuid.New()
	store := &dispatchStoreStub{request: domain.Request{
		ID: id, RequestID: "same", Status: "queued", DispatchAttempts: 2,
	}}
	queue := &dispatchStreamStub{}
	dispatcher := testDispatcher(store, queue, &actorStub{readyError: errors.New("offline")})
	dispatcher.MaxAttempts = 3

	dispatcher.process(context.Background(), stream.Message{
		ID: "1-0", Values: map[string]any{"aggregate_id": id.String()},
	})

	if !store.failed {
		t.Fatal("request was not marked failed at the retry limit")
	}
	if store.request.DispatchAttempts != 3 {
		t.Fatalf("attempts = %d, want 3", store.request.DispatchAttempts)
	}
	want := "dispatch failed after 3 attempts; the pinned Actor is unavailable"
	if store.lastError != want || store.failureMessage != want {
		t.Fatalf("terminal lastError = %q / %q, want %q", store.lastError, store.failureMessage, want)
	}
	if len(queue.acks) != 1 || queue.acks[0] != "1-0" {
		t.Fatalf("terminal failure was not ACKed: %#v", queue.acks)
	}
}

func TestDispatcherBackoffIsExponentialAndCapped(t *testing.T) {
	d := &Dispatcher{RetryBase: 2 * time.Second, RetryMax: 10 * time.Second}
	cases := map[int]time.Duration{
		0:  2 * time.Second,
		1:  2 * time.Second,
		2:  4 * time.Second,
		3:  8 * time.Second,
		4:  10 * time.Second,
		5:  10 * time.Second,
		40: 10 * time.Second,
	}
	for attempts, want := range cases {
		if got := d.backoff(attempts); got != want {
			t.Errorf("backoff(%d) = %v, want %v", attempts, got, want)
		}
	}
}

func TestDispatcherACKsMalformedMessages(t *testing.T) {
	cases := []struct {
		name   string
		values map[string]any
		getErr error
	}{
		{name: "missing aggregate_id", values: map[string]any{}},
		{name: "invalid aggregate_id", values: map[string]any{"aggregate_id": "not-a-uuid"}},
		{name: "missing request", values: map[string]any{"aggregate_id": uuid.NewString()}, getErr: pgx.ErrNoRows},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			store := &dispatchStoreStub{getError: tc.getErr}
			queue := &dispatchStreamStub{}
			runtime := &actorStub{}
			testDispatcher(store, queue, runtime).process(context.Background(), stream.Message{
				ID: "9-0", Values: tc.values,
			})
			if len(queue.acks) != 1 || queue.acks[0] != "9-0" {
				t.Fatalf("malformed message was not ACKed: %#v", queue.acks)
			}
			if runtime.submitCalls != 0 || store.dispatchCalls != 0 {
				t.Fatal("malformed message reached dispatch")
			}
		})
	}
}

func TestDispatcherDoesNotACKTransientLoadFailure(t *testing.T) {
	store := &dispatchStoreStub{getError: errors.New("postgres unavailable")}
	queue := &dispatchStreamStub{}
	testDispatcher(store, queue, &actorStub{}).process(context.Background(), stream.Message{
		ID: "9-0", Values: map[string]any{"aggregate_id": uuid.NewString()},
	})
	if len(queue.acks) != 0 {
		t.Fatalf("transient load failure ACKed message: %#v", queue.acks)
	}
}

func TestDispatcherFailsToolCallPinnedRequestBeforeSubmit(t *testing.T) {
	request := domain.Request{
		ID: uuid.New(), BindingID: uuid.New(), TenantID: "tenant", AgentID: uuid.New(),
		RequestID: "req", AggregateID: "conversation", Status: "queued",
	}
	store := &dispatchStoreStub{
		request:     request,
		toolCallPin: &domain.ToolCallRequestPin{HookID: uuid.New(), Generation: 1, Selectors: []string{"write"}},
	}
	queue := &dispatchStreamStub{}
	runtime := &actorStub{}
	dispatcher := testDispatcher(store, queue, runtime)
	dispatcher.process(context.Background(), stream.Message{
		ID: "1-0", Values: map[string]any{"aggregate_id": request.ID.String()},
	})
	if !store.failed || store.admitted || runtime.submitCalls != 0 ||
		store.dispatchCalls != 0 || !slices.Equal(queue.acks, []string{"1-0"}) {
		t.Fatalf("pinned dispatch: failed=%t admitted=%t submits=%d retries=%d acks=%v",
			store.failed, store.admitted, runtime.submitCalls, store.dispatchCalls, queue.acks)
	}
}

type capabilitiesActorStub struct {
	actorStub
	capabilities    actor.Capabilities
	capabilityErr   error
	capabilityCalls int
}

func (a *capabilitiesActorStub) Capabilities(context.Context) (actor.Capabilities, error) {
	a.capabilityCalls++
	return a.capabilities, a.capabilityErr
}

type deduplicatingActor struct {
	submissions map[string]int64
	inputs      []actor.SubmitRequest
}

func (a *deduplicatingActor) Ready(context.Context) error { return nil }
func (a *deduplicatingActor) Query(context.Context, int64) (json.RawMessage, string, error) {
	return nil, "", nil
}
func (a *deduplicatingActor) Submit(_ context.Context, input actor.SubmitRequest) (actor.Submission, error) {
	a.inputs = append(a.inputs, input)
	key := input.RequestID
	if _, ok := a.submissions[key]; !ok {
		a.submissions[key] = int64(len(a.submissions) + 1)
	}
	return actor.Submission{SubmissionID: a.submissions[key], RequestID: key}, nil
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

func (staticResolver) SubstrateVersion(string) string { return domain.ConfigImageVolumeVersion }

type dispatchStoreStub struct {
	request        domain.Request
	binding        domain.Binding
	admitted       bool
	admissionError error
	onMarkAdmitted func()
	getError       error
	failureError   error
	lastError      string
	failed         bool
	failureMessage string
	dispatchCalls  int
	deferCalls     int
	nextAttemptAt  time.Time
	toolCallPin    *domain.ToolCallRequestPin
	staleMarked    bool
	staleBinding   uuid.UUID
	staleReason    string
	failureResult  string
	configPin      *domain.ConfigReference
	gate           domain.BindingConfigGate
	switchKind     string
	settleError    error
}

func (s *dispatchStoreStub) GetBindingConfigGate(context.Context, uuid.UUID) (domain.BindingConfigGate, error) {
	return s.gate, nil
}

func (s *dispatchStoreStub) ConfigSwitchKind(context.Context, uuid.UUID) (string, error) {
	return s.switchKind, nil
}

func (s *dispatchStoreStub) MarkConfigAssignmentStale(_ context.Context, bindingID uuid.UUID, _ string, reason string) (bool, error) {
	s.staleMarked, s.staleBinding, s.staleReason = true, bindingID, reason
	return true, nil
}

func (s *dispatchStoreStub) GetRequestRunBudgetMode(context.Context, uuid.UUID) (string, error) {
	return "", nil
}

func (s *dispatchStoreStub) GetRequestConfigPin(context.Context, uuid.UUID) (*domain.ConfigReference, error) {
	return s.configPin, nil
}

func (s *dispatchStoreStub) GetRequestToolCallPin(context.Context, uuid.UUID) (*domain.ToolCallRequestPin, error) {
	return s.toolCallPin, nil
}

func (s *dispatchStoreStub) GetRequestByID(context.Context, uuid.UUID) (domain.Request, error) {
	if s.getError != nil {
		return domain.Request{}, s.getError
	}
	return s.request, nil
}

func (s *dispatchStoreStub) GetBinding(_ context.Context, id uuid.UUID) (domain.Binding, error) {
	if s.binding.ID == uuid.Nil {
		return domain.Binding{ID: id, TenantID: s.request.TenantID, AgentID: s.request.AgentID, HarnessID: s.request.HarnessID}, nil
	}
	return s.binding, nil
}

func (s *dispatchStoreStub) MarkAdmitted(context.Context, uuid.UUID, int64) error {
	if s.onMarkAdmitted != nil {
		s.onMarkAdmitted()
	}
	if s.admissionError != nil {
		return s.admissionError
	}
	if s.request.Status != "queued" && s.request.Status != "admitted" {
		return errors.New("request cannot accept submission")
	}
	s.admitted = true
	s.request.Status = "admitted"
	return nil
}

func (s *dispatchStoreStub) DeferDispatch(_ context.Context, _ domain.Request, next time.Time) (bool, error) {
	s.deferCalls++
	value := next
	s.nextAttemptAt = next
	s.request.DispatchNextAttemptAt = &value
	return true, nil
}

func (s *dispatchStoreStub) RecordDispatchFailure(_ context.Context, _ domain.Request, message string, next time.Time) (int, error) {
	if s.failureError != nil {
		return 0, s.failureError
	}
	s.dispatchCalls++
	s.lastError = message
	s.nextAttemptAt = next
	s.request.DispatchAttempts++
	value := next
	s.request.DispatchNextAttemptAt = &value
	return s.request.DispatchAttempts, nil
}

func (s *dispatchStoreStub) SettleRequest(_ context.Context, input domain.SettleRequestInput) error {
	if s.settleError != nil {
		return s.settleError
	}
	if input.Status != "failed" {
		return errors.New("unexpected non-failed settle in dispatch stub")
	}
	s.failed = true
	s.failureMessage = input.LastError
	s.failureResult = string(input.Result)
	s.lastError = input.LastError
	s.request.Status = "failed"
	s.request.DispatchNextAttemptAt = nil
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
	lastSubmission  actor.SubmitRequest
	missingIdentity bool
	cancelCalls     []int64
	cancelReasons   []string
	cancelFailures  int
}

func (a *actorStub) Ready(context.Context) error { return a.readyError }
func (a *actorStub) Query(context.Context, int64) (json.RawMessage, string, error) {
	return nil, "", nil
}

func (a *actorStub) ClaimMissingSubmissionIdentityWarning() bool { return a.missingIdentity }
func (a *actorStub) Submit(_ context.Context, input actor.SubmitRequest) (actor.Submission, error) {
	a.submitCalls++
	a.lastAggregateID = input.AggregateID
	a.lastSubmission = input
	return a.submission, a.submitError
}
func (a *actorStub) Cancel(_ context.Context, submissionID int64, reason string) (actor.CancelResult, error) {
	a.cancelCalls = append(a.cancelCalls, submissionID)
	a.cancelReasons = append(a.cancelReasons, reason)
	if a.cancelFailures > 0 {
		a.cancelFailures--
		return actor.CancelResult{}, errors.New("temporary cancel failure")
	}
	return actor.CancelResult{State: "aborted"}, nil
}

func TestDispatcherSkipsQueuedRequestWithCancelIntent(t *testing.T) {
	id := uuid.New()
	now := time.Now()
	store := &dispatchStoreStub{request: domain.Request{
		ID: id, RequestID: "same", Status: "queued", CancelRequestedAt: &now,
	}}
	queue := &dispatchStreamStub{}
	runtime := &actorStub{submission: actor.Submission{SubmissionID: 1, RequestID: "same"}}
	testDispatcher(store, queue, runtime).process(context.Background(), stream.Message{
		ID: "1-0", Values: map[string]any{"aggregate_id": id.String()},
	})
	if runtime.submitCalls != 0 || store.admitted || store.dispatchCalls != 0 {
		t.Fatal("cancelled queued request was dispatched")
	}
	if len(queue.acks) != 1 || queue.acks[0] != "1-0" {
		t.Fatalf("cancelled queued message was not ACKed: %#v", queue.acks)
	}
}

type cancelRaceDispatchStore struct {
	*dispatchStoreStub
	calls  int
	second domain.Request
}

func (s *cancelRaceDispatchStore) GetRequestByID(ctx context.Context, id uuid.UUID) (domain.Request, error) {
	s.calls++
	if s.calls >= 2 {
		return s.second, nil
	}
	return s.dispatchStoreStub.GetRequestByID(ctx, id)
}

func TestDispatcherRechecksCancelIntentBeforeSubmit(t *testing.T) {
	id := uuid.New()
	now := time.Now()
	base := &dispatchStoreStub{request: domain.Request{ID: id, RequestID: "same", Status: "queued"}}
	store := &cancelRaceDispatchStore{
		dispatchStoreStub: base,
		second:            domain.Request{ID: id, RequestID: "same", Status: "queued", CancelRequestedAt: &now},
	}
	queue := &dispatchStreamStub{}
	runtime := &actorStub{submission: actor.Submission{SubmissionID: 1, RequestID: "same"}}
	testDispatcher(store, queue, runtime).process(context.Background(), stream.Message{
		ID: "1-0", Values: map[string]any{"aggregate_id": id.String()},
	})
	if runtime.submitCalls != 0 || base.admitted || base.dispatchCalls != 0 {
		t.Fatal("request cancelled while waking was still submitted")
	}
	if len(queue.acks) != 1 || queue.acks[0] != "1-0" {
		t.Fatalf("cancelled raced message was not ACKed: %#v", queue.acks)
	}
}

func TestDispatcherCancelsOrphanRuntimeRunWhenAdmissionRacesCancel(t *testing.T) {
	id := uuid.New()
	now := time.Now()
	reason := "wait_delivery_failed"
	store := &dispatchStoreStub{request: domain.Request{
		ID: id, RequestID: "same", Status: "queued", Prompt: "hello",
	}}
	store.onMarkAdmitted = func() {
		store.request.Status = "failed"
		store.request.CancelRequestedAt = &now
		store.request.CancelReason = &reason
	}
	queue := &dispatchStreamStub{}
	runtime := &actorStub{submission: actor.Submission{SubmissionID: 77, RequestID: "same"}}
	testDispatcher(store, queue, runtime).process(context.Background(), stream.Message{
		ID: "1-0", Values: map[string]any{"aggregate_id": id.String()},
	})
	if runtime.submitCalls != 1 {
		t.Fatalf("submit calls = %d, want 1", runtime.submitCalls)
	}
	if len(runtime.cancelCalls) != 1 || runtime.cancelCalls[0] != 77 ||
		runtime.cancelReasons[0] != "wait_delivery_failed" {
		t.Fatalf("orphan runtime cancel = %v reasons=%v, want submission 77 wait_delivery_failed",
			runtime.cancelCalls, runtime.cancelReasons)
	}
	if store.dispatchCalls != 0 || store.failed {
		t.Fatalf("raced request recorded dispatch failure/settlement: calls=%d failed=%v", store.dispatchCalls, store.failed)
	}
	if len(queue.acks) != 1 || queue.acks[0] != "1-0" {
		t.Fatalf("raced message was not ACKed: %#v", queue.acks)
	}
}

func TestDispatcherRetriesOrphanRuntimeCancel(t *testing.T) {
	id := uuid.New()
	now := time.Now()
	store := &dispatchStoreStub{request: domain.Request{
		ID: id, RequestID: "same", Status: "queued", Prompt: "hello",
	}}
	store.onMarkAdmitted = func() {
		store.request.Status = "failed"
		store.request.CancelRequestedAt = &now
	}
	queue := &dispatchStreamStub{}
	runtime := &actorStub{
		submission: actor.Submission{SubmissionID: 88, RequestID: "same"}, cancelFailures: 1,
	}
	testDispatcher(store, queue, runtime).process(context.Background(), stream.Message{
		ID: "1-0", Values: map[string]any{"aggregate_id": id.String()},
	})
	if len(runtime.cancelCalls) != 2 || runtime.cancelCalls[0] != 88 || runtime.cancelCalls[1] != 88 {
		t.Fatalf("orphan runtime cancel retries = %v, want two attempts", runtime.cancelCalls)
	}
	if len(queue.acks) != 1 || queue.acks[0] != "1-0" {
		t.Fatalf("raced message was not ACKed: %#v", queue.acks)
	}
}
