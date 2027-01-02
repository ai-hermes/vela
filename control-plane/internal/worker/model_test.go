package worker

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/actor"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/ai-hermes/vela/control-plane/internal/store"
	"github.com/ai-hermes/vela/control-plane/internal/stream"
	"github.com/google/uuid"
)

type claimedDispatchStoreStub struct {
	*dispatchStoreStub
	claim             store.DispatchClaim
	releaseClaimCalls int
	releaseRejected   int
	rejectOK          bool
}

func (s *claimedDispatchStoreStub) ClaimDispatch(_ context.Context, request domain.Request, binding domain.Binding, _ string, _ time.Duration) (store.DispatchClaim, error) {
	s.claim = store.DispatchClaim{
		RequestID: request.ID, BindingID: binding.ID, Owner: uuid.New(),
		ExpiresAt: time.Now().Add(dispatchClaimTTL),
	}
	return s.claim, nil
}

func (s *claimedDispatchStoreStub) DispatchClaimCurrent(context.Context, store.DispatchClaim) (bool, error) {
	return true, nil
}

func (s *claimedDispatchStoreStub) UpdateClaimedDispatch(_ context.Context, _ store.DispatchClaim, submissionID int64) (bool, error) {
	if submissionID > 0 {
		s.admitted = true
		s.request.Status = "admitted"
		s.request.ActorSubmissionID = &submissionID
	}
	return true, nil
}

func (s *claimedDispatchStoreStub) ReleaseDispatchClaim(context.Context, store.DispatchClaim) (bool, error) {
	s.releaseClaimCalls++
	return true, nil
}

func (s *claimedDispatchStoreStub) ReleaseRejectedDispatch(context.Context, store.DispatchClaim) (bool, error) {
	s.releaseRejected++
	return s.rejectOK, nil
}

func modelTestRequest(model *domain.ModelRef) (domain.Request, domain.Binding) {
	request := domain.Request{
		ID: uuid.New(), BindingID: uuid.New(), TenantID: "tenant", AgentID: uuid.New(),
		RequestID: "req", AggregateID: "conversation", Status: "queued", Prompt: "hello",
		Model: model,
	}
	binding := domain.Binding{ID: request.BindingID, TenantID: request.TenantID, AgentID: request.AgentID}
	return request, binding
}

func TestDispatcherSubmissionModelCapabilityGating(t *testing.T) {
	model := &domain.ModelRef{Provider: "agentgateway", ID: "gpt-6-astra"}
	cases := []struct {
		name         string
		requestModel *domain.ModelRef
		capabilities actor.Capabilities
		capErr       error
		plainRuntime bool
		wantModel    *domain.ModelRef
		wantCalls    int
		wantFailed   bool
		wantReason   string
	}{
		{
			name: "declared capability sends model", requestModel: model,
			capabilities: actor.Capabilities{Features: actor.CapabilitiesFeatures{ModelSelection: true}},
			wantModel:    model, wantCalls: 1,
		},
		{
			name: "missing capability rejects model", requestModel: model,
			capabilities: actor.Capabilities{}, wantCalls: 1,
			wantFailed: true, wantReason: "model_selection_unsupported",
		},
		{
			name: "false capability rejects model", requestModel: model,
			capabilities: actor.Capabilities{Features: actor.CapabilitiesFeatures{ModelSelection: false}},
			wantCalls:    1, wantFailed: true, wantReason: "model_selection_unsupported",
		},
		{
			name: "nil request model skips capability probe", requestModel: nil,
			capErr: errors.New("capabilities unavailable"), wantCalls: 0,
		},
		{
			name: "runtime without capability interface rejects fixed model", requestModel: model,
			plainRuntime: true, wantFailed: true, wantReason: "model_selection_unsupported",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			request, binding := modelTestRequest(tc.requestModel)
			storeStub := &claimedDispatchStoreStub{
				dispatchStoreStub: &dispatchStoreStub{request: request, binding: binding},
				rejectOK:          true,
			}
			var runtime actor.Runtime
			var capabilityCalls *int
			var submitCalls *int
			if tc.plainRuntime {
				stub := &actorStub{submission: actor.Submission{SubmissionID: 1, RequestID: request.RequestID}}
				runtime = stub
				submitCalls = &stub.submitCalls
				calls := 0
				capabilityCalls = &calls
			} else {
				stub := &capabilitiesActorStub{
					actorStub:     actorStub{submission: actor.Submission{SubmissionID: 1, RequestID: request.RequestID}},
					capabilities:  tc.capabilities,
					capabilityErr: tc.capErr,
				}
				runtime = stub
				submitCalls = &stub.submitCalls
				capabilityCalls = &stub.capabilityCalls
			}
			testDispatcher(storeStub, &dispatchStreamStub{}, runtime).process(context.Background(), stream.Message{
				ID: "1-0", Values: map[string]any{"aggregate_id": request.ID.String()},
			})
			if *capabilityCalls != tc.wantCalls {
				t.Fatalf("capability probes = %d, want %d", *capabilityCalls, tc.wantCalls)
			}
			if tc.wantFailed {
				if storeStub.failed != true || storeStub.admitted || storeStub.lastError != "model selection not supported" {
					t.Fatalf("failed=%t admitted=%t lastError=%q", storeStub.failed, storeStub.admitted, storeStub.lastError)
				}
				if storeStub.failureResult != `{"status":"actor_failed","reason":"`+tc.wantReason+`"}` {
					t.Fatalf("failure result = %s, want reason %s", storeStub.failureResult, tc.wantReason)
				}
				if *submitCalls != 0 {
					t.Fatalf("rejected model was submitted %d times", *submitCalls)
				}
				if storeStub.releaseRejected != 1 {
					t.Fatalf("release rejected claim calls = %d, want 1", storeStub.releaseRejected)
				}
				return
			}
			if !storeStub.admitted || storeStub.failed {
				t.Fatalf("admitted=%t failed=%t", storeStub.admitted, storeStub.failed)
			}
			var got *domain.ModelRef
			switch stub := runtime.(type) {
			case *actorStub:
				got = stub.lastSubmission.Model
			case *capabilitiesActorStub:
				got = stub.lastSubmission.Model
			}
			if !domain.ModelRefEqual(got, tc.wantModel) {
				t.Fatalf("submitted model = %+v, want %+v", got, tc.wantModel)
			}
		})
	}
}

func TestDispatcherModelProbeTransientFailureBacksOff(t *testing.T) {
	model := &domain.ModelRef{Provider: "agentgateway", ID: "gpt-6-astra"}
	request, binding := modelTestRequest(model)
	storeStub := &claimedDispatchStoreStub{
		dispatchStoreStub: &dispatchStoreStub{request: request, binding: binding},
		rejectOK:          true,
	}
	runtime := &capabilitiesActorStub{
		actorStub:     actorStub{submission: actor.Submission{SubmissionID: 1, RequestID: request.RequestID}},
		capabilityErr: errors.New("capabilities temporarily unavailable"),
	}
	dispatcher := testDispatcher(storeStub, &dispatchStreamStub{}, runtime)
	dispatcher.Now = time.Now
	dispatcher.process(context.Background(), stream.Message{
		ID: "1-0", Values: map[string]any{"aggregate_id": request.ID.String()},
	})
	if runtime.submitCalls != 0 || storeStub.admitted || storeStub.failed {
		t.Fatalf("transient probe failure submit=%d admitted=%t failed=%t",
			runtime.submitCalls, storeStub.admitted, storeStub.failed)
	}
	if storeStub.releaseRejected != 0 || storeStub.releaseClaimCalls != 1 {
		t.Fatalf("claim releases rejected=%d released=%d", storeStub.releaseRejected, storeStub.releaseClaimCalls)
	}
	if storeStub.dispatchCalls != 1 || storeStub.request.DispatchAttempts != 1 ||
		storeStub.nextAttemptAt.IsZero() || !storeStub.nextAttemptAt.After(dispatcher.Now()) {
		t.Fatalf("retry bookkeeping calls=%d attempts=%d next=%v",
			storeStub.dispatchCalls, storeStub.request.DispatchAttempts, storeStub.nextAttemptAt)
	}
}

func TestDispatcherSettlesExplicitModelRejection(t *testing.T) {
	model := &domain.ModelRef{Provider: "agentgateway", ID: "missing"}
	for _, tc := range []struct {
		name    string
		submit  error
		reason  string
		lastErr string
	}{
		{name: "model not available", submit: actor.ErrModelNotAvailable, reason: "model_not_available", lastErr: "model not available"},
		{name: "invalid model", submit: actor.ErrInvalidModel, reason: "invalid_model", lastErr: "invalid model"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			request, binding := modelTestRequest(model)
			storeStub := &claimedDispatchStoreStub{
				dispatchStoreStub: &dispatchStoreStub{request: request, binding: binding},
				rejectOK:          true,
			}
			runtime := &capabilitiesActorStub{
				actorStub:    actorStub{submission: actor.Submission{SubmissionID: 1, RequestID: request.RequestID}, submitError: tc.submit},
				capabilities: actor.Capabilities{Features: actor.CapabilitiesFeatures{ModelSelection: true}},
			}
			queue := &dispatchStreamStub{}
			testDispatcher(storeStub, queue, runtime).process(context.Background(), stream.Message{
				ID: "1-0", Values: map[string]any{"aggregate_id": request.ID.String()},
			})
			if runtime.submitCalls != 1 || !storeStub.failed || storeStub.admitted {
				t.Fatalf("submit=%d failed=%t admitted=%t", runtime.submitCalls, storeStub.failed, storeStub.admitted)
			}
			if storeStub.failureResult != `{"status":"actor_failed","reason":"`+tc.reason+`"}` ||
				storeStub.lastError != tc.lastErr {
				t.Fatalf("failure result=%s lastError=%q", storeStub.failureResult, storeStub.lastError)
			}
			if storeStub.releaseRejected != 1 || len(queue.acks) != 1 {
				t.Fatalf("rejected releases=%d acks=%v", storeStub.releaseRejected, queue.acks)
			}
		})
	}
}
