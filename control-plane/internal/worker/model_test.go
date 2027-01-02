package worker

import (
	"context"
	"testing"

	"github.com/ai-hermes/vela/control-plane/internal/actor"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/ai-hermes/vela/control-plane/internal/stream"
	"github.com/google/uuid"
)

func TestDispatcherSubmissionModelCapabilityGating(t *testing.T) {
	model := &domain.ModelRef{Provider: "agentgateway", ID: "gpt-6-astra"}
	cases := []struct {
		name         string
		requestModel *domain.ModelRef
		capabilities actor.Capabilities
		plainRuntime bool
		wantModel    *domain.ModelRef
	}{
		{
			name: "declared capability sends model", requestModel: model,
			capabilities: actor.Capabilities{Features: actor.CapabilitiesFeatures{ModelSelection: true}},
			wantModel:    model,
		},
		{
			name: "missing capability omits model", requestModel: model,
			capabilities: actor.Capabilities{},
			wantModel:    nil,
		},
		{
			name: "false capability omits model", requestModel: model,
			capabilities: actor.Capabilities{Features: actor.CapabilitiesFeatures{ModelSelection: false}},
			wantModel:    nil,
		},
		{
			name: "nil request model omits model", requestModel: nil,
			capabilities: actor.Capabilities{Features: actor.CapabilitiesFeatures{ModelSelection: true}},
			wantModel:    nil,
		},
		{
			name: "runtime without capability interface omits model", requestModel: model,
			plainRuntime: true,
			wantModel:    nil,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			request := domain.Request{
				ID: uuid.New(), BindingID: uuid.New(), TenantID: "tenant", AgentID: uuid.New(),
				RequestID: "req", AggregateID: "conversation", Status: "queued", Prompt: "hello",
				Model: tc.requestModel,
			}
			binding := domain.Binding{ID: request.BindingID, TenantID: request.TenantID, AgentID: request.AgentID}
			store := &dispatchStoreStub{request: request, binding: binding}
			var runtime actor.Runtime
			var last func() actor.SubmitRequest
			if tc.plainRuntime {
				stub := &actorStub{submission: actor.Submission{SubmissionID: 1, RequestID: request.RequestID}}
				runtime = stub
				last = func() actor.SubmitRequest { return stub.lastSubmission }
			} else {
				stub := &capabilitiesActorStub{
					actorStub:    actorStub{submission: actor.Submission{SubmissionID: 1, RequestID: request.RequestID}},
					capabilities: tc.capabilities,
				}
				runtime = stub
				last = func() actor.SubmitRequest { return stub.lastSubmission }
			}
			testDispatcher(store, &dispatchStreamStub{}, runtime).process(context.Background(), stream.Message{
				ID: "1-0", Values: map[string]any{"aggregate_id": request.ID.String()},
			})
			if !store.admitted {
				t.Fatal("request was not admitted")
			}
			got := last()
			if !domain.ModelRefEqual(got.Model, tc.wantModel) {
				t.Fatalf("submitted model = %+v, want %+v", got.Model, tc.wantModel)
			}
		})
	}
}
