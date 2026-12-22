package worker

import (
	"context"
	"errors"
	"net/http"
	"testing"

	"github.com/ai-hermes/vela/control-plane/internal/actor"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/google/uuid"
)

func TestClassifyInputErrorSharedMapping(t *testing.T) {
	cases := []struct {
		name        string
		err         error
		wantClass   InputFailureClass
		wantStatus  int
		wantMessage string
		permanent   bool
	}{
		{"invalid", actor.ErrInputInvalid, InputFailureShape, http.StatusBadRequest, actor.ErrInputInvalid.Error(), true},
		{"too_large", actor.ErrInputTooLarge, InputFailureShape, http.StatusRequestEntityTooLarge, actor.ErrInputTooLarge.Error(), true},
		{"target_not_found", actor.ErrInputTargetNotFound, InputFailureTargetGone, http.StatusConflict, "input already resolved", false},
		{"target_disappeared", ErrWaitTargetDisappeared, InputFailureTargetGone, http.StatusConflict, "input already resolved", false},
		{"conflict", actor.ErrInputConflict, InputFailureConflict, http.StatusConflict, actor.ErrInputConflict.Error(), false},
		{"submission_not_found", actor.ErrSubmissionNotFound, InputFailurePermanent, http.StatusNotFound, actor.ErrSubmissionNotFound.Error(), true},
		{"unsupported", actor.ErrInputUnsupported, InputFailurePermanent, http.StatusNotImplemented, actor.ErrInputUnsupported.Error(), true},
		{"harness_conflict", actor.ErrHarnessConflict, InputFailurePermanent, http.StatusConflict, actor.ErrHarnessConflict.Error(), true},
		{"permanent_wrapper", permanentDelivery(errors.New("terminal")), InputFailurePermanent, http.StatusBadRequest, "terminal", true},
		{"resolution_unsupported", ErrResolutionUnsupported, InputFailurePermanent, http.StatusNotImplemented, ErrResolutionUnsupported.Error(), true},
		{"retryable", errors.New("network down"), InputFailureRetryable, 0, "network down", false},
		{"deadline", context.DeadlineExceeded, InputFailureRetryable, 0, context.DeadlineExceeded.Error(), false},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			got := ClassifyInputError(test.err)
			if got.Class != test.wantClass || got.Status != test.wantStatus || got.Message != test.wantMessage {
				t.Fatalf("ClassifyInputError(%v) = %+v, want class=%v status=%d msg=%q",
					test.err, got, test.wantClass, test.wantStatus, test.wantMessage)
			}
			if isPermanentDeliveryError(test.err) != test.permanent {
				t.Fatalf("isPermanentDeliveryError(%v)=%v, want %v",
					test.err, isPermanentDeliveryError(test.err), test.permanent)
			}
		})
	}
}

type immediateStateStore struct {
	binding domain.Binding
	record  domain.AggregateBindingRecord
}

func (s immediateStateStore) GetBinding(context.Context, uuid.UUID) (domain.Binding, error) {
	return s.binding, nil
}

func (s immediateStateStore) GetAggregateBinding(context.Context, string, uuid.UUID, string) (domain.AggregateBindingRecord, error) {
	return s.record, nil
}

func TestImmediateDeliveryDoesNotWakeSuspendedDedicatedActor(t *testing.T) {
	binding := domain.Binding{ID: uuid.New(), AggregateID: "agg-1"}
	store := &immediateStateStore{
		binding: binding,
		record: domain.AggregateBindingRecord{
			TenantID: "tenant", AgentID: uuid.New(), AggregateID: "agg-1", State: "suspended",
		},
	}
	runtime := &waitTestRuntime{}
	resumer := &waitTestResumer{}
	handler := SubmissionInputHandler{
		Store: store, Resolver: waitTestResolver{runtime: runtime}, Resumer: resumer,
	}
	submission := int64(9)
	request := domain.Request{
		ID: uuid.New(), TenantID: "tenant", AgentID: uuid.New(), BindingID: binding.ID,
		Status: "admitted", ActorSubmissionID: &submission,
	}
	_, _, err := handler.DeliverInputImmediate(context.Background(), request, submission, actor.InputRequest{
		IdempotencyKey: "cpi:test", Kind: "message", Payload: []byte(`{"text":"hi"}`),
	})
	if !errors.Is(err, actor.ErrInputUnavailable) {
		t.Fatalf("error=%v, want ErrInputUnavailable", err)
	}
	if ClassifyInputError(err).Class != InputFailureRetryable {
		t.Fatalf("suspended immediate error must be retryable: %+v", ClassifyInputError(err))
	}
	if len(resumer.resumed) != 0 || len(resumer.recovered) != 0 || len(runtime.inputCalls) != 0 {
		t.Fatalf("immediate path woke actor: resumed=%v recovered=%v inputCalls=%d",
			resumer.resumed, resumer.recovered, len(runtime.inputCalls))
	}

	// An active aggregate proceeds through Ready+Input without Resume/Recover.
	store.record.State = "active"
	if _, _, err := handler.DeliverInputImmediate(context.Background(), request, submission, actor.InputRequest{
		IdempotencyKey: "cpi:test", Kind: "message", Payload: []byte(`{"text":"hi"}`),
	}); err != nil {
		t.Fatalf("active immediate delivery failed: %v", err)
	}
	if len(resumer.resumed) != 0 || len(resumer.recovered) != 0 || len(runtime.inputCalls) != 1 {
		t.Fatalf("active immediate delivery resumed=%v recovered=%v calls=%d",
			resumer.resumed, resumer.recovered, len(runtime.inputCalls))
	}
}
