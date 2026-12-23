package worker

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"strings"
	"testing"

	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/ai-hermes/vela/control-plane/internal/metrics"
	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus/testutil"
)

type subagentObserveStore struct {
	reconcileStoreStub
	result domain.ObservationResult
}

func (s *subagentObserveStore) ObserveRequest(context.Context, domain.RequestObservation) (domain.ObservationResult, error) {
	return s.result, nil
}

func TestReconcilerSubagentAuditAndMetricsAreSafe(t *testing.T) {
	const secretPrompt = "TOP_SECRET_SUBAGENT_PROMPT"
	submission := int64(42)
	request := domain.Request{
		ID: uuid.New(), TenantID: "tenant-a", AgentID: uuid.New(),
		RequestID: "req-1", HarnessID: "pi-durable", ActorSubmissionID: &submission,
	}
	waitID := uuid.New()
	childID := uuid.New()
	targetID := uuid.New()
	store := &subagentObserveStore{result: domain.ObservationResult{
		Applied: true,
		Opened: []domain.OpenedWait{
			{ID: waitID, PendingID: "p1", Kind: "subagent_call", Name: "call_agent"},
			{ID: uuid.New(), PendingID: "p2", Kind: "subagent_call", Name: "call_agent"},
		},
		Dispatched: []domain.SubagentDispatched{{
			WaitID: waitID, PendingID: "p1", ChildRequestID: childID, TargetAgentID: targetID,
		}},
		Rejected: []domain.SubagentRejection{{
			WaitID: uuid.New(), PendingID: "p2", Kind: "subagent_call", Name: "call_agent",
			Code: domain.SubagentCodeForbidden, Message: "subagent alias is not allowed",
			Resolved: true,
		}},
	}}
	var buffer bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&buffer, nil))
	reconciler := &Reconciler{Store: store, Logger: logger}
	raw, err := json.Marshal(map[string]any{
		"status": "interrupted",
		"pendingInputs": []map[string]any{{
			"id": "p1", "kind": "subagent_call", "name": "call_agent",
			"arguments": map[string]string{"agent": "analyst", "prompt": secretPrompt},
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	createdBefore := testutil.ToFloat64(metrics.Default().SubagentDispatches.WithLabelValues("created"))
	forbiddenBefore := testutil.ToFloat64(metrics.Default().SubagentDispatches.WithLabelValues("forbidden"))
	reconciler.observe(context.Background(), logger, request, raw)

	out := buffer.String()
	for _, want := range []string{
		`"audit_event":"request.subagent.dispatch"`,
		`"audit_result":"success"`,
		`"audit_result":"denied"`,
		`"code":"forbidden"`,
		`"child_request_id":"` + childID.String() + `"`,
		`"target_agent_id":"` + targetID.String() + `"`,
		`"audit_event":"request.input"`,
		`"source":"runtime"`,
	} {
		if !strings.Contains(out, want) {
			t.Fatalf("audit log missing %q: %s", want, out)
		}
	}
	if strings.Contains(out, secretPrompt) {
		t.Fatalf("audit log leaked subagent prompt: %s", out)
	}
	if got := testutil.ToFloat64(metrics.Default().SubagentDispatches.WithLabelValues("created")); got != createdBefore+1 {
		t.Fatalf("created metric = %v, want %v", got, createdBefore+1)
	}
	if got := testutil.ToFloat64(metrics.Default().SubagentDispatches.WithLabelValues("forbidden")); got != forbiddenBefore+1 {
		t.Fatalf("forbidden metric = %v, want %v", got, forbiddenBefore+1)
	}
}

func TestReconcilerSubagentRejectionAuditRequiresSuccessfulResolution(t *testing.T) {
	submission := int64(42)
	request := domain.Request{
		ID: uuid.New(), TenantID: "tenant-a", AgentID: uuid.New(),
		RequestID: "req-unresolved", HarnessID: "pi-durable", ActorSubmissionID: &submission,
	}
	waitID := uuid.New()
	store := &subagentObserveStore{result: domain.ObservationResult{
		Applied: true,
		Rejected: []domain.SubagentRejection{{
			WaitID: waitID, PendingID: "p-unresolved", Kind: "subagent_call", Name: "call_agent",
			Code: domain.SubagentCodeForbidden, Message: "subagent alias is not allowed",
			Resolved: false,
		}},
	}}
	var buffer bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&buffer, nil))
	reconciler := &Reconciler{Store: store, Logger: logger}
	raw, err := json.Marshal(map[string]any{
		"status": "interrupted",
		"pendingInputs": []map[string]any{{
			"id": "p-unresolved", "kind": "subagent_call", "name": "call_agent",
			"arguments": map[string]string{"agent": "analyst", "prompt": "secret"},
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	forbiddenBefore := testutil.ToFloat64(metrics.Default().SubagentDispatches.WithLabelValues("forbidden"))
	reconciler.observe(context.Background(), logger, request, raw)
	out := buffer.String()
	if !strings.Contains(out, `"audit_event":"request.subagent.dispatch"`) ||
		!strings.Contains(out, `"result":"unresolved"`) {
		t.Fatalf("unresolved rejection audit missing: %s", out)
	}
	if strings.Contains(out, `"audit_event":"request.input"`) {
		t.Fatalf("unresolved rejection emitted error-injection audit: %s", out)
	}
	if got := testutil.ToFloat64(metrics.Default().SubagentDispatches.WithLabelValues("forbidden")); got != forbiddenBefore {
		t.Fatalf("unresolved rejection incremented forbidden metric: %v -> %v", forbiddenBefore, got)
	}
}
