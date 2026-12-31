package store

import (
	"encoding/json"
	"testing"

	"github.com/ai-hermes/vela/control-plane/internal/callback"
	"github.com/ai-hermes/vela/control-plane/internal/db"
	"github.com/jackc/pgx/v5/pgtype"
)

func TestCallbackRequestCancellationJSON(t *testing.T) {
	const (
		deadline  = "deadline_exceeded"
		cancelled = `{"status":"actor_failed","reason":"cancelled"}`
		aborted   = `{"status":"unanswered","reason":"aborted"}`
	)
	tests := []struct {
		name, status, intent, result string
		admitted, wantCancellation   bool
	}{
		{name: "local cancellation", status: "failed", intent: deadline, result: cancelled, wantCancellation: true},
		{name: "runtime abort", status: "failed", intent: deadline, result: aborted, admitted: true, wantCancellation: true},
		{name: "abort without submission ID", status: "failed", intent: deadline, result: aborted},
		{name: "local cancellation with submission ID", status: "failed", intent: deadline, result: cancelled, admitted: true},
		{name: "manual abort", status: "failed", result: aborted, admitted: true},
		{name: "subagent cancellation", status: "failed", intent: "subagent_budget_exceeded", result: cancelled},
		{name: "unconfirmed outcome", status: "failed", intent: deadline, admitted: true,
			result: `{"status":"actor_failed","reason":"cancel_unconfirmed"}`},
		{name: "Q7 outcome", status: "failed", intent: deadline, admitted: true,
			result: `{"status":"actor_failed","reason":"wait_delivery_failed"}`},
		{name: "completed", status: "completed", intent: deadline, result: `{"status":"done"}`, admitted: true},
		{name: "waiting", status: "admitted", intent: deadline, admitted: true},
		{name: "missing result", status: "failed", intent: deadline, admitted: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			row := db.VelaAgentRequest{
				Status:            tt.status,
				CancelReason:      pgtype.Text{String: tt.intent, Valid: tt.intent != ""},
				ActorSubmissionID: pgtype.Int8{Int64: 77, Valid: tt.admitted},
				Result:            json.RawMessage(tt.result),
			}
			payload := callback.EventPayload{Request: buildCallbackRequestPayload(row, pgtype.Text{}, false)}
			raw, err := marshalBoundedCallbackPayload(payload)
			if err != nil {
				t.Fatal(err)
			}
			check := func(stage string, raw []byte) {
				t.Helper()
				var event struct {
					Request map[string]json.RawMessage `json:"request"`
				}
				if err := json.Unmarshal(raw, &event); err != nil {
					t.Fatal(err)
				}
				cancellation, present := event.Request["cancellation"]
				if present != tt.wantCancellation || present && string(cancellation) != `{"reason":"deadline_exceeded"}` {
					t.Errorf("%s cancellation = %s, present = %v, want present = %v",
						stage, cancellation, present, tt.wantCancellation)
				}
				for _, key := range []string{"failure", "result", "cancelReason"} {
					if _, present := event.Request[key]; present {
						t.Errorf("%s exposed %s: %s", stage, key, raw)
					}
				}
			}
			check("outbox", raw)
			delivery, err := callback.WithAttempt(raw, 2)
			if err != nil {
				t.Fatal(err)
			}
			check("retry", delivery)
		})
	}
}
