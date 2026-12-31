package domain

import (
	"encoding/json"
	"math"
	"testing"
	"time"
)

func TestCanRequestDeadlineCancel(t *testing.T) {
	now := time.Date(2026, 12, 31, 12, 0, 0, 0, time.UTC)
	past := now.Add(-time.Second)
	future := now.Add(time.Nanosecond)
	otherReason := "wait_delivery_failed"
	deadlineReason := DeadlineExceededCancelReason
	for _, tt := range []struct {
		name          string
		origin        string
		status        string
		deadline      *time.Time
		requestedAt   *time.Time
		reason        *string
		terminalKnown bool
		want          bool
	}{
		{name: "legacy NULL deadline", origin: "tenant", status: "admitted"},
		{name: "future deadline", origin: "tenant", status: "queued", deadline: &future},
		{name: "at deadline", origin: "tenant", status: "queued", deadline: &now, want: true},
		{name: "past deadline", origin: "tenant", status: "admitted", deadline: &past, want: true},
		{name: "subagent", origin: "subagent", status: "admitted", deadline: &past},
		{name: "unknown origin", origin: "schedule", status: "queued", deadline: &past},
		{name: "intent without reason", origin: "tenant", status: "admitted", deadline: &past, requestedAt: &past},
		{name: "existing reason", origin: "tenant", status: "admitted", deadline: &past, reason: &otherReason},
		{name: "repeated sweep", origin: "tenant", status: "admitted", deadline: &past, requestedAt: &past, reason: &deadlineReason},
		{name: "remote finished before sweep", origin: "tenant", status: "admitted", deadline: &past, terminalKnown: true},
		{name: "settled completed", origin: "tenant", status: "completed", deadline: &past},
		{name: "settled failed", origin: "tenant", status: "failed", deadline: &past},
	} {
		t.Run(tt.name, func(t *testing.T) {
			request := Request{
				Origin: tt.origin, Status: tt.status, BudgetDeadlineAt: tt.deadline,
				CancelRequestedAt: tt.requestedAt, CancelReason: tt.reason,
			}
			if got := request.CanRequestDeadlineCancel(now, tt.terminalKnown); got != tt.want {
				t.Errorf("CanRequestDeadlineCancel() = %t, want %t", got, tt.want)
			}
		})
	}
}

func TestIsDeadlineCancelled(t *testing.T) {
	now := time.Date(2026, 12, 31, 12, 0, 0, 0, time.UTC)
	submissionID := int64(42)
	deadline := DeadlineExceededCancelReason
	manual := "manual_cancel"
	q7 := "wait_delivery_failed"
	const aborted = `{"status":"unanswered","reason":"aborted"}`
	const cancelled = `{"status":"actor_failed","reason":"cancelled"}`
	for _, tt := range []struct {
		name         string
		status       string
		submissionID *int64
		reason       *string
		result       string
		want         bool
	}{
		{name: "aborted after admission", status: "failed", submissionID: &submissionID, reason: &deadline, result: aborted, want: true},
		{name: "cancelled before admission", status: "failed", reason: &deadline, result: cancelled, want: true},
		{name: "natural completion after deadline intent", status: "completed", submissionID: &submissionID, reason: &deadline, result: `{"status":"done"}`},
		{name: "accepted cancellation awaiting harvest", status: "admitted", submissionID: &submissionID, reason: &deadline, result: aborted},
		{name: "aborted without a submission", status: "failed", reason: &deadline, result: aborted},
		{name: "admitted with local cancellation result", status: "failed", submissionID: &submissionID, reason: &deadline, result: cancelled},
		{name: "manual cancellation", status: "failed", submissionID: &submissionID, reason: &manual, result: aborted},
		{name: "no cancel reason", status: "failed", submissionID: &submissionID, result: aborted},
		{name: "Q7 reason has priority", status: "failed", submissionID: &submissionID, reason: &q7, result: aborted},
		{name: "Q7 settled outcome", status: "failed", submissionID: &submissionID, reason: &deadline, result: `{"status":"actor_failed","reason":"wait_delivery_failed"}`},
		{name: "unconfirmed cancellation", status: "failed", submissionID: &submissionID, reason: &deadline, result: `{"status":"actor_failed","reason":"cancel_unconfirmed"}`},
		{name: "other runtime failure", status: "failed", submissionID: &submissionID, reason: &deadline, result: `{"status":"failed","reason":"runtime_error"}`},
		{name: "malformed result", status: "failed", submissionID: &submissionID, reason: &deadline, result: `{"status":"unanswered","reason":"aborted",}`},
	} {
		t.Run(tt.name, func(t *testing.T) {
			request := Request{
				Origin: "tenant", Status: tt.status, ActorSubmissionID: tt.submissionID,
				CancelRequestedAt: &now, CancelReason: tt.reason, Result: json.RawMessage(tt.result),
			}
			if tt.status == "admitted" {
				request.CancelAcceptedAt = &now
			}
			if got := request.IsDeadlineCancelled(); got != tt.want {
				t.Errorf("IsDeadlineCancelled() = %t, want %t", got, tt.want)
			}
		})
	}
}

func TestDeadlineTerminalUsage(t *testing.T) {
	for _, tt := range []struct {
		name string
		raw  string
		want int64
	}{
		{
			name: "aborted with multiple usage entries",
			raw: `{"status":"unanswered","reason":"aborted","usage":[
				{"model":"a","inputTokens":10,"outputTokens":5,"cachedInputTokens":3},
				{"model":"b","inputTokens":8,"outputTokens":2,"reasoningTokens":1}
			]}`,
			want: 25,
		},
		{
			name: "runtime failed",
			raw:  `{"status":"failed","usage":[{"model":"a","inputTokens":4,"outputTokens":1}]}`,
			want: 5,
		},
		{
			name: "completed despite cancellation",
			raw:  `{"status":"done","usage":[{"model":"a","inputTokens":5,"outputTokens":7}]}`,
			want: 12,
		},
		{
			name: "negative counters do not offset valid usage",
			raw: `{"usage":[{"model":"a","inputTokens":-100,"outputTokens":7},
				{"model":"b","inputTokens":5,"outputTokens":-9}]}`,
			want: 12,
		},
		{name: "maximum representable total", raw: `{"usage":[{"inputTokens":9223372036854775806,"outputTokens":1}]}`, want: math.MaxInt64},
		{name: "overflow across entries", raw: `{"usage":[{"inputTokens":9223372036854775807},{"inputTokens":9223372036854775807},{"inputTokens":12}]}`},
		{name: "invalid token type", raw: `{"usage":[{"inputTokens":"12"}]}`},
		{name: "no runtime submission", raw: `{"status":"actor_failed","reason":"cancelled"}`},
		{name: "no usage in sanitized outcome", raw: `{"status":"unanswered","reason":"aborted"}`},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if got := DeadlineTerminalUsage(json.RawMessage(tt.raw)); got != tt.want {
				t.Errorf("DeadlineTerminalUsage() = %d, want %d", got, tt.want)
			}
		})
	}
}

func TestDeadlineUsageDelta(t *testing.T) {
	raw := json.RawMessage(`{"status":"unanswered","reason":"aborted","usage":[
		{"model":"a","inputTokens":12,"outputTokens":3},
		{"model":"b","inputTokens":6,"outputTokens":4}
	]}`)
	total := DeadlineTerminalUsage(raw)
	quotaMark, treeMark := int64(11), int64(15)
	if got := DeadlineUsageDelta(total, treeMark); got != 10 {
		t.Errorf("call-tree delta = %d, want 10", got)
	}
	for _, tt := range []struct {
		name     string
		reported int64
		want     int64
	}{
		{name: "first settlement", reported: total, want: 14},
		{name: "same settlement replayed", reported: total},
		{name: "smaller final report", reported: 20},
		{name: "final usage missing", reported: 0},
		{name: "invalid negative report", reported: -1},
		{name: "higher report adds only the difference", reported: 30, want: 5},
	} {
		got := DeadlineUsageDelta(tt.reported, quotaMark)
		if got != tt.want {
			t.Errorf("%s: quota delta = %d, want %d", tt.name, got, tt.want)
		}
		quotaMark += got
	}
	if quotaMark != 30 {
		t.Errorf("quota high-water mark = %d, want 30", quotaMark)
	}
	if got := DeadlineUsageDelta(math.MaxInt64, math.MinInt64); got != math.MaxInt64 {
		t.Errorf("delta with invalid negative mark = %d, want %d", got, int64(math.MaxInt64))
	}
}
