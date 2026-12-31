package domain

import (
	"encoding/json"
	"math"
	"time"
)

const DeadlineExceededCancelReason = "deadline_exceeded"

// CanRequestDeadlineCancel reports whether a new deadline intent can be
// recorded at the supplied DB time. terminalKnown covers a staged settlement
// or a confirmed runtime terminal outcome while the request row is still active.
func (r Request) CanRequestDeadlineCancel(now time.Time, terminalKnown bool) bool {
	return r.Origin == "tenant" &&
		r.BudgetDeadlineAt != nil && !now.Before(*r.BudgetDeadlineAt) &&
		(r.Status == "queued" || r.Status == "admitted") &&
		r.CancelRequestedAt == nil && r.CancelReason == nil && !terminalKnown
}

// IsDeadlineCancelled classifies the settled outcome from the persisted
// system intent and result. A runtime cancel acknowledgement leaves the
// request active until terminal settlement.
func (r Request) IsDeadlineCancelled() bool {
	if r.Origin != "tenant" || r.Status != "failed" || r.CancelRequestedAt == nil ||
		r.CancelReason == nil || *r.CancelReason != DeadlineExceededCancelReason {
		return false
	}
	var result struct {
		Status string `json:"status"`
		Reason string `json:"reason"`
	}
	if err := json.Unmarshal(r.Result, &result); err != nil {
		return false
	}
	if r.ActorSubmissionID == nil {
		return result.Status == "actor_failed" && result.Reason == "cancelled"
	}
	return result.Status == "unanswered" && result.Reason == "aborted"
}

// DeadlineTerminalUsage extracts one submission's cumulative token usage
// from the raw outcome before result sanitization. Like TokenUsage, it adds
// input and output tokens across usage entries and ignores negative counters.
// An unrepresentable total is treated as an invalid observation.
func DeadlineTerminalUsage(raw json.RawMessage) int64 {
	var result struct {
		Usage []struct {
			InputTokens  int64 `json:"inputTokens"`
			OutputTokens int64 `json:"outputTokens"`
		} `json:"usage"`
	}
	if err := json.Unmarshal(raw, &result); err != nil {
		return 0
	}
	var total int64
	for _, usage := range result.Usage {
		input := max(usage.InputTokens, 0)
		output := max(usage.OutputTokens, 0)
		if input > math.MaxInt64-total || output > math.MaxInt64-total-input {
			return 0
		}
		total += input + output
	}
	return total
}

// DeadlineUsageDelta computes the incremental charge for one request against
// a ledger's own persisted high-water mark. After a charge, persist the
// advanced mark atomically with the ledger write so a replay adds zero.
func DeadlineUsageDelta(reportedTokens, accountedTokens int64) int64 {
	accountedTokens = max(accountedTokens, 0)
	return max(reportedTokens, accountedTokens) - accountedTokens
}
