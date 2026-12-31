package domain

import "encoding/json"

type RequestCancellation struct {
	Reason string `json:"reason"`
}

// RequestCancellationFor projects the persisted cancellation intent and the
// settled result together. A deadline intent alone cannot classify the outcome.
func RequestCancellationFor(status, cancelReason string, hasSubmission bool, raw json.RawMessage) *RequestCancellation {
	if status != "failed" || cancelReason != "deadline_exceeded" {
		return nil
	}
	var result struct {
		Status string `json:"status"`
		Reason string `json:"reason"`
	}
	if err := json.Unmarshal(raw, &result); err != nil {
		return nil
	}
	if hasSubmission && result.Status == "unanswered" && result.Reason == "aborted" ||
		!hasSubmission && result.Status == "actor_failed" && result.Reason == "cancelled" {
		return &RequestCancellation{Reason: cancelReason}
	}
	return nil
}
