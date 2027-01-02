package callback

import (
	"encoding/json"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/domain"
)

// RequestPayload is the safe list-shaped request object embedded in callback
// events (docs/callbacks.md §5.2). It intentionally omits prompt, prompt
// preview, result/answer, and raw pending inputs.
type RequestPayload struct {
	ID                string           `json:"id"`
	TenantID          string           `json:"tenantId"`
	AgentID           string           `json:"agentId"`
	HarnessID         string           `json:"harnessId"`
	RequestID         string           `json:"requestId"`
	AggregateID       string           `json:"aggregateId"`
	PromptHash        string           `json:"promptHash"`
	Model             *domain.ModelRef `json:"model"`
	Status            string           `json:"status"`
	ActorSubmissionID *int64           `json:"actorSubmissionId,omitempty"`
	LastError         *string          `json:"lastError,omitempty"`
	Waiting           bool             `json:"waiting"`
	ParentRequestID   *string          `json:"parentRequestId,omitempty"`
	BudgetTokens      *int64           `json:"budgetTokens,omitempty"`
	BudgetDeadlineAt  *time.Time       `json:"budgetDeadlineAt,omitempty"`
	Artifacts         json.RawMessage  `json:"artifacts,omitempty"`
	ProducedArtifacts json.RawMessage  `json:"producedArtifacts,omitempty"`
	CallbackURL       *string          `json:"callbackUrl,omitempty"`
	CreatedAt         time.Time        `json:"createdAt"`
	UpdatedAt         time.Time        `json:"updatedAt"`

	Cancellation *domain.RequestCancellation `json:"cancellation,omitempty"`
}

// PendingInputPayload is the human-actionable pending summary included only
// on request.waiting events. It never carries pendingInputs[].arguments.
type PendingInputPayload struct {
	ID         string    `json:"id"`
	Kind       string    `json:"kind"`
	Name       string    `json:"name"`
	Summary    string    `json:"summary"`
	DeadlineAt time.Time `json:"deadlineAt"`
}

// EventPayload is the signed outbox event body (docs/callbacks.md §5.2).
type EventPayload struct {
	ID           string               `json:"id"`
	Event        string               `json:"event"`
	OccurredAt   time.Time            `json:"occurredAt"`
	Attempt      int                  `json:"attempt"`
	Request      RequestPayload       `json:"request"`
	PendingInput *PendingInputPayload `json:"pendingInput,omitempty"`
}

// WithAttempt renders the stored outbox payload as the request body for one
// delivery attempt. Only the attempt field changes between retries.
func WithAttempt(raw []byte, attempt int) ([]byte, error) {
	var payload EventPayload
	if err := json.Unmarshal(raw, &payload); err != nil {
		return nil, err
	}
	payload.Attempt = attempt
	payload.OccurredAt = payload.OccurredAt.UTC()
	if payload.PendingInput != nil {
		payload.PendingInput.DeadlineAt = payload.PendingInput.DeadlineAt.UTC()
	}
	return json.Marshal(payload)
}
