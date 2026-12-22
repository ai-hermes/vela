package domain

import (
	"encoding/json"
	"time"

	"github.com/google/uuid"
)

// PendingInput is the neutral runtime pendingInputs[] element mirrored into a
// control-plane wait. Raw JSON fields keep the display snapshot faithful to
// the runtime without inventing wire semantics.
type PendingInput struct {
	ID        string          `json:"id"`
	Kind      string          `json:"kind"`
	CallID    string          `json:"callId,omitempty"`
	Name      string          `json:"name,omitempty"`
	Arguments json.RawMessage `json:"arguments,omitempty"`
	Summary   string          `json:"summary,omitempty"`
	CreatedAt json.RawMessage `json:"createdAt,omitempty"`
	ExpiresAt json.RawMessage `json:"expiresAt,omitempty"`
}

// RequestObservation is one GET /submissions/:id observation for an admitted
// request. IssuedAt is the DB clock time captured when the reconciler loaded
// its candidate batch, before issuing the runtime GET; observations are
// applied only when IssuedAt advances runtime_observed_at (I4).
type RequestObservation struct {
	RequestID     uuid.UUID
	SubmissionID  int64
	IssuedAt      time.Time
	RuntimeState  string
	PendingInputs []PendingInput
}

// OpenedWait describes one wait newly created by a runtime observation so the
// reconciler can audit it without logging display arguments.
type OpenedWait struct {
	ID        uuid.UUID
	PendingID string
	Kind      string
	Name      string
}

// ObservationResult reports whether an observation was applied and which
// waits it opened.
type ObservationResult struct {
	Applied bool
	Opened  []OpenedWait
}

// SettleRequestInput is the single terminal transition input (I6). Status is
// completed or failed; LastError is ignored for completed. Completed requires
// an admitted request; failed settles both queued and admitted requests.
type SettleRequestInput struct {
	ID        uuid.UUID
	Status    string
	Result    json.RawMessage
	LastError string
}

// ResolveWaitParams performs the first-writer-wins open -> resolved transition
// for one wait (I1).
type ResolveWaitParams struct {
	ID               uuid.UUID
	RequestUUID      uuid.UUID
	ResolutionKind   string
	ResolutionSource string
	Resolution       json.RawMessage
	ResolutionKey    *string
	ResolutionHash   *string
	ResolvedBy       *string
}

// RequestWait is the control-plane view of vela.request_waits.
type RequestWait struct {
	ID               uuid.UUID
	TenantID         string
	AgentID          uuid.UUID
	SubjectType      string
	RequestUUID      *uuid.UUID
	SubjectRef       *string
	SubmissionID     *int64
	PendingID        *string
	Kind             string
	Name             *string
	CallID           *string
	Display          json.RawMessage
	Route            json.RawMessage
	State            string
	DeadlineAt       time.Time
	ResolutionKind   *string
	ResolutionSource *string
	Resolution       json.RawMessage
	ResolutionKey    *string
	ResolutionHash   *string
	ResolvedBy       *string
	ChildRequestID   *uuid.UUID
	DeliveryAttempts int
	NextAttemptAt    *time.Time
	ClaimGen         int64
	LeaseOwner       *string
	LeaseExpiresAt   *time.Time
	LastError        *string
	CreatedAt        time.Time
	UpdatedAt        time.Time
	ResolvedAt       *time.Time
	AcceptedAt       *time.Time
	ClearedAt        *time.Time
}
