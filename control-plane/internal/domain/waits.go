package domain

import (
	"encoding/json"
	"errors"
	"fmt"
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
	// UsageTokens is the cumulative submission usage reported by GET (v2
	// §7.1) when the runtime exposes live usage. Root usage is charged as a
	// delta against the shared call-tree ledger.
	UsageTokens int64
}

// OpenedWait describes one wait newly created by a runtime observation so the
// reconciler can audit it without logging display arguments.
type OpenedWait struct {
	ID        uuid.UUID
	PendingID string
	Kind      string
	Name      string
}

type ToolCallCandidate struct {
	RequestID uuid.UUID
	PendingID string
}

// ObservationResult reports whether an observation was applied and which
// waits it opened.
type ObservationResult struct {
	Applied     bool
	Opened      []OpenedWait
	Unsupported []OpenedWait
	// Dispatched lists subagent children created in this observation.
	Dispatched []SubagentDispatched
	// Rejected lists subagent_call waits resolved immediately as errors.
	Rejected []SubagentRejection
}

// SettleRequestInput is the single terminal transition input (I6). Status is
// completed or failed; LastError is ignored for completed. Completed requires
// an admitted request; failed settles both queued and admitted requests.
type SettleRequestInput struct {
	ID             uuid.UUID       `json:"id"`
	Status         string          `json:"status"`
	Result         json.RawMessage `json:"result,omitempty"`
	LastError      string          `json:"lastError,omitempty"`
	OnlyQueued     bool            `json:"-"`
	OnlyUnadmitted bool            `json:"-"`
}

// HarvestClaim is one staged request claimed by a harvest worker. Settlement
// is the terminal input staged by the reconciler; DeadlineAt bounds every
// harvest step for this request.
type HarvestClaim struct {
	Request    Request
	Settlement SettleRequestInput
	DeadlineAt time.Time
	LeaseOwner string
	// LeaseToken uniquely identifies one claim even when a deadline-based
	// reclaim produces the same owner and expiry as the previous claim.
	LeaseToken uuid.UUID
	// LeaseExpiresAt fences completion against a reclaimed lease, including a
	// reclaim by a worker configured with the same owner string.
	LeaseExpiresAt time.Time
}

// ErrHarvestPending reports that another worker owns the staged settlement.
// Callers must leave the request alone; the harvest worker settles it.
var ErrHarvestPending = errors.New("request harvest is pending")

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

// WaitClaim is one due wait claimed by a deliverer with its claim generation.
type WaitClaim struct {
	Wait     RequestWait
	ClaimGen int64
}

// SettledCancellation identifies a queued request settled directly by the
// canceler.
type SettledCancellation struct {
	ID                uuid.UUID
	TenantID          string
	AgentID           uuid.UUID
	ActorSubmissionID *int64
	CancelReason      *string
}

// CancelClaim is one admitted request claimed by the canceler with its attempt
// generation (cancel_attempts after increment).
type CancelClaim struct {
	Request  Request
	ClaimGen int64
	// Attempt is the number of failure attempts recorded before this claim.
	Attempt int
}

// RequestWait is the control-plane view of vela.request_waits.
type RequestWait struct {
	ID                  uuid.UUID
	TenantID            string
	AgentID             uuid.UUID
	SubjectType         string
	RequestUUID         *uuid.UUID
	SubjectRef          *string
	SubmissionID        *int64
	PendingID           *string
	Kind                string
	Name                *string
	CallID              *string
	Display             json.RawMessage
	Route               json.RawMessage
	State               string
	DeadlineAt          time.Time
	ResolutionKind      *string
	ResolutionSource    *string
	Resolution          json.RawMessage
	ResolutionKey       *string
	ResolutionHash      *string
	ResolvedBy          *string
	ChildRequestID      *uuid.UUID
	DeliveryAttempts    int
	NextAttemptAt       *time.Time
	ClaimGen            int64
	LeaseOwner          *string
	LeaseExpiresAt      *time.Time
	LastError           *string
	LastRejection       *string
	LastRejectionStatus *int
	CreatedAt           time.Time
	UpdatedAt           time.Time
	ResolvedAt          *time.Time
	AcceptedAt          *time.Time
	ClearedAt           *time.Time
}

// PendingInputView is the tenant-facing pendingInputs[] element: the runtime
// display snapshot mirrored into a wait plus control-plane deadline/child/
// lastRejection metadata.
type PendingInputView struct {
	ID             string          `json:"id"`
	Kind           string          `json:"kind"`
	CallID         string          `json:"callId,omitempty"`
	Name           string          `json:"name,omitempty"`
	Arguments      json.RawMessage `json:"arguments,omitempty"`
	Summary        string          `json:"summary,omitempty"`
	CreatedAt      json.RawMessage `json:"createdAt,omitempty"`
	ExpiresAt      json.RawMessage `json:"expiresAt,omitempty"`
	DeadlineAt     time.Time       `json:"deadlineAt"`
	ChildRequestID *uuid.UUID      `json:"childRequestId,omitempty"`
	LastRejection  *string         `json:"lastRejection,omitempty"`
}

// RequestWaitView is the tenant-visible wait summary for one request.
type RequestWaitView struct {
	Waiting       bool
	PendingInputs []PendingInputView
}

var (
	// ErrIdempotencyConflict means an idempotency key was reused with a
	// different normalized request digest.
	ErrIdempotencyConflict = errors.New("idempotency key conflict")
	// ErrInputAlreadyResolved means the target wait is no longer open.
	ErrInputAlreadyResolved = errors.New("input already resolved")
	// ErrWaitTargetNotFound means the request has no submission_input wait
	// with the supplied target pending id.
	ErrWaitTargetNotFound = errors.New("pending input not found")
	// ErrInputKindMismatch means the input kind cannot resolve the wait kind.
	ErrInputKindMismatch = errors.New("input kind does not match pending kind")
	// ErrInputArgumentsOverride means a recovery approval attempted to change saved arguments.
	ErrInputArgumentsOverride   = errors.New("tool_recovery approval does not accept arguments")
	ErrToolCallApprovalOverride = errors.New("tool.call evaluated approval does not accept arguments")
	// ErrInputRequestNotAdmitted means a no-target message cannot be sent to a
	// request that has not been admitted to an Actor yet.
	ErrInputRequestNotAdmitted = errors.New("request has not been submitted to an actor")
	// ErrInputRequestTerminal means a no-target message cannot target a
	// terminal submission (v2 §4.2 / §6).
	ErrInputRequestTerminal = errors.New("message input cannot target a terminal submission")
)

// InputKindMatchesWait applies the runtime v2 §4.1 pending-kind to /input-kind
// mapping for tenant-supplied input kinds.
func InputKindMatchesWait(waitKind, inputKind string) bool {
	switch waitKind {
	case "tool_approval", "tool_recovery":
		return inputKind == "approve" || inputKind == "reject"
	case "clarification":
		return inputKind == "message"
	default:
		return false
	}
}

// ValidateWaitInput applies target-specific rules to an otherwise valid tenant input.
func ValidateWaitInput(waitKind, inputKind string, payload json.RawMessage) error {
	if !InputKindMatchesWait(waitKind, inputKind) {
		return fmt.Errorf("%w: input kind %s does not match pending kind %s", ErrInputKindMismatch, inputKind, waitKind)
	}
	recoveryApproval := waitKind == "tool_recovery" && inputKind == "approve"
	if recoveryApproval && InputPayloadOverridesArguments(payload) {
		return ErrInputArgumentsOverride
	}
	return nil
}

// InputPayloadOverridesArguments reports whether the payload includes an arguments override.
func InputPayloadOverridesArguments(payload json.RawMessage) bool {
	var object map[string]json.RawMessage
	if err := json.Unmarshal(payload, &object); err != nil {
		return false
	}
	_, present := object["arguments"]
	return present
}

// TenantInputParams resolves one open submission_input wait from a tenant
// input. Resolution+claim happen atomically under the request row lock.
type TenantInputParams struct {
	TenantID       string
	RequestUUID    uuid.UUID
	Target         string
	Kind           string
	Payload        json.RawMessage
	IdempotencyKey string
	RequestHash    string
	ResolvedBy     string
	Owner          string
	Lease          time.Duration
	// QueueOnly resolves the wait and inserts the receipt in the queued state
	// without claiming it for immediate delivery (policy-allow continuation).
	QueueOnly bool
	// ReceiptID, when non-zero, is used for the inserted receipt id (stable
	// policy action id for policy continuations).
	ReceiptID   uuid.UUID
	PolicyAudit *PolicyAudit
}

// TenantInputResult is either a receipt replay (Receipt populated) or a
// freshly claimed wait for immediate delivery (Claim populated).
type TenantInputResult struct {
	Replay  bool
	Receipt InputReceipt
	Wait    RequestWait
	Claim   *WaitClaim
}

// InputReceipt is a durable receipt/queue row for a tenant input. Targeted
// wait decisions carry WaitID; no-target messages leave WaitID nil and use the
// row as their delivery queue.
type InputReceipt struct {
	ID                  uuid.UUID
	TenantID            string
	AgentID             uuid.UUID
	RequestUUID         uuid.UUID
	WaitID              *uuid.UUID
	IdempotencyKey      string
	RequestHash         string
	Kind                string
	Payload             json.RawMessage
	State               string
	InputID             *string
	CreatedSubmissionID *int64
	RejectionStatus     *int
	LastError           *string
	DeliveryAttempts    int
	NextAttemptAt       *time.Time
	ClaimGen            int64
	LeaseOwner          *string
	LeaseExpiresAt      *time.Time
	CreatedAt           time.Time
	UpdatedAt           time.Time
	AcceptedAt          *time.Time
	RejectedAt          *time.Time
}

// MessageInputClaim is one claimed no-target message receipt with its fence.
type MessageInputClaim struct {
	Receipt  InputReceipt
	ClaimGen int64
}

// MessageInputPrepareParams checks receipts and enqueues+claims one no-target
// message atomically under the request row lock.
type MessageInputPrepareParams struct {
	TenantID       string
	RequestUUID    uuid.UUID
	Payload        json.RawMessage
	IdempotencyKey string
	RequestHash    string
	Owner          string
	Lease          time.Duration
	// QueueOnly inserts the queued receipt without claiming it for immediate
	// delivery (policy-allow continuation).
	QueueOnly bool
	// ReceiptID, when non-zero, is used for the inserted receipt id (stable
	// policy action id for policy continuations).
	ReceiptID   uuid.UUID
	PolicyAudit *PolicyAudit
}

// MessageInputPrepareResult is either a receipt replay or a freshly claimed
// queued message for immediate delivery.
type MessageInputPrepareResult struct {
	Replay  bool
	Receipt InputReceipt
	Claim   *MessageInputClaim
}

// MessageInputAccept records a runtime 202 for a no-target message.
type MessageInputAccept struct {
	RuntimeInputID      string
	CreatedSubmissionID *int64
}
