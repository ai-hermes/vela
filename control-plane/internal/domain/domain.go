package domain

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"time"

	"github.com/google/uuid"
)

const RequestQueuedEvent = "agent.request.queued.v1"

type Request struct {
	ID                uuid.UUID       `json:"id"`
	TenantID          string          `json:"tenantId"`
	AgentID           uuid.UUID       `json:"agentId"`
	BindingID         uuid.UUID       `json:"-"`
	HarnessID         string          `json:"harnessId"`
	RequestID         string          `json:"requestId"`
	AggregateID       string          `json:"aggregateId"`
	Prompt            string          `json:"-"`
	PromptHash        string          `json:"promptHash"`
	Model             *ModelRef       `json:"model"`
	Status            string          `json:"status"`
	ActorSubmissionID *int64          `json:"actorSubmissionId,omitempty"`
	Result            json.RawMessage `json:"result,omitempty"`
	LastError         *string         `json:"lastError,omitempty"`
	CreatedAt         time.Time       `json:"createdAt"`
	UpdatedAt         time.Time       `json:"updatedAt"`
	// Dispatch retry bookkeeping stays internal; tenants only see status
	// and lastError.
	DispatchAttempts      int        `json:"-"`
	DispatchNextAttemptAt *time.Time `json:"-"`
	// Cancel intent and canceler retry bookkeeping stay internal.
	CancelRequestedAt   *time.Time `json:"-"`
	CancelReason        *string    `json:"-"`
	CancelAttempts      int        `json:"-"`
	CancelNextAttemptAt *time.Time `json:"-"`
	CancelClaimGen      int64      `json:"-"`
	CancelAcceptedAt    *time.Time `json:"-"`
	// Call-tree fields stay internal; tenants see parentRequestId on child
	// requests.
	Origin          string     `json:"-"`
	ParentRequestID *uuid.UUID `json:"-"`
	ObservedTokens  int64      `json:"-"`
	// Budget/artifacts metadata is additive on the request API.
	BudgetTokens     *int64          `json:"-"`
	BudgetDeadlineAt *time.Time      `json:"-"`
	Artifacts        json.RawMessage `json:"-"`
	// Loaded for natural-key replay.
	RunBudgetOverrideDigest string `json:"-"`
	// Callback reference/echo stay internal; the Request API exposes the
	// callback endpoint URL as optional callbackUrl.
	CallbackEndpointID *uuid.UUID `json:"-"`
	CallbackURL        *string    `json:"-"`
	// Waiting/PendingInputs are populated by the API from request_waits for
	// tenant-visible wait state; they are not stored on agent_requests.
	Waiting       bool               `json:"-"`
	PendingInputs []PendingInputView `json:"-"`

	// RollbackNotices load for detail and SSE only; list/callbacks omit them.
	RollbackNotices []RollbackNotice `json:"-"`
	// RuntimeState is the last applied runtime GET state (v2 §4.1), used by
	// R1/R2 idle/reconcile decisions. Empty means unknown.
	RuntimeState string `json:"-"`
	// Harvest is the additive terminal-only result of request harvest
	// (request-harvest.md §2.3), for example {"toolCalls":"complete"}. It is
	// written in the settlement transaction, after every harvest step ran.
	Harvest json.RawMessage `json:"-"`
	// IssuedAt is the DB clock time captured with this request's reconciler
	// candidate batch; it orders runtime observations (I4). Not persisted.
	IssuedAt time.Time `json:"-"`
}

type RequestFilter struct {
	AgentID         *uuid.UUID
	Status          *string
	AggregateID     *string
	ParentRequestID *uuid.UUID
	CursorTime      *time.Time
	CursorID        *uuid.UUID
}

type QueuedEvent struct {
	RequestDBID uuid.UUID `json:"requestDbId"`
	TenantID    string    `json:"tenantId"`
	HarnessID   string    `json:"harnessId"`
	RequestID   string    `json:"requestId"`
	Prompt      string    `json:"prompt"`
	PromptHash  string    `json:"promptHash"`
}

type DispatchRecoveryCandidate struct {
	RequestPK      uuid.UUID
	OutboxID       int64
	StreamEntryID  string
	LastEnqueuedAt time.Time
	SweepStartedAt time.Time
}

type OutboxEvent struct {
	ID          int64
	AggregateID uuid.UUID
	EventType   string
	Payload     json.RawMessage
}

func HashPrompt(prompt string) string {
	sum := sha256.Sum256([]byte(prompt))
	return hex.EncodeToString(sum[:])
}
