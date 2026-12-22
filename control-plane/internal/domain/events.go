package domain

import (
	"encoding/json"

	"github.com/google/uuid"
)

// ResolvedEventWait identifies one open webhook event wait resolved by a
// tenant POST /v1/events call so the API can audit it without logging payloads.
type ResolvedEventWait struct {
	ID             uuid.UUID
	TenantID       string
	AgentID        uuid.UUID
	HarnessID      string
	RequestUUID    uuid.UUID
	SubmissionID   *int64
	PendingID      *string
	Kind           string
	Name           *string
	ChildRequestID *uuid.UUID
}

// ExpiredWait identifies one open wait resolved by the timeout scanner so the
// worker can audit it without exposing its resolution payload. ResolutionKind
// and ResolutionSource distinguish timer event firing (result/timer) from
// deadline expiry (error/timeout).
type ExpiredWait struct {
	ID               uuid.UUID
	TenantID         string
	AgentID          uuid.UUID
	RequestUUID      *uuid.UUID
	ChildRequestID   *uuid.UUID
	Kind             string
	Name             *string
	PendingID        *string
	ResolutionKind   string
	ResolutionSource string
	Resolution       json.RawMessage
}
