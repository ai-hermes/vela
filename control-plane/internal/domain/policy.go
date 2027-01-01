package domain

import (
	"encoding/json"
	"time"

	"github.com/google/uuid"
)

// PolicyHook is the admin-facing view of vela.policy_hooks. SecretCiphertext
// is never serialized; HasSecret indicates that a required signing secret is
// configured. ToolFilter applies only to tool.call subscriptions: nil means
// the hook matches all tools, an empty array matches none (D12 A). Generation
// bumps on every admin update and is pinned at admission (D13 A); it is
// internal to the control plane, never serialized to admin responses.
type PolicyHook struct {
	ID               uuid.UUID  `json:"id"`
	TenantID         string     `json:"tenantId"`
	AgentID          *uuid.UUID `json:"agentId,omitempty"`
	URL              string     `json:"url"`
	Enabled          bool       `json:"enabled"`
	Events           []string   `json:"events"`
	ToolFilter       []string   `json:"toolFilter"`
	Generation       int64      `json:"-"`
	TimeoutMS        int        `json:"timeoutMs"`
	SecretCiphertext []byte     `json:"-"`
	SecretKeyVersion int        `json:"-"`
	HasSecret        bool       `json:"hasSecret"`
	CreatedAt        time.Time  `json:"createdAt"`
	UpdatedAt        time.Time  `json:"updatedAt"`
}

// ToolCallRequestPin is the admission-frozen tool.call gate snapshot stored in
// request_tool_call_pins. It references the selected hook and its generation
// (D13 A) plus the selector instruction the runtime will receive once dispatch
// is enabled (D7 A).
type ToolCallRequestPin struct {
	HookID     uuid.UUID
	Generation int64
	MatchAll   bool
	Selectors  []string
}

// PolicyAction is the pending tenant input action stored in a policy_decision
// wait while the hook decision is pending. Payload stays bounded by the input
// 256 KiB limit and is cleared together with the wait resolution on settle.
type PolicyAction struct {
	ID             string          `json:"id"`
	Event          string          `json:"event"`
	HookID         *uuid.UUID      `json:"hookId,omitempty"`
	Kind           string          `json:"kind"`
	Target         string          `json:"target,omitempty"`
	HasTarget      bool            `json:"hasTarget"`
	Payload        json.RawMessage `json:"payload"`
	IdempotencyKey string          `json:"idempotencyKey"`
	RequestHash    string          `json:"requestHash"`
	ResolvedBy     string          `json:"resolvedBy,omitempty"`
}

// PolicyDecision is the resolved callback/timeout decision stored alongside
// the pending action in the wait resolution.
type PolicyDecision struct {
	Decision   string `json:"decision"`
	Reason     string `json:"reason,omitempty"`
	Source     string `json:"source,omitempty"`
	ResolvedBy string `json:"resolvedBy,omitempty"`
}

// PolicyWaitMeta carries non-sensitive policy hook metadata for a pending
// policy_decision wait (stored in resolution, cleared on settle).
type PolicyWaitMeta struct {
	Event  string     `json:"event"`
	HookID *uuid.UUID `json:"hookId,omitempty"`
}

// PolicyWaitPayload is the JSON document stored in request_waits.resolution
// for subject_type="policy_decision".
type PolicyWaitPayload struct {
	Action   PolicyAction    `json:"action"`
	Policy   PolicyWaitMeta  `json:"policy"`
	Decision *PolicyDecision `json:"decision,omitempty"`
}

// PolicyAudit carries safe decision evidence to the business transaction.
type PolicyAudit struct {
	ActionID   string
	Phase      string
	Actor      string
	Decision   string
	Result     string
	Reason     string
	ReasonCode string
}

const (
	PolicyAuditEvaluation   = "evaluation"
	PolicyAuditContinuation = "continuation"
	PolicyAuditCallback     = "callback"
)

// PolicyDecisionCreateParams creates a policy_decision wait that blocks the
// input action until a policy callback or timeout resolves it.
type PolicyDecisionCreateParams struct {
	TenantID     string
	AgentID      uuid.UUID
	RequestUUID  uuid.UUID
	SubmissionID *int64
	Action       PolicyAction
	DeadlineAt   time.Time
	PolicyAudit  *PolicyAudit
}

// PolicyDecisionPending is the result of creating/finding a pending policy
// decision wait. InputID is the stable inputId returned to tenants across
// pending -> allow replay: the target submission_input wait id for targeted
// actions, or the policy action id (also the continuation receipt id) for
// no-target messages.
type PolicyDecisionPending struct {
	Wait       RequestWait
	Action     PolicyAction
	Replay     bool
	WaitID     uuid.UUID
	InputID    uuid.UUID
	State      string
	Decision   *PolicyDecision
	DeadlineAt time.Time
}

// PolicyDecisionResolveParams resolves a pending policy decision first-writer-
// wins from an authenticated callback. TenantID and HookID scope the lookup so
// a hook can only resolve decisions for its own tenant and hook.
type PolicyDecisionResolveParams struct {
	TenantID   string
	HookID     uuid.UUID
	ActionID   string
	Decision   string
	Reason     string
	ResolvedBy string
}

// PolicyDecisionResult reports a resolved policy decision wait and the
// request it belongs to.
type PolicyDecisionResult struct {
	Wait    RequestWait
	Request Request
	Payload PolicyWaitPayload
}
