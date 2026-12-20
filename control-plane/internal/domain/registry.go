package domain

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"strconv"
	"time"

	"github.com/google/uuid"
)

type Agent struct {
	ID              uuid.UUID `json:"id"`
	TenantID        string    `json:"tenantId"`
	Name            string    `json:"name"`
	Enabled         bool      `json:"enabled"`
	IsDefault       bool      `json:"isDefault"`
	IsolationPolicy string    `json:"isolationPolicy"`
	// HarnessAdapter selects the runtime harness this Agent is pinned to
	// ("pi-durable" or "openai-agents"). It is immutable after registration:
	// switching adapters requires registering a new Agent.
	HarnessAdapter string    `json:"harnessAdapter"`
	CreatedAt      time.Time `json:"createdAt"`
}

// Harness adapter identifiers. The wire values are frozen; they are also the
// keys of actor.Profile.AdapterTemplates and the values reported by a runtime's
// /capabilities.harness field.
const (
	HarnessAdapterPiDurable    = "pi-durable"
	HarnessAdapterOpenAIAgents = "openai-agents"
)

// DefaultHarnessAdapter is used when a registration omits harnessAdapter.
const DefaultHarnessAdapter = HarnessAdapterPiDurable

// ValidHarnessAdapter reports whether value is a supported harness adapter.
func ValidHarnessAdapter(value string) bool {
	return value == HarnessAdapterPiDurable || value == HarnessAdapterOpenAIAgents
}

// NormalizeHarnessAdapter defaults an empty adapter to pi-durable. Callers must
// still validate the result with ValidHarnessAdapter.
func NormalizeHarnessAdapter(value string) string {
	if value == "" {
		return DefaultHarnessAdapter
	}
	return value
}

type Binding struct {
	ID            uuid.UUID `json:"id"`
	TenantID      string    `json:"tenantId"`
	AgentID       uuid.UUID `json:"agentId"`
	AggregateID   string    `json:"aggregateId,omitempty"`
	ClusterID     string    `json:"clusterId"`
	Atespace      string    `json:"atespace"`
	ActorName     string    `json:"actorName"`
	ActorUID      string    `json:"actorUid"`
	HarnessID     string    `json:"harnessId"`
	CredentialRef string    `json:"credentialRef"`
}

type Registration struct {
	Name            string `json:"name"`
	ClusterID       string `json:"clusterId"`
	Atespace        string `json:"atespace"`
	ActorName       string `json:"actorName"`
	CredentialRef   string `json:"credentialRef"`
	IsDefault       bool   `json:"isDefault"`
	IsolationPolicy string `json:"isolationPolicy"`
	// HarnessAdapter is the harness the Actor must report on /capabilities.
	// Empty defaults to pi-durable.
	HarnessAdapter string `json:"harnessAdapter"`
}

type RegisteredAgent struct {
	Agent   Agent   `json:"agent"`
	Binding Binding `json:"binding"`
}

// Bootstrap is operator supplied, never accepted from tenant requests.
type Bootstrap struct {
	TenantID string `json:"tenantId"`
	Registration
	// Filled by an authenticated probe before opening the migration transaction.
	Binding Binding `json:"-"`
}

type APIKey struct {
	ID       uuid.UUID `json:"id"`
	TenantID string    `json:"tenantId"`
	Key      string    `json:"key,omitempty"`
}

type Tenant struct {
	ID        string    `json:"id"`
	CreatedAt time.Time `json:"createdAt"`
}

type APIKeySummary struct {
	ID        uuid.UUID  `json:"id"`
	TenantID  string     `json:"tenantId"`
	CreatedAt time.Time  `json:"createdAt"`
	RevokedAt *time.Time `json:"revokedAt"`
}

// AggregateBinding is the operator-facing view of an aggregate's dedicated
// actor mapping.
type AggregateBinding struct {
	TenantID       string     `json:"tenantId"`
	AgentID        uuid.UUID  `json:"agentId"`
	AggregateID    string     `json:"aggregateId"`
	State          string     `json:"state"`
	ActorName      string     `json:"actorName"`
	Generation     int        `json:"generation"`
	ActorUID       string     `json:"actorUid,omitempty"`
	BindingID      *uuid.UUID `json:"bindingId,omitempty"`
	HarnessID      string     `json:"harnessId,omitempty"`
	LastActivityAt *time.Time `json:"lastActivityAt,omitempty"`
	LastError      string     `json:"lastError,omitempty"`
	CreatedAt      time.Time  `json:"createdAt"`
	UpdatedAt      time.Time  `json:"updatedAt"`
}

// AggregateBindingRecord is the internal aggregate_bindings row used by the
// lazy provisioning state machine.
type AggregateBindingRecord struct {
	TenantID           string
	AgentID            uuid.UUID
	AggregateID        string
	ActiveBindingID    *uuid.UUID
	DesiredActorName   string
	Generation         int
	State              string
	LeaseOwner         *string
	LeaseExpiresAt     *time.Time
	LastActivityAt     *time.Time
	LastError          *string
	CreatedAt          time.Time
	UpdatedAt          time.Time
	RetryCount         int
	NextRetryAt        *time.Time
	EgressTemplateHash *string
	SuspendedAt        *time.Time
}

const (
	AggregateClaimReuse   = "reuse"
	AggregateClaimClaimed = "claimed"
	AggregateClaimResume  = "resume"
	AggregateClaimWait    = "wait"
)

// ErrAggregateQuota means the agent already has the maximum number of
// non-retired dedicated aggregate bindings.
var ErrAggregateQuota = errors.New("aggregate quota exceeded")

// ErrAggregateInFlight means a retire/reset/suspend was rejected because the
// aggregate still has queued or admitted requests.
var ErrAggregateInFlight = errors.New("aggregate has in-flight requests")

// ErrAggregateNotActive means a manual suspend was rejected because the
// aggregate is not in the active state.
var ErrAggregateNotActive = errors.New("aggregate is not active")

// ErrAggregateNotSuspended means a manual resume was rejected because the
// aggregate is not in the suspended state.
var ErrAggregateNotSuspended = errors.New("aggregate is not suspended")

// ErrAggregateStateChanged means a conditional aggregate update missed because
// the row changed concurrently. The caller may retry or inspect the view.
var ErrAggregateStateChanged = errors.New("aggregate state changed concurrently")

type AggregateClaim struct {
	Outcome   string
	BindingID uuid.UUID
	Record    AggregateBindingRecord
}

// DedicatedActorName derives the DNS-1123 label for a dedicated aggregate
// actor. The canonical encoding and hash version are permanent: changing them
// would orphan pi-durable harness state.
func DedicatedActorName(clusterID, atespace, tenantID string, agentID uuid.UUID, aggregateID string) string {
	return DedicatedActorNameForGeneration(clusterID, atespace, tenantID, agentID, aggregateID, 1)
}

// DedicatedActorNameForGeneration derives the DNS-1123 label for a dedicated
// aggregate actor at a given generation. Generation <= 1 preserves the frozen
// v1 encoding byte-for-byte. Generation > 1 uses a versioned, length-prefixed
// v2 canonical encoding that adds the generation so a reset can provision a
// clean Actor/harness namespace without changing historical bindings.
func DedicatedActorNameForGeneration(clusterID, atespace, tenantID string, agentID uuid.UUID, aggregateID string, generation int) string {
	agent := agentID.String()
	if generation <= 1 {
		canonical := "v1:" +
			strconv.Itoa(len(clusterID)) + ":" + clusterID +
			strconv.Itoa(len(atespace)) + ":" + atespace +
			strconv.Itoa(len(tenantID)) + ":" + tenantID +
			strconv.Itoa(len(agent)) + ":" + agent +
			strconv.Itoa(len(aggregateID)) + ":" + aggregateID
		sum := sha256.Sum256([]byte(canonical))
		return "agg-" + hex.EncodeToString(sum[:])[:32]
	}
	canonical := "v2:" +
		strconv.Itoa(len(clusterID)) + ":" + clusterID +
		strconv.Itoa(len(atespace)) + ":" + atespace +
		strconv.Itoa(len(tenantID)) + ":" + tenantID +
		strconv.Itoa(len(agent)) + ":" + agent +
		strconv.Itoa(len(aggregateID)) + ":" + aggregateID +
		strconv.Itoa(len("gen")) + ":" + "gen" +
		strconv.Itoa(generation)
	sum := sha256.Sum256([]byte(canonical))
	return "agg-" + hex.EncodeToString(sum[:])[:32]
}
