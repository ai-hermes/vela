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
	CreatedAt       time.Time `json:"createdAt"`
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

type AggregateClaim struct {
	Outcome   string
	BindingID uuid.UUID
	Record    AggregateBindingRecord
}

// DedicatedActorName derives the DNS-1123 label for a dedicated aggregate
// actor. The canonical encoding and hash version are permanent: changing them
// would orphan pi-durable harness state.
func DedicatedActorName(clusterID, atespace, tenantID string, agentID uuid.UUID, aggregateID string) string {
	agent := agentID.String()
	canonical := "v1:" +
		strconv.Itoa(len(clusterID)) + ":" + clusterID +
		strconv.Itoa(len(atespace)) + ":" + atespace +
		strconv.Itoa(len(tenantID)) + ":" + tenantID +
		strconv.Itoa(len(agent)) + ":" + agent +
		strconv.Itoa(len(aggregateID)) + ":" + aggregateID
	sum := sha256.Sum256([]byte(canonical))
	return "agg-" + hex.EncodeToString(sum[:])[:32]
}
