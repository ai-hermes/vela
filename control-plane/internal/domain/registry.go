package domain

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"regexp"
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
	// HarnessAdapter selects the runtime harness this Agent is pinned to.
	// Values are operator-defined DNS-1123-label-like adapter names (for
	// example "pi-durable", "openai-agents", or a custom adapter declared in
	// actor profile adapterTemplates). It is immutable after registration:
	// switching adapters requires registering a new Agent.
	HarnessAdapter string    `json:"harnessAdapter"`
	CreatedAt      time.Time `json:"createdAt"`
}

// Well-known harness adapter identifiers. Adapter names are operator-defined:
// these constants are only the default/fallback name and a conventional
// identifier, not an allow-list. The wire values are also the keys of
// actor.Profile.AdapterTemplates and the values reported by a runtime's
// /capabilities.harness field.
const (
	HarnessAdapterPiDurable    = "pi-durable"
	HarnessAdapterOpenAIAgents = "openai-agents"
)

// DefaultHarnessAdapter is used when a registration omits harnessAdapter.
const DefaultHarnessAdapter = HarnessAdapterPiDurable

// harnessAdapterNamePattern matches a DNS-1123-label-like adapter name:
// lowercase alphanumeric and hyphens, 1-63 characters, starting and ending
// with an alphanumeric character.
var harnessAdapterNamePattern = regexp.MustCompile(`^[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?$`)

// ValidHarnessAdapterName reports whether value is a valid operator-defined
// harness adapter name. It validates format only; configured availability is
// checked against the cluster profile's adapterTemplates.
func ValidHarnessAdapterName(value string) bool {
	return harnessAdapterNamePattern.MatchString(value)
}

// NormalizeHarnessAdapter defaults an empty adapter to pi-durable. Callers must
// still validate the result with ValidHarnessAdapterName.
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

	ConfigGate BindingConfigGate `json:"-"`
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
	HarnessAdapter    string `json:"harnessAdapter"`
	ConfigSwitchOptIn bool   `json:"configSwitchOptIn,omitempty"`
}

type RegisteredAgent struct {
	Agent   Agent   `json:"agent"`
	Binding Binding `json:"binding"`
}

// ActorBindingLookup is the admin-only identity reverse-lookup result for a
// sample service: it maps a gateway-injected Actor JWT's
// (atespace, actorName, actorUID) coordinates back to the owning tenant/agent.
// It deliberately exposes nothing else: no credential reference, harness id,
// cluster, or binding history.
type ActorBindingLookup struct {
	TenantID  string    `json:"tenantId"`
	AgentID   uuid.UUID `json:"agentId"`
	Isolation string    `json:"isolation"`
	// AggregateID is present only for dedicated bindings.
	AggregateID string `json:"aggregateId,omitempty"`
	// Generation is present only for dedicated bindings that are the active
	// binding of their aggregate.
	Generation int `json:"generation,omitempty"`
}

// OboBinding is the OBO-specific authoritative binding projection. The proxy
// resolves signed gateway Actor coordinates to these four identifiers and uses
// BindingID/ActorUID as the verified identity for credential governance.
type OboBinding struct {
	TenantID  string    `json:"tenantId"`
	AgentID   uuid.UUID `json:"agentId"`
	BindingID uuid.UUID `json:"bindingId"`
	ActorUID  string    `json:"actorUid"`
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

// EmergencyStopClaim pins an attempt to the fenced aggregate generation and
// its immutable Actor binding. Owner is unique for every lease acquisition.
type EmergencyStopClaim struct {
	Binding    Binding
	Generation int
	Owner      string
	FenceEpoch int64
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

// ErrAggregateConfigSwitching reports a temporary configuration switch fence.
var ErrAggregateConfigSwitching = errors.New("aggregate configuration switch in progress")

// ErrAggregateStateChanged means a conditional aggregate update missed because
// the row changed concurrently. The caller may retry or inspect the view.
var ErrAggregateStateChanged = errors.New("aggregate state changed concurrently")

type AggregateClaim struct {
	Outcome    string
	BindingID  uuid.UUID
	Record     AggregateBindingRecord
	FenceEpoch int64
}

type AggregateLease struct {
	TenantID    string
	AgentID     uuid.UUID
	AggregateID string
	BindingID   *uuid.UUID
	State       string
	Owner       string
	Epoch       int64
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

type BindingConfigGate struct {
	Mode, SubstrateVersion string
	MeasuredAt             time.Time
}

const ConfigImageVolumeVersion = "v1.2.0-imgvol.1"

func (g BindingConfigGate) AllowsMaterialization(deployedVersion string) bool {
	return !g.MeasuredAt.IsZero() && g.Mode == "verify" &&
		g.SubstrateVersion == deployedVersion && deployedVersion == ConfigImageVolumeVersion
}
