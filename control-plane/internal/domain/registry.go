package domain

import (
	"time"

	"github.com/google/uuid"
)

type Agent struct {
	ID        uuid.UUID `json:"id"`
	TenantID  string    `json:"tenantId"`
	Name      string    `json:"name"`
	Enabled   bool      `json:"enabled"`
	IsDefault bool      `json:"isDefault"`
	CreatedAt time.Time `json:"createdAt"`
}

type Binding struct {
	ID            uuid.UUID `json:"id"`
	TenantID      string    `json:"tenantId"`
	AgentID       uuid.UUID `json:"agentId"`
	ClusterID     string    `json:"clusterId"`
	Atespace      string    `json:"atespace"`
	ActorName     string    `json:"actorName"`
	ActorUID      string    `json:"actorUid"`
	HarnessID     string    `json:"harnessId"`
	CredentialRef string    `json:"credentialRef"`
}

type Registration struct {
	Name          string `json:"name"`
	ClusterID     string `json:"clusterId"`
	Atespace      string `json:"atespace"`
	ActorName     string `json:"actorName"`
	CredentialRef string `json:"credentialRef"`
	IsDefault     bool   `json:"isDefault"`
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
