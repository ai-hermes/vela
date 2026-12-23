package domain

import (
	"time"

	"github.com/google/uuid"
)

// CallbackEndpoint is the admin/tenant-facing view of a registered request
// callback endpoint. SecretCiphertext is never serialized; HasSecret reports
// whether a required signing secret is configured.
type CallbackEndpoint struct {
	ID               uuid.UUID  `json:"id"`
	TenantID         string     `json:"tenantId"`
	AgentID          *uuid.UUID `json:"agentId,omitempty"`
	URL              string     `json:"url"`
	Enabled          bool       `json:"enabled"`
	Events           []string   `json:"events"`
	TimeoutMS        int        `json:"timeoutMs"`
	SecretCiphertext []byte     `json:"-"`
	SecretKeyVersion int        `json:"-"`
	HasSecret        bool       `json:"hasSecret"`
	CreatedAt        time.Time  `json:"createdAt"`
	UpdatedAt        time.Time  `json:"updatedAt"`
}
