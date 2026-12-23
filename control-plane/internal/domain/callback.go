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

// CallbackDelivery is the control-plane view of one outbox row.
type CallbackDelivery struct {
	ID             uuid.UUID
	TenantID       string
	EndpointID     *uuid.UUID
	RequestID      uuid.UUID
	Event          string
	DedupeKey      string
	Payload        []byte
	Status         string
	Attempts       int
	NextAttemptAt  time.Time
	LeaseUntil     *time.Time
	LastError      *string
	LastStatusCode *int
	CreatedAt      time.Time
	DeliveredAt    *time.Time
	DeadAt         *time.Time
}

// CallbackDeliveryClaim is one due outbox row claimed by a delivery worker,
// together with the lease value used as the writeback fence.
type CallbackDeliveryClaim struct {
	Delivery   CallbackDelivery
	LeaseUntil time.Time
	TimeoutMS  int
}
