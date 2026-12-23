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
	// LeaseExpired reports that the row's previous lease elapsed without a
	// writeback. That timed-out attempt is already reflected in
	// Delivery.Attempts.
	LeaseExpired bool
}

// CallbackClaimResult is the outcome of one callback outbox claim pass.
type CallbackClaimResult struct {
	Deliveries []CallbackDeliveryClaim
	// TimedOutDeadEvents holds the event of each expired-lease row whose
	// attempts were exhausted by the lease timeout and moved directly to dead
	// (no further redelivery).
	TimedOutDeadEvents []string
}

// CallbackDeliverySummary is the safe tenant/admin-facing view of a delivery
// row (docs/callbacks.md §6.3). It intentionally has no payload, tenant id,
// dedupe key, endpoint URL, or secret fields.
type CallbackDeliverySummary struct {
	ID             uuid.UUID  `json:"id"`
	EndpointID     *uuid.UUID `json:"endpointId"`
	RequestID      uuid.UUID  `json:"requestId"`
	Event          string     `json:"event"`
	Status         string     `json:"status"`
	Attempts       int        `json:"attempts"`
	LastError      *string    `json:"lastError"`
	LastStatusCode *int       `json:"lastStatusCode"`
	CreatedAt      time.Time  `json:"createdAt"`
	DeliveredAt    *time.Time `json:"deliveredAt"`
	DeadAt         *time.Time `json:"deadAt"`
}

// CallbackDeliveryFilter narrows the tenant/admin delivery list query.
type CallbackDeliveryFilter struct {
	Status     *string
	RequestID  *uuid.UUID
	EndpointID *uuid.UUID
	Event      *string
	CursorTime *time.Time
	CursorID   *uuid.UUID
}
