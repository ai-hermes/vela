package domain

import (
	"time"

	"github.com/google/uuid"
)

// TenantCredential identifies the tenant and API key row behind a valid
// tenant API key. The plaintext key itself is never persisted.
type TenantCredential struct {
	TenantID string
	APIKeyID uuid.UUID
}

// ConsoleSession is a server-side browser session. Only the SHA-256 hash of
// the cookie token is stored in PostgreSQL.
type ConsoleSession struct {
	ID             uuid.UUID
	CSRFToken      string
	Kind           string
	TenantID       string
	APIKeyID       *uuid.UUID
	CredentialHash string
	LastSeenAt     time.Time
	ExpiresAt      time.Time
}

// ConsoleSessionInput describes a session to create. TTL must be positive.
type ConsoleSessionInput struct {
	Kind           string
	TenantID       string
	APIKeyID       *uuid.UUID
	CredentialHash string
	TTL            time.Duration
}

// NewConsoleSession carries the newly issued plaintext cookie token and CSRF
// token. Neither is stored in plaintext server-side.
type NewConsoleSession struct {
	Token     string
	CSRFToken string
	ExpiresAt time.Time
}
