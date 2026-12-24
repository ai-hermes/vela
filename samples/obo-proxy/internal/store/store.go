// Package store defines the provider registry and audit storage contract plus
// an in-memory implementation. The Postgres implementation lives in
// postgres.go.
package store

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"
	"unicode"
)

// ErrNotFound is returned when a provider does not exist (or is not visible to
// the requested tenant).
var ErrNotFound = errors.New("provider not found")

// ErrConflict is returned when creating a provider whose id already exists.
var ErrConflict = errors.New("provider already exists")

// Provider is the persisted provider registration. SecretCipher holds the
// AES-256-GCM ciphertext (nonce || sealed secret); the plaintext client secret
// never enters this type.
type Provider struct {
	ID            string
	Tenant        string
	TokenEndpoint string
	ClientID      string
	SecretCipher  []byte
	SecretVersion int
	Scopes        []string
	Agents        []string
	CreatedAt     time.Time
	UpdatedAt     time.Time
}

// View is the admin-facing, secret-free representation of a provider.
type View struct {
	ID            string    `json:"id"`
	Tenant        string    `json:"tenant"`
	TokenEndpoint string    `json:"tokenEndpoint"`
	ClientID      string    `json:"clientId"`
	Scopes        []string  `json:"scopes"`
	Agents        []string  `json:"agents,omitempty"`
	HasSecret     bool      `json:"hasSecret"`
	CreatedAt     time.Time `json:"createdAt"`
	UpdatedAt     time.Time `json:"updatedAt"`
}

// AuditEntry is one observed token exchange, recorded without any token,
// secret or header material.
type AuditEntry struct {
	Tenant   string
	Provider string
	Agent    string
	Result   string
	At       time.Time
}

// AuditSummary is a safe, low-cardinality per-provider exchange summary.
type AuditSummary struct {
	Provider string           `json:"provider"`
	Total    int64            `json:"total"`
	Results  map[string]int64 `json:"results"`
}

// Store is the provider persistence contract. Implementations are responsible
// for strict tenant/agent/provider isolation.
type Store interface {
	Create(ctx context.Context, p *Provider) error
	// GetByTenant returns a provider only when it belongs to tenant (used by
	// the token exchange path). Cross-tenant access returns ErrNotFound.
	GetByTenant(ctx context.Context, tenant, id string) (*Provider, error)
	// Get returns a provider by id regardless of tenant (admin path).
	Get(ctx context.Context, id string) (*Provider, error)
	List(ctx context.Context, tenant string) ([]*Provider, error)
	// Update atomically loads the provider and applies mutate in place; the
	// updated provider is persisted only if mutate returns changed == true.
	Update(ctx context.Context, id string, mutate func(*Provider) (bool, error)) (*Provider, error)
	Delete(ctx context.Context, id string) (bool, error)
	RecordAudit(ctx context.Context, e AuditEntry) error
	AuditSummary(ctx context.Context, tenant string) ([]AuditSummary, error)
	Close() error
}

var idReplacement = func(r rune) bool {
	return !(r == '-' || r == '_' || r == '.' || unicode.IsLetter(r) || unicode.IsDigit(r))
}

// ValidateID validates a provider/tenant identifier.
func ValidateID(s string) error {
	if s == "" || len(s) > 128 {
		return errors.New("identifier must be 1..128 characters")
	}
	if s[0] == '.' || s[0] == '-' || s[0] == '_' {
		return errors.New("identifier must start with a letter or digit")
	}
	if strings.IndexFunc(s, idReplacement) >= 0 {
		return errors.New("identifier contains invalid characters")
	}
	return nil
}

// ValidateAgent validates an agent identifier (opaque, no whitespace/control).
func ValidateAgent(s string) error {
	if s == "" || len(s) > 256 {
		return errors.New("agent must be 1..256 characters")
	}
	for _, r := range s {
		if unicode.IsSpace(r) || unicode.IsControl(r) {
			return errors.New("agent contains whitespace or control characters")
		}
	}
	return nil
}

// ValidateProvider checks the identity fields of a provider registration.
func ValidateProvider(p *Provider) error {
	if err := ValidateID(p.ID); err != nil {
		return fmt.Errorf("id: %w", err)
	}
	if err := ValidateID(p.Tenant); err != nil {
		return fmt.Errorf("tenant: %w", err)
	}
	if p.ClientID == "" || len(p.ClientID) > 512 {
		return errors.New("clientId must be 1..512 characters")
	}
	if p.TokenEndpoint == "" {
		return errors.New("tokenEndpoint must be set")
	}
	if len(p.SecretCipher) == 0 || p.SecretVersion < 1 {
		return errors.New("a clientSecret is required")
	}
	seen := make(map[string]bool, len(p.Agents))
	for _, a := range p.Agents {
		if err := ValidateAgent(a); err != nil {
			return fmt.Errorf("agents: %w", err)
		}
		if seen[a] {
			return fmt.Errorf("agents: duplicate %q", a)
		}
		seen[a] = true
	}
	for _, s := range p.Scopes {
		if s == "" || strings.ContainsAny(s, " \t\r\n") {
			return errors.New("scopes must not contain whitespace or empty entries")
		}
	}
	return nil
}

// ViewOf builds the secret-free admin view.
func ViewOf(p *Provider) View {
	scopes := append([]string(nil), p.Scopes...)
	agents := append([]string(nil), p.Agents...)
	return View{
		ID: p.ID, Tenant: p.Tenant, TokenEndpoint: p.TokenEndpoint,
		ClientID: p.ClientID, Scopes: scopes, Agents: agents,
		HasSecret: len(p.SecretCipher) > 0, CreatedAt: p.CreatedAt, UpdatedAt: p.UpdatedAt,
	}
}
