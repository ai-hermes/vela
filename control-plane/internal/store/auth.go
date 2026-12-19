package store

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/db"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
)

const (
	consoleSessionKindTenant = "tenant"
	consoleSessionKindAdmin  = "admin"
	sessionTouchInterval     = time.Minute
	maxCredentialLength      = 512
)

func hashSecret(raw string) string {
	sum := sha256.Sum256([]byte(raw))
	return hex.EncodeToString(sum[:])
}

func newRandomToken() (string, error) {
	raw := make([]byte, 32)
	if _, err := rand.Read(raw); err != nil {
		return "", err
	}
	return base64.RawURLEncoding.EncodeToString(raw), nil
}

// AuthenticateCredential validates a tenant API key and returns its tenant and
// key row identity. It never stores or logs the plaintext key.
func (s *Store) AuthenticateCredential(ctx context.Context, token string) (domain.TenantCredential, error) {
	if token == "" || len(token) > maxCredentialLength {
		return domain.TenantCredential{}, pgx.ErrNoRows
	}
	row, err := s.queries.AuthenticateKeyRecord(ctx, hashSecret(token))
	if err != nil {
		return domain.TenantCredential{}, err
	}
	return domain.TenantCredential{TenantID: row.TenantID, APIKeyID: row.ID}, nil
}

// CreateConsoleSession generates a random cookie token and CSRF token, stores
// only the token hash, and returns the plaintext token once.
func (s *Store) CreateConsoleSession(ctx context.Context, input domain.ConsoleSessionInput) (domain.NewConsoleSession, error) {
	if input.TTL <= 0 {
		return domain.NewConsoleSession{}, errors.New("session TTL must be positive")
	}
	switch input.Kind {
	case consoleSessionKindTenant:
		if input.TenantID == "" || input.APIKeyID == nil || input.CredentialHash != "" {
			return domain.NewConsoleSession{}, errors.New("invalid tenant session")
		}
	case consoleSessionKindAdmin:
		if input.TenantID != "" || input.APIKeyID != nil || input.CredentialHash == "" {
			return domain.NewConsoleSession{}, errors.New("invalid admin session")
		}
	default:
		return domain.NewConsoleSession{}, errors.New("invalid session kind")
	}
	token, err := newRandomToken()
	if err != nil {
		return domain.NewConsoleSession{}, err
	}
	csrf, err := newRandomToken()
	if err != nil {
		return domain.NewConsoleSession{}, err
	}
	expiresAt := time.Now().UTC().Add(input.TTL)
	var tenantID pgtype.Text
	if input.TenantID != "" {
		tenantID = pgtype.Text{String: input.TenantID, Valid: true}
	}
	var apiKeyID uuid.NullUUID
	if input.APIKeyID != nil {
		apiKeyID = uuid.NullUUID{UUID: *input.APIKeyID, Valid: true}
	}
	var credentialHash pgtype.Text
	if input.CredentialHash != "" {
		credentialHash = pgtype.Text{String: input.CredentialHash, Valid: true}
	}
	err = s.queries.InsertConsoleSession(ctx, db.InsertConsoleSessionParams{
		ID:             uuid.New(),
		TokenHash:      hashSecret(token),
		CSRFToken:      csrf,
		Kind:           input.Kind,
		TenantID:       tenantID,
		APIKeyID:       apiKeyID,
		CredentialHash: credentialHash,
		ExpiresAt:      pgtype.Timestamptz{Time: expiresAt, Valid: true},
	})
	if err != nil {
		return domain.NewConsoleSession{}, err
	}
	return domain.NewConsoleSession{Token: token, CSRFToken: csrf, ExpiresAt: expiresAt}, nil
}

func (s *Store) GetTenantSession(ctx context.Context, token string) (domain.ConsoleSession, error) {
	if token == "" || len(token) > maxCredentialLength {
		return domain.ConsoleSession{}, pgx.ErrNoRows
	}
	row, err := s.queries.GetTenantConsoleSession(ctx, hashSecret(token))
	if err != nil {
		return domain.ConsoleSession{}, err
	}
	session := domain.ConsoleSession{
		ID:         row.ID,
		CSRFToken:  row.CSRFToken,
		Kind:       row.Kind,
		ExpiresAt:  row.ExpiresAt.Time,
		LastSeenAt: row.LastSeenAt.Time,
	}
	if row.TenantID.Valid {
		session.TenantID = row.TenantID.String
	}
	if row.APIKeyID.Valid {
		value := row.APIKeyID.UUID
		session.APIKeyID = &value
	}
	if row.CredentialHash.Valid {
		session.CredentialHash = row.CredentialHash.String
	}
	s.touchSession(ctx, session.ID, session.LastSeenAt)
	return session, nil
}

func (s *Store) GetAdminSession(ctx context.Context, token, credentialHash string) (domain.ConsoleSession, error) {
	if token == "" || len(token) > maxCredentialLength || credentialHash == "" {
		return domain.ConsoleSession{}, pgx.ErrNoRows
	}
	row, err := s.queries.GetAdminConsoleSession(ctx, db.GetAdminConsoleSessionParams{
		TokenHash: hashSecret(token), CredentialHash: credentialHash,
	})
	if err != nil {
		return domain.ConsoleSession{}, err
	}
	session := domain.ConsoleSession{
		ID:         row.ID,
		CSRFToken:  row.CSRFToken,
		Kind:       row.Kind,
		ExpiresAt:  row.ExpiresAt.Time,
		LastSeenAt: row.LastSeenAt.Time,
	}
	if row.CredentialHash.Valid {
		session.CredentialHash = row.CredentialHash.String
	}
	s.touchSession(ctx, session.ID, session.LastSeenAt)
	return session, nil
}

func (s *Store) touchSession(ctx context.Context, id uuid.UUID, lastSeen time.Time) {
	if !lastSeen.IsZero() && time.Since(lastSeen) < sessionTouchInterval {
		return
	}
	_ = s.queries.TouchConsoleSession(ctx, db.TouchConsoleSessionParams{
		ID: id, IntervalUs: sessionTouchInterval.Microseconds(),
	})
}

func (s *Store) RevokeConsoleSession(ctx context.Context, id uuid.UUID) error {
	return s.queries.RevokeConsoleSession(ctx, id)
}

func (s *Store) CleanupConsoleSessions(ctx context.Context) error {
	return s.queries.DeleteOldConsoleSessions(ctx)
}
