package store

import (
	"context"
	"errors"
	"fmt"

	"github.com/ai-hermes/vela/control-plane/internal/db"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// ErrCallbackEndpointNotRegistered is returned when a submitted callbackUrl
// does not byte-match an enabled endpoint in the tenant/agent scope.
var ErrCallbackEndpointNotRegistered = errors.New("callback endpoint not registered")

func callbackEndpointFromDB(row db.VelaCallbackEndpoint) domain.CallbackEndpoint {
	endpoint := domain.CallbackEndpoint{
		ID: row.ID, TenantID: row.TenantID, URL: row.URL, Enabled: row.Enabled,
		Events: append([]string(nil), row.Events...), TimeoutMS: int(row.TimeoutMs),
		HasSecret:        len(row.SecretCiphertext) > 0,
		SecretCiphertext: append([]byte(nil), row.SecretCiphertext...),
		SecretKeyVersion: int(row.SecretKeyVersion),
	}
	if row.AgentID.Valid {
		value := row.AgentID.UUID
		endpoint.AgentID = &value
	}
	if row.CreatedAt.Valid {
		endpoint.CreatedAt = row.CreatedAt.Time
	}
	if row.UpdatedAt.Valid {
		endpoint.UpdatedAt = row.UpdatedAt.Time
	}
	return endpoint
}

func (s *Store) CreateCallbackEndpoint(ctx context.Context, endpoint domain.CallbackEndpoint) (domain.CallbackEndpoint, error) {
	params := db.InsertCallbackEndpointParams{
		ID: endpoint.ID, TenantID: endpoint.TenantID, URL: endpoint.URL,
		Enabled: endpoint.Enabled, Events: endpoint.Events, TimeoutMs: int32(endpoint.TimeoutMS),
		SecretCiphertext: endpoint.SecretCiphertext, SecretKeyVersion: int32(endpoint.SecretKeyVersion),
	}
	if endpoint.AgentID != nil {
		params.AgentID = uuid.NullUUID{UUID: *endpoint.AgentID, Valid: true}
	}
	row, err := s.queries.InsertCallbackEndpoint(ctx, params)
	if err != nil {
		return domain.CallbackEndpoint{}, registryError(err)
	}
	return callbackEndpointFromDB(row), nil
}

func (s *Store) ListCallbackEndpoints(ctx context.Context, tenantID string) ([]domain.CallbackEndpoint, error) {
	rows, err := s.queries.ListCallbackEndpoints(ctx, tenantID)
	if err != nil {
		return nil, fmt.Errorf("list callback endpoints: %w", err)
	}
	endpoints := make([]domain.CallbackEndpoint, 0, len(rows))
	for _, row := range rows {
		endpoints = append(endpoints, callbackEndpointFromDB(row))
	}
	return endpoints, nil
}

func (s *Store) GetCallbackEndpoint(ctx context.Context, tenantID string, id uuid.UUID) (domain.CallbackEndpoint, error) {
	row, err := s.queries.GetCallbackEndpoint(ctx, db.GetCallbackEndpointParams{TenantID: tenantID, ID: id})
	if err != nil {
		return domain.CallbackEndpoint{}, err
	}
	return callbackEndpointFromDB(row), nil
}

func (s *Store) UpdateCallbackEndpoint(ctx context.Context, endpoint domain.CallbackEndpoint) (domain.CallbackEndpoint, error) {
	params := db.UpdateCallbackEndpointParams{
		TenantID: endpoint.TenantID, ID: endpoint.ID,
		Enabled: endpoint.Enabled, Events: endpoint.Events, TimeoutMs: int32(endpoint.TimeoutMS),
		SecretCiphertext: endpoint.SecretCiphertext, SecretKeyVersion: int32(endpoint.SecretKeyVersion),
	}
	if endpoint.AgentID != nil {
		params.AgentID = uuid.NullUUID{UUID: *endpoint.AgentID, Valid: true}
	}
	row, err := s.queries.UpdateCallbackEndpoint(ctx, params)
	if err != nil {
		return domain.CallbackEndpoint{}, registryError(err)
	}
	return callbackEndpointFromDB(row), nil
}

func (s *Store) DeleteCallbackEndpoint(ctx context.Context, tenantID string, id uuid.UUID) error {
	rows, err := s.queries.DeleteCallbackEndpoint(ctx, db.DeleteCallbackEndpointParams{TenantID: tenantID, ID: id})
	if err != nil {
		return fmt.Errorf("delete callback endpoint: %w", err)
	}
	if rows == 0 {
		return pgx.ErrNoRows
	}
	return nil
}

// ResolveCallbackEndpointForRequest resolves an exact callbackUrl match against
// enabled endpoints in the tenant whose agent_id is null or equals agentID.
func (s *Store) ResolveCallbackEndpointForRequest(ctx context.Context, tenantID string, agentID uuid.UUID, rawURL string) (uuid.UUID, error) {
	id, err := s.queries.ResolveCallbackEndpointForRequest(ctx, db.ResolveCallbackEndpointForRequestParams{
		TenantID: tenantID, URL: rawURL, AgentID: agentID,
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return uuid.Nil, ErrCallbackEndpointNotRegistered
	}
	if err != nil {
		return uuid.Nil, fmt.Errorf("resolve callback endpoint: %w", err)
	}
	return id, nil
}

// isCallbackEndpointForeignKeyViolation identifies the request -> endpoint FK.
// The resolving SELECT takes FOR KEY SHARE so a concurrent endpoint delete
// waits instead of racing this insert; this mapping is a defensive fallback to
// the documented 4xx instead of surfacing 503.
func isCallbackEndpointForeignKeyViolation(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && pgErr.Code == "23503" &&
		pgErr.ConstraintName == "agent_requests_callback_endpoint_id_fkey"
}

// resolveCallbackEndpointTx resolves and key-share-locks the endpoint inside
// the submit transaction so a concurrent delete waits for the request insert.
func resolveCallbackEndpointTx(ctx context.Context, q *db.Queries, tenantID string, agentID uuid.UUID, rawURL *string) (uuid.NullUUID, error) {
	if rawURL == nil {
		return uuid.NullUUID{}, nil
	}
	id, err := q.ResolveCallbackEndpointForRequest(ctx, db.ResolveCallbackEndpointForRequestParams{
		TenantID: tenantID, URL: *rawURL, AgentID: agentID,
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return uuid.NullUUID{}, ErrCallbackEndpointNotRegistered
	}
	if err != nil {
		return uuid.NullUUID{}, fmt.Errorf("resolve callback endpoint: %w", err)
	}
	return uuid.NullUUID{UUID: id, Valid: true}, nil
}
