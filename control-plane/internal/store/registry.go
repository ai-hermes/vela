package store

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"errors"
	"strings"

	"github.com/ai-hermes/vela/control-plane/internal/db"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"
)

var (
	ErrAgentDisabled       = errors.New("agent is disabled")
	ErrConflict            = errors.New("registration conflicts with an existing resource")
	ErrInvalid             = errors.New("invalid registry input")
	ErrOboBindingNotFound  = errors.New("obo actor binding not found")
	ErrOboBindingInactive  = errors.New("obo actor binding inactive")
	ErrOboBindingAmbiguous = errors.New("obo actor binding ambiguous")
)

func registryError(err error) error {
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		switch pgErr.Code {
		case "23505":
			return ErrConflict
		case "23503":
			return pgx.ErrNoRows
		}
	}
	return err
}

func (s *Store) CreateTenant(ctx context.Context, tenantID string) error {
	if strings.TrimSpace(tenantID) == "" || len(tenantID) > 128 {
		return ErrInvalid
	}
	return registryError(s.queries.InsertTenant(ctx, tenantID))
}

func (s *Store) IssueKey(ctx context.Context, tenantID string) (domain.APIKey, error) {
	raw := make([]byte, 32)
	if _, err := rand.Read(raw); err != nil {
		return domain.APIKey{}, err
	}
	key := domain.APIKey{ID: uuid.New(), TenantID: tenantID, Key: "acp_" + base64.RawURLEncoding.EncodeToString(raw)}
	if err := s.queries.InsertAPIKey(ctx, db.InsertAPIKeyParams{ID: key.ID, TenantID: tenantID, KeyHash: domain.HashPrompt(key.Key)}); err != nil {
		return domain.APIKey{}, registryError(err)
	}
	return key, nil
}

func (s *Store) ListTenants(ctx context.Context) ([]domain.Tenant, error) {
	rows, err := s.queries.ListTenants(ctx)
	if err != nil {
		return nil, err
	}
	tenants := make([]domain.Tenant, 0, len(rows))
	for _, row := range rows {
		tenants = append(tenants, domain.Tenant{ID: row.ID, CreatedAt: row.CreatedAt.Time})
	}
	return tenants, nil
}

func (s *Store) GetTenant(ctx context.Context, id string) (domain.Tenant, error) {
	row, err := s.queries.GetTenant(ctx, id)
	if err != nil {
		return domain.Tenant{}, err
	}
	return domain.Tenant{ID: row.ID, CreatedAt: row.CreatedAt.Time}, nil
}

func (s *Store) ListAPIKeys(ctx context.Context, tenantID string) ([]domain.APIKeySummary, error) {
	rows, err := s.queries.ListAPIKeys(ctx, tenantID)
	if err != nil {
		return nil, err
	}
	keys := make([]domain.APIKeySummary, 0, len(rows))
	for _, row := range rows {
		key := domain.APIKeySummary{
			ID: row.ID, TenantID: row.TenantID, CreatedAt: row.CreatedAt.Time,
		}
		if row.RevokedAt.Valid {
			value := row.RevokedAt.Time
			key.RevokedAt = &value
		}
		keys = append(keys, key)
	}
	return keys, nil
}

func (s *Store) Authenticate(ctx context.Context, token string) (string, error) {
	if token == "" || len(token) > 512 {
		return "", pgx.ErrNoRows
	}
	return s.queries.AuthenticateKey(ctx, domain.HashPrompt(token))
}

func (s *Store) RevokeKey(ctx context.Context, tenantID string, id uuid.UUID) error {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	q := s.queries.WithTx(tx)
	n, err := q.RevokeAPIKey(ctx, db.RevokeAPIKeyParams{TenantID: tenantID, ID: id})
	if err != nil {
		return err
	}
	if n == 0 {
		return pgx.ErrNoRows
	}
	if err := q.RevokeConsoleSessionsByAPIKey(ctx, id); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

func (s *Store) RegisterAgent(ctx context.Context, tenantID string, input domain.Registration, binding domain.Binding) (domain.RegisteredAgent, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return domain.RegisteredAgent{}, err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	// The DB unique constraint on actor coordinates was relaxed in schema v11
	// to allow immutable binding history. Serialize active-name conflict checks
	// per (cluster, atespace, actor_name) instead.
	if _, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock(hashtextextended($1, 0))",
		"actor:"+binding.ClusterID+":"+binding.Atespace+":"+binding.ActorName); err != nil {
		return domain.RegisteredAgent{}, err
	}
	result, err := registerAgent(ctx, s.queries.WithTx(tx), tenantID, input, binding)
	if err != nil {
		return domain.RegisteredAgent{}, registryError(err)
	}
	if input.ConfigSwitchOptIn {
		key := AssignmentKey{BindingID: result.Binding.ID, ActorUID: result.Binding.ActorUID}
		if err := ensureActorConfigAssignment(ctx, tx, key, true); err != nil {
			return domain.RegisteredAgent{}, err
		}
	}
	return result, tx.Commit(ctx)
}

func registerAgent(ctx context.Context, q *db.Queries, tenantID string, input domain.Registration, binding domain.Binding) (domain.RegisteredAgent, error) {
	return registerAgentWith(ctx, q, tenantID, input, binding, true)
}

func registerAgentBootstrap(ctx context.Context, q *db.Queries, tenantID string, input domain.Registration, binding domain.Binding) (domain.RegisteredAgent, error) {
	return registerAgentWith(ctx, q, tenantID, input, binding, false)
}

func registerAgentWith(ctx context.Context, q *db.Queries, tenantID string, input domain.Registration, binding domain.Binding, includeIsolationPolicy bool) (domain.RegisteredAgent, error) {
	if input.IsolationPolicy == "" {
		input.IsolationPolicy = "shared"
	}
	if input.IsolationPolicy != "shared" && input.IsolationPolicy != "dedicated" {
		return domain.RegisteredAgent{}, ErrInvalid
	}
	if input.ConfigSwitchOptIn && (!includeIsolationPolicy || input.IsolationPolicy != "shared" || binding.AggregateID != "") {
		return domain.RegisteredAgent{}, ErrInvalid
	}
	input.HarnessAdapter = domain.NormalizeHarnessAdapter(input.HarnessAdapter)
	if !domain.ValidHarnessAdapterName(input.HarnessAdapter) {
		return domain.RegisteredAgent{}, ErrInvalid
	}
	if strings.TrimSpace(input.Name) == "" || len(input.Name) > 200 ||
		binding.ActorUID == "" || binding.HarnessID == "" || binding.ClusterID != input.ClusterID ||
		binding.Atespace != input.Atespace || binding.ActorName != input.ActorName || binding.CredentialRef != input.CredentialRef {
		return domain.RegisteredAgent{}, ErrInvalid
	}
	if includeIsolationPolicy {
		inUse, err := q.ActorNameInUse(ctx, db.ActorNameInUseParams{
			ClusterID: binding.ClusterID, Atespace: binding.Atespace, ActorName: binding.ActorName,
		})
		if err != nil {
			return domain.RegisteredAgent{}, err
		}
		if inUse {
			return domain.RegisteredAgent{}, ErrConflict
		}
	}
	var row db.VelaAgent
	var err error
	if includeIsolationPolicy {
		row, err = q.InsertAgent(ctx, db.InsertAgentParams{
			ID: uuid.New(), TenantID: tenantID, Name: input.Name, IsDefault: input.IsDefault,
			IsolationPolicy: input.IsolationPolicy, HarnessAdapter: input.HarnessAdapter,
		})
	} else {
		// Bootstrap runs while applying migration 003, before migration 008
		// adds agents.isolation_policy. The column defaults to shared.
		row, err = q.InsertAgentLegacy(ctx, db.InsertAgentLegacyParams{
			ID: uuid.New(), TenantID: tenantID, Name: input.Name, IsDefault: input.IsDefault,
		})
	}
	if err != nil {
		return domain.RegisteredAgent{}, err
	}
	binding.ID, binding.AgentID, binding.TenantID = uuid.New(), row.ID, tenantID
	var aggregateID pgtype.Text
	if binding.AggregateID != "" {
		aggregateID = pgtype.Text{String: binding.AggregateID, Valid: true}
	}
	if includeIsolationPolicy {
		err = q.InsertBinding(ctx, db.InsertBindingParams{
			ID: binding.ID, TenantID: tenantID, AgentID: row.ID, ClusterID: binding.ClusterID,
			Atespace: binding.Atespace, ActorName: binding.ActorName, ActorUid: binding.ActorUID,
			HarnessID: binding.HarnessID, CredentialRef: binding.CredentialRef, AggregateID: aggregateID,
		})
	} else {
		err = q.InsertBindingLegacy(ctx, db.InsertBindingLegacyParams{
			ID: binding.ID, TenantID: tenantID, AgentID: row.ID, ClusterID: binding.ClusterID,
			Atespace: binding.Atespace, ActorName: binding.ActorName, ActorUid: binding.ActorUID,
			HarnessID: binding.HarnessID, CredentialRef: binding.CredentialRef,
		})
	}
	return domain.RegisteredAgent{Agent: agentFromDB(row), Binding: binding}, err
}

func (s *Store) GetAgent(ctx context.Context, tenantID string, id uuid.UUID) (domain.Agent, error) {
	row, err := s.queries.GetAgent(ctx, db.GetAgentParams{TenantID: tenantID, ID: id})
	return agentFromDB(row), err
}

func (s *Store) ListAgents(ctx context.Context, tenantID string) ([]domain.Agent, error) {
	rows, err := s.queries.ListAgents(ctx, tenantID)
	if err != nil {
		return nil, err
	}
	result := make([]domain.Agent, 0, len(rows))
	for _, row := range rows {
		result = append(result, agentFromDB(row))
	}
	return result, nil
}

func (s *Store) DefaultAgent(ctx context.Context, tenantID string) (uuid.UUID, error) {
	return s.queries.GetDefaultAgent(ctx, tenantID)
}

func (s *Store) SetAgentEnabled(ctx context.Context, tenantID string, id uuid.UUID, enabled bool) (domain.Agent, error) {
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return domain.Agent{}, err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	q := s.queries.WithTx(tx)
	// Take FOR UPDATE explicitly: a plain UPDATE of non-key columns only takes
	// FOR NO KEY UPDATE, which does not conflict with admission's FOR KEY SHARE.
	// FOR UPDATE serializes enable/disable with in-flight admissions and makes
	// new admissions wait until the new enabled state commits.
	if _, err := q.LockAgentForUpdate(ctx, db.LockAgentForUpdateParams{TenantID: tenantID, ID: id}); err != nil {
		return domain.Agent{}, err
	}
	row, err := q.SetAgentEnabled(ctx, db.SetAgentEnabledParams{TenantID: tenantID, ID: id, Enabled: enabled})
	if err != nil {
		return domain.Agent{}, err
	}
	if err := tx.Commit(ctx); err != nil {
		return domain.Agent{}, err
	}
	return agentFromDB(row), nil
}

func (s *Store) GetBinding(ctx context.Context, id uuid.UUID) (domain.Binding, error) {
	row, err := s.queries.GetBinding(ctx, id)
	return bindingFromDB(row), err
}

func (s *Store) GetAgentBinding(ctx context.Context, tenantID string, agentID uuid.UUID) (domain.Binding, error) {
	row, err := s.queries.GetAgentBinding(ctx, db.GetAgentBindingParams{TenantID: tenantID, AgentID: agentID})
	return bindingFromDB(row), err
}

// GetAgentRuntimeBinding returns the shared binding or, for a dedicated Agent,
// one currently active aggregate binding whose runtime can be probed without
// provisioning a new Actor. Callers treat pgx.ErrNoRows as "not yet probed".
func (s *Store) GetAgentRuntimeBinding(ctx context.Context, tenantID string, agentID uuid.UUID) (domain.Binding, error) {
	row, err := s.queries.GetAgentBinding(ctx, db.GetAgentBindingParams{TenantID: tenantID, AgentID: agentID})
	if err == nil {
		return bindingFromDB(row), nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return domain.Binding{}, err
	}
	var dedicated db.VelaActorBinding
	err = s.pool.QueryRow(ctx, `SELECT b.id, b.tenant_id, b.agent_id, b.cluster_id, b.atespace, b.actor_name,
       b.actor_uid, b.harness_id, b.credential_ref, b.created_at, b.aggregate_id
FROM vela.actor_bindings b
JOIN vela.aggregate_bindings a
  ON a.tenant_id = b.tenant_id AND a.agent_id = b.agent_id
 AND a.aggregate_id = b.aggregate_id AND a.active_binding_id = b.id
WHERE b.tenant_id = $1 AND b.agent_id = $2 AND a.state IN ('active', 'suspended')
ORDER BY b.created_at DESC
LIMIT 1`, tenantID, agentID).Scan(
		&dedicated.ID, &dedicated.TenantID, &dedicated.AgentID, &dedicated.ClusterID,
		&dedicated.Atespace, &dedicated.ActorName, &dedicated.ActorUid, &dedicated.HarnessID,
		&dedicated.CredentialRef, &dedicated.CreatedAt, &dedicated.AggregateID,
	)
	if err != nil {
		return domain.Binding{}, err
	}
	return bindingFromDB(dedicated), nil
}

// LookupOboBinding resolves verified gateway Actor coordinates (cluster,
// atespace, actor name, UID) to the single authoritative OBO binding projection.
// Unlike the admin sample lookup it strictly checks every coordinate, returns
// the binding ID, rejects disabled Agents, suspended tenants or a suspended
// global kill switch, and accepts a dedicated binding only when it is its
// aggregate's current active binding in a serviceable state (active/suspended).
// Historical duplicate ownership of the same physical Actor UID fails closed.
func (s *Store) LookupOboBinding(ctx context.Context, clusterID, atespace, actorName, actorUID string) (domain.OboBinding, error) {
	rows, err := s.queries.ListOboBindingRows(ctx, db.ListOboBindingRowsParams{
		ClusterID: clusterID, ActorUid: actorUID,
	})
	if err != nil {
		return domain.OboBinding{}, err
	}
	if len(rows) == 0 {
		return domain.OboBinding{}, ErrOboBindingNotFound
	}
	if len(rows) > 1 {
		return domain.OboBinding{}, ErrOboBindingAmbiguous
	}
	row := rows[0]
	if row.Atespace != atespace || row.ActorName != actorName {
		return domain.OboBinding{}, ErrOboBindingNotFound
	}
	if !row.AgentEnabled || row.TenantSuspendedAt.Valid || row.GlobalSuspendedAt.Valid {
		return domain.OboBinding{}, ErrOboBindingInactive
	}
	switch row.IsolationPolicy {
	case "shared":
		if row.AggregateID.Valid {
			return domain.OboBinding{}, ErrOboBindingInactive
		}
	case "dedicated":
		if !row.AggregateID.Valid || !row.ActiveBindingID.Valid || row.ActiveBindingID.UUID != row.ID ||
			!row.AggregateState.Valid || !serviceableOboAggregateState(row.AggregateState.String) {
			return domain.OboBinding{}, ErrOboBindingInactive
		}
	default:
		return domain.OboBinding{}, ErrOboBindingInactive
	}
	return domain.OboBinding{
		TenantID: row.TenantID, AgentID: row.AgentID, BindingID: row.ID, ActorUID: row.ActorUid,
	}, nil
}

func serviceableOboAggregateState(state string) bool {
	switch state {
	case "active", "suspended":
		return true
	default:
		return false
	}
}

func agentFromDB(row db.VelaAgent) domain.Agent {
	return domain.Agent{
		ID: row.ID, TenantID: row.TenantID, Name: row.Name, Enabled: row.Enabled,
		IsDefault: row.IsDefault, IsolationPolicy: row.IsolationPolicy,
		HarnessAdapter: row.HarnessAdapter, CreatedAt: row.CreatedAt.Time,
	}
}

func bindingFromDB(row db.VelaActorBinding) domain.Binding {
	binding := domain.Binding{ID: row.ID, TenantID: row.TenantID, AgentID: row.AgentID, ClusterID: row.ClusterID,
		Atespace: row.Atespace, ActorName: row.ActorName, ActorUID: row.ActorUid, HarnessID: row.HarnessID, CredentialRef: row.CredentialRef}
	if row.AggregateID.Valid {
		binding.AggregateID = row.AggregateID.String
	}
	return binding
}

// LookupActorBinding resolves an actor's gateway-injected identity coordinates
// (atespace, actor name, actor uid) to the owning tenant and agent. It is
// read-only and returns only the minimal identity the caller needs; generation
// is set only when the binding is the active binding of its aggregate.
func (s *Store) LookupActorBinding(ctx context.Context, atespace, actorName, actorUID string) (domain.ActorBindingLookup, error) {
	row, err := s.queries.LookupActorBinding(ctx, db.LookupActorBindingParams{
		Atespace: atespace, ActorName: actorName, ActorUid: actorUID,
	})
	if err != nil {
		return domain.ActorBindingLookup{}, err
	}
	result := domain.ActorBindingLookup{
		TenantID:  row.TenantID,
		AgentID:   row.AgentID,
		Isolation: row.IsolationPolicy,
	}
	if row.AggregateID.Valid {
		result.AggregateID = row.AggregateID.String
	}
	if row.Generation.Valid {
		result.Generation = int(row.Generation.Int32)
	}
	return result, nil
}
