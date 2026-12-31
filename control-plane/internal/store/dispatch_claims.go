package store

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

var ErrDispatchConfigNotMounted = errors.New("pinned dispatch config is not mounted")

type DispatchClaim struct {
	RequestID uuid.UUID
	BindingID uuid.UUID
	Owner     uuid.UUID
	Epoch     int64
	ExpiresAt time.Time
	Config    *domain.ConfigReference
}

// ClaimDispatch authorizes a queued request against its pinned dedicated binding.
// A prior claim remains exclusive even after expiration, pending reconciliation.
func (s *Store) ClaimDispatch(ctx context.Context, request domain.Request, binding domain.Binding,
	deployedVersion string, ttl time.Duration) (DispatchClaim, error) {
	var claim DispatchClaim
	micros, err := leaseMicros(ttl)
	if err != nil {
		return claim, err
	}
	if binding.AggregateID == "" || binding.ID != request.BindingID {
		return claim, domain.ErrAggregateStateChanged
	}

	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return claim, fmt.Errorf("begin dispatch claim: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	var state string
	err = tx.QueryRow(ctx, `SELECT state, config_fence_epoch FROM vela.aggregate_bindings
WHERE tenant_id = $1 AND agent_id = $2 AND aggregate_id = $3 AND active_binding_id = $4
FOR NO KEY UPDATE`, request.TenantID, request.AgentID, binding.AggregateID, binding.ID).Scan(&state, &claim.Epoch)
	if err != nil {
		return DispatchClaim{}, fmt.Errorf("lock aggregate for dispatch: %w", err)
	}
	switch state {
	case "config_switching":
		return DispatchClaim{}, domain.ErrAggregateConfigSwitching
	case "active", "suspended":
	default:
		return DispatchClaim{}, domain.ErrAggregateStateChanged
	}
	gate, err := readBindingConfigGate(ctx, tx, binding.ID)
	if err != nil {
		return DispatchClaim{}, fmt.Errorf("read dispatch config gate: %w", err)
	}
	claim.Config, err = readRequestConfigPin(ctx, tx, request.ID)
	if err != nil {
		return DispatchClaim{}, err
	}
	if claim.Config != nil && gate.AllowsMaterialization(deployedVersion) {
		var mounted bool
		err := tx.QueryRow(ctx, `SELECT $3 = ANY(mounted_digests) FROM vela.actor_config_assignments
WHERE binding_id = $1 AND actor_uid = $2 AND status <> 'retired'
FOR SHARE`, binding.ID, binding.ActorUID, claim.Config.Digest).Scan(&mounted)
		if err != nil && !errors.Is(err, pgx.ErrNoRows) {
			return DispatchClaim{}, fmt.Errorf("read mounted dispatch digest: %w", err)
		}
		if !mounted {
			return DispatchClaim{}, ErrDispatchConfigNotMounted
		}
	}
	if err := lockEmergencyAdmission(ctx, tx, request.TenantID); err != nil {
		return DispatchClaim{}, err
	}
	claim.RequestID, claim.BindingID, claim.Owner = request.ID, binding.ID, uuid.New()
	err = tx.QueryRow(ctx, `INSERT INTO vela.dispatch_claims (request_id, binding_id, owner, fence_epoch, expires_at)
SELECT r.id, r.binding_id, $3, $4, clock_timestamp() + ($5::bigint * interval '1 microsecond')
FROM vela.agent_requests r JOIN vela.tenants t ON t.id = r.tenant_id CROSS JOIN vela.global_kill_switch g
WHERE r.id = $1 AND r.binding_id = $2 AND r.status = 'queued' AND r.cancel_requested_at IS NULL
  AND COALESCE(r.created_at > GREATEST(g.kill_cutoff, t.kill_cutoff), true)
  AND (r.dispatch_next_attempt_at IS NULL OR r.dispatch_next_attempt_at <= clock_timestamp())
FOR NO KEY UPDATE OF r
ON CONFLICT (request_id) DO NOTHING
RETURNING expires_at`, claim.RequestID, claim.BindingID, claim.Owner, claim.Epoch, micros).Scan(&claim.ExpiresAt)
	if err != nil {
		return DispatchClaim{}, fmt.Errorf("persist dispatch claim: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return DispatchClaim{}, fmt.Errorf("commit dispatch claim: %w", err)
	}
	return claim, nil
}

// ReleaseDispatchClaim is for an owner whose dispatch outcome is known.
func (s *Store) ReleaseDispatchClaim(ctx context.Context, claim DispatchClaim) (bool, error) {
	rows, err := s.pool.Exec(ctx, `DELETE FROM vela.dispatch_claims
WHERE request_id = $1 AND binding_id = $2 AND owner = $3 AND fence_epoch = $4
  AND expires_at > clock_timestamp()`, claim.RequestID, claim.BindingID, claim.Owner, claim.Epoch)
	if err != nil {
		return false, fmt.Errorf("release dispatch claim: %w", err)
	}
	return rows.RowsAffected() == 1, nil
}
