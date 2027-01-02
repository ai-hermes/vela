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

// ErrDispatchOutcomeUnknown means a possible Submit or an outstanding dispatch
// claim exists, so the request cannot be settled as confirmed non-admitted.
var ErrDispatchOutcomeUnknown = errors.New("dispatch outcome is unknown")
var ErrSharedConfigNotOptedIn = errors.New("shared binding has not opted into config switching")

type DispatchClaim struct {
	RequestID uuid.UUID
	BindingID uuid.UUID
	Owner     uuid.UUID
	Epoch     int64 // -1 for shared claims, nonnegative aggregate fence epoch for dedicated claims.
	ExpiresAt time.Time
	Config    *domain.ConfigReference
}

// ClaimDispatch authorizes a queued request against its pinned binding.
// A prior claim remains exclusive even after expiration, pending reconciliation.
func (s *Store) ClaimDispatch(ctx context.Context, request domain.Request, binding domain.Binding,
	deployedVersion string, ttl time.Duration) (DispatchClaim, error) {
	return s.claimDispatch(ctx, request, binding, deployedVersion, ttl, false)
}

// ClaimOptedInSharedDispatch lets the Dispatcher retain its echo path for
// shared bindings without an assignment.
func (s *Store) ClaimOptedInSharedDispatch(ctx context.Context, request domain.Request, binding domain.Binding,
	deployedVersion string, ttl time.Duration) (DispatchClaim, error) {
	if binding.AggregateID != "" {
		return DispatchClaim{}, domain.ErrAggregateStateChanged
	}
	return s.claimDispatch(ctx, request, binding, deployedVersion, ttl, true)
}

func (s *Store) claimDispatch(ctx context.Context, request domain.Request, binding domain.Binding,
	deployedVersion string, ttl time.Duration, requireSharedOptIn bool) (DispatchClaim, error) {
	var claim DispatchClaim
	micros, err := leaseMicros(ttl)
	if err != nil {
		return claim, err
	}
	if binding.ID != request.BindingID {
		return claim, domain.ErrAggregateStateChanged
	}

	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return claim, fmt.Errorf("begin dispatch claim: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	checkMountedConfig := true
	if binding.AggregateID == "" {
		var fenced bool
		err := tx.QueryRow(ctx, `SELECT x.switch_phase IS NOT NULL FROM vela.actor_bindings b
JOIN vela.actor_config_assignments x ON x.binding_id = b.id AND x.actor_uid = b.actor_uid
WHERE b.id = $1 AND b.aggregate_id IS NULL FOR SHARE OF x`, binding.ID).Scan(&fenced)
		switch {
		case errors.Is(err, pgx.ErrNoRows):
			if requireSharedOptIn {
				return DispatchClaim{}, ErrSharedConfigNotOptedIn
			}
			checkMountedConfig = false
		case err != nil:
			return DispatchClaim{}, fmt.Errorf("lock shared assignment for dispatch: %w", err)
		case fenced:
			return DispatchClaim{}, domain.ErrAggregateConfigSwitching
		}
		// Routine assignment leases do not change a shared dispatch epoch.
		claim.Epoch = -1
	} else {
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
	}
	var gate domain.BindingConfigGate
	if checkMountedConfig {
		gate, err = readBindingConfigGate(ctx, tx, binding.ID)
		if err != nil {
			return DispatchClaim{}, fmt.Errorf("read dispatch config gate: %w", err)
		}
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
JOIN vela.actor_bindings b ON b.id = r.binding_id
WHERE r.id = $1 AND r.binding_id = $2 AND r.tenant_id = $6 AND r.agent_id = $7
  AND (b.aggregate_id IS NULL) = ($4::bigint = -1)
  AND r.status = 'queued' AND r.cancel_requested_at IS NULL
  AND COALESCE(r.created_at > GREATEST(g.kill_cutoff, t.kill_cutoff), true)
  AND (r.dispatch_next_attempt_at IS NULL OR r.dispatch_next_attempt_at <= clock_timestamp())
FOR NO KEY UPDATE OF r
ON CONFLICT (request_id) DO NOTHING
RETURNING expires_at`, claim.RequestID, claim.BindingID, claim.Owner, claim.Epoch, micros, request.TenantID, request.AgentID).Scan(&claim.ExpiresAt)
	if err != nil {
		return DispatchClaim{}, fmt.Errorf("persist dispatch claim: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return DispatchClaim{}, fmt.Errorf("commit dispatch claim: %w", err)
	}
	return claim, nil
}

const dispatchOwnership = `c.request_id = $1 AND c.binding_id = $2 AND c.owner = $3 AND c.fence_epoch = $4
  AND c.expires_at > clock_timestamp()`

const currentDispatch = dispatchOwnership + `
  AND (c.fence_epoch = -1 OR EXISTS (
    SELECT FROM vela.aggregate_bindings a WHERE a.active_binding_id = c.binding_id
      AND a.config_fence_epoch = c.fence_epoch AND a.state IN ('active', 'suspended', 'config_switching')))
  AND EXISTS (SELECT FROM vela.agent_requests r JOIN vela.tenants t ON t.id = r.tenant_id, vela.global_kill_switch g
    WHERE r.id = c.request_id AND r.binding_id = c.binding_id AND r.status = 'queued'
    AND COALESCE(r.created_at > GREATEST(g.kill_cutoff, t.kill_cutoff), true))`

func (s *Store) DispatchClaimCurrent(ctx context.Context, c DispatchClaim) (valid bool, err error) {
	err = s.pool.QueryRow(ctx, `SELECT EXISTS (SELECT FROM vela.dispatch_claims c WHERE `+currentDispatch+`)`,
		c.RequestID, c.BindingID, c.Owner, c.Epoch).Scan(&valid)
	return
}

// RenewDispatchClaim returns the new database deadline or pgx.ErrNoRows for a stale owner.
func (s *Store) RenewDispatchClaim(ctx context.Context, c DispatchClaim, ttl time.Duration) (DispatchClaim, error) {
	micros, err := leaseMicros(ttl)
	if err != nil {
		return DispatchClaim{}, err
	}
	err = s.pool.QueryRow(ctx, `UPDATE vela.dispatch_claims c
SET expires_at = clock_timestamp() + ($5::bigint * interval '1 microsecond')
WHERE `+currentDispatch+` RETURNING expires_at`, c.RequestID, c.BindingID, c.Owner, c.Epoch, micros).Scan(&c.ExpiresAt)
	if err != nil {
		return DispatchClaim{}, fmt.Errorf("renew dispatch claim: %w", err)
	}
	return c, nil
}

// UpdateClaimedDispatch records a possible Submit before the RPC (submissionID zero),
// or atomically commits its admission and releases the claim after a response.
func (s *Store) UpdateClaimedDispatch(ctx context.Context, c DispatchClaim, submissionID int64) (updated bool, err error) {
	err = s.pool.QueryRow(ctx, `WITH owned AS MATERIALIZED (
    SELECT c.request_id FROM vela.dispatch_claims c WHERE `+dispatchOwnership+`
    AND (c.fence_epoch = -1 OR EXISTS (
      SELECT FROM vela.aggregate_bindings a WHERE a.active_binding_id = c.binding_id
        AND ((a.state IN ('active', 'suspended') AND a.config_fence_epoch = c.fence_epoch)
          OR ($5::bigint > 0 AND a.state = 'config_switching' AND a.config_fence_epoch >= c.fence_epoch))
      FOR NO KEY UPDATE OF a))
    FOR NO KEY UPDATE OF c
), changed AS (
    UPDATE vela.agent_requests r SET dedicated_dispatch_started = true,
      actor_submission_id = NULLIF($5, 0), status = CASE WHEN $5 > 0 THEN 'admitted' ELSE r.status END,
      admitted_at = CASE WHEN $5 > 0 THEN COALESCE(r.admitted_at, clock_timestamp()) ELSE r.admitted_at END,
      last_error = CASE WHEN $5 > 0 THEN NULL ELSE r.last_error END, updated_at = clock_timestamp()
    FROM owned WHERE r.id = owned.request_id AND r.binding_id = $2 AND r.status = 'queued'
      AND ($5 > 0 OR r.cancel_requested_at IS NULL)
    RETURNING r.id
), released AS (
    DELETE FROM vela.dispatch_claims WHERE request_id IN (SELECT id FROM changed) AND $5 > 0
), audit_source AS (
    INSERT INTO vela.tool_audit_collection (request_id, binding_id, submission_id)
    SELECT id, $2, $5 FROM changed WHERE $5 > 0 AND $6
    ON CONFLICT (request_id) DO NOTHING
) SELECT EXISTS (SELECT FROM changed)`, c.RequestID, c.BindingID, c.Owner, c.Epoch, submissionID, s.toolAudit).Scan(&updated)
	return
}

func (s *Store) ClaimDispatchReplay(ctx context.Context, ttl time.Duration) (DispatchClaim, error) {
	c := DispatchClaim{Owner: uuid.New()}
	micros, err := leaseMicros(ttl)
	if err != nil {
		return c, err
	}
	_, err = s.pool.Exec(ctx, `DELETE FROM vela.dispatch_claims WHERE request_id IN (
    SELECT r.id FROM vela.dispatch_claims c JOIN vela.agent_requests r ON r.id = c.request_id
    WHERE r.binding_id = c.binding_id AND c.expires_at <= clock_timestamp()
      AND (r.status <> 'queued' OR NOT r.dedicated_dispatch_started)
    LIMIT 100 FOR NO KEY UPDATE OF r, c SKIP LOCKED
) AND expires_at <= clock_timestamp()`)
	if err != nil {
		return c, err
	}
	err = s.pool.QueryRow(ctx, `WITH candidate AS MATERIALIZED (
    SELECT c.request_id, COALESCE(a.config_fence_epoch, -1) AS epoch FROM vela.dispatch_claims c
    JOIN vela.agent_requests r ON r.id = c.request_id AND r.binding_id = c.binding_id
    JOIN vela.tenants t ON t.id = r.tenant_id CROSS JOIN vela.global_kill_switch g
    LEFT JOIN LATERAL (
      SELECT config_fence_epoch FROM vela.aggregate_bindings
      WHERE active_binding_id = c.binding_id AND c.fence_epoch <> -1
        AND state IN ('active', 'config_switching') AND switch_kind IS DISTINCT FROM 'recover'
      FOR NO KEY UPDATE SKIP LOCKED
    ) a ON true
    WHERE c.expires_at <= clock_timestamp() AND r.status = 'queued' AND r.dedicated_dispatch_started
      AND (c.fence_epoch = -1 OR a.config_fence_epoch IS NOT NULL)
      AND COALESCE(r.created_at > GREATEST(g.kill_cutoff, t.kill_cutoff), true)
    ORDER BY c.expires_at LIMIT 1 FOR NO KEY UPDATE OF r, c SKIP LOCKED
) UPDATE vela.dispatch_claims c SET owner = $1, fence_epoch = a.epoch,
    expires_at = clock_timestamp() + ($2::bigint * interval '1 microsecond')
FROM candidate a WHERE c.request_id = a.request_id AND c.expires_at <= clock_timestamp()
RETURNING c.request_id, c.binding_id, c.fence_epoch, c.expires_at`, c.Owner, micros).
		Scan(&c.RequestID, &c.BindingID, &c.Epoch, &c.ExpiresAt)
	return c, err
}

// ReleaseRejectedDispatch releases a claim after a definitive 409 rejection.
// The runtime did not create a submission, so the possible-Submit marker is
// cleared and no unknown-outcome replay is needed.
func (s *Store) ReleaseRejectedDispatch(ctx context.Context, c DispatchClaim) (bool, error) {
	var released bool
	err := s.pool.QueryRow(ctx, `WITH owned AS (
    SELECT request_id FROM vela.dispatch_claims
    WHERE request_id = $1 AND binding_id = $2 AND owner = $3 AND fence_epoch = $4
      AND expires_at > clock_timestamp()
), deleted AS (
    DELETE FROM vela.dispatch_claims c USING owned o
    WHERE c.request_id = o.request_id RETURNING c.request_id
), reset AS (
    UPDATE vela.agent_requests r SET dedicated_dispatch_started = false, updated_at = clock_timestamp()
    FROM deleted d WHERE r.id = d.request_id AND r.status = 'queued' AND r.actor_submission_id IS NULL
    RETURNING r.id
) SELECT EXISTS (SELECT FROM reset)`, c.RequestID, c.BindingID, c.Owner, c.Epoch).Scan(&released)
	if err != nil {
		return false, fmt.Errorf("release rejected dispatch claim: %w", err)
	}
	return released, nil
}

// ReleaseDispatchClaim is for an owner whose dispatch outcome is known.
func (s *Store) ReleaseDispatchClaim(ctx context.Context, claim DispatchClaim) (bool, error) {
	rows, err := s.pool.Exec(ctx, `DELETE FROM vela.dispatch_claims c
WHERE `+dispatchOwnership+` AND EXISTS (
  SELECT FROM vela.agent_requests r WHERE r.id = c.request_id AND r.binding_id = c.binding_id)`, claim.RequestID, claim.BindingID, claim.Owner, claim.Epoch)
	if err != nil {
		return false, fmt.Errorf("release dispatch claim: %w", err)
	}
	return rows.RowsAffected() == 1, nil
}
