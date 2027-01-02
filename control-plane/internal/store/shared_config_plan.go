package store

import (
	"context"

	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

const SharedConfigIneligible = "shared Actor is ineligible for config switching"

func (s *Store) ListSharedConfigPlanBindings(ctx context.Context, after uuid.UUID, limit int) ([]uuid.UUID, error) {
	rows, err := s.pool.Query(ctx, `SELECT x.binding_id
FROM vela.actor_config_assignments x
JOIN vela.actor_bindings b ON b.id = x.binding_id AND b.actor_uid = x.actor_uid
JOIN vela.agents a ON a.id = b.agent_id AND a.tenant_id = b.tenant_id
WHERE b.aggregate_id IS NULL AND a.enabled AND a.isolation_policy = 'shared'
  AND x.binding_id > $1 AND x.switch_phase IS NULL AND x.status NOT IN ('applying', 'retired')
  AND (x.lease_expires_at IS NULL OR x.lease_expires_at <= clock_timestamp())
  AND (x.retry_at IS NULL OR x.retry_at <= clock_timestamp())
  AND x.blocked_reason IS DISTINCT FROM $3
  AND NOT (x.status = 'blocked' AND COALESCE(x.last_error, '') LIKE $4 || '%')
ORDER BY x.binding_id LIMIT $2`, after, limit, SharedConfigIneligible, ConfigSwitchFailurePrefix)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowTo[uuid.UUID])
}

// SaveSharedConfigPlan records intent and measured eligibility under the
// assignment lease. A zero observation preserves the last known gate.
func (s *Store) SaveSharedConfigPlan(ctx context.Context, lease AssignmentLease, gate domain.BindingConfigGate, digest string,
	desired []string, status AssignmentStatus, reason string) error {
	if !gate.AllowsMaterialization(domain.ConfigImageVolumeVersion) {
		gate.Mode = ""
	}
	var saved bool
	err := s.pool.QueryRow(ctx, `WITH planned AS (
UPDATE vela.actor_config_assignments x
SET target_digest = NULLIF($5, ''), desired_digests = COALESCE($6, desired_digests), status = $7,
    blocked_reason = CASE WHEN $7 = 'blocked' THEN $8 END, last_error = NULLIF($8, ''),
    busy_window_seconds = CASE WHEN $7 IN ('pending', 'retry_wait') AND target_digest = $5
      THEN busy_window_seconds ELSE 0 END,
    attempts = CASE WHEN $7 IN ('retry_wait', 'stale') THEN LEAST(attempts, 63) + 1
                    WHEN $7 = 'pending' THEN attempts ELSE 0 END,
    retry_at = CASE WHEN $7 IN ('retry_wait', 'stale')
      THEN clock_timestamp() + LEAST(60, 1 << LEAST(attempts, 6)) * interval '1 second' END,
    updated_at = clock_timestamp()
WHERE `+assignmentLeaseGuard+` AND x.switch_phase IS NULL AND x.status NOT IN ('applying', 'retired')
  AND EXISTS (SELECT FROM vela.actor_bindings b JOIN vela.agents a ON a.id = b.agent_id AND a.tenant_id = b.tenant_id
    WHERE b.id = x.binding_id AND b.actor_uid = x.actor_uid AND b.aggregate_id IS NULL
      AND a.enabled AND a.isolation_policy = 'shared'
      AND (SELECT digest FROM vela.agent_config_revisions r WHERE r.tenant_id = b.tenant_id
        AND r.agent_id = b.agent_id AND r.status = 'active') IS NOT DISTINCT FROM NULLIF($5, ''))
RETURNING binding_id
), observed AS (
INSERT INTO vela.binding_config_gates AS g (binding_id, mode, substrate_version, measured_at)
SELECT binding_id, $9, $10, $11 FROM planned
WHERE $12 AND ($9 = 'verify' OR EXISTS (SELECT FROM vela.binding_config_gates WHERE binding_id = $1))
ON CONFLICT (binding_id) DO UPDATE
SET mode = EXCLUDED.mode, substrate_version = EXCLUDED.substrate_version, measured_at = EXCLUDED.measured_at
WHERE g.measured_at < EXCLUDED.measured_at
)
SELECT EXISTS (SELECT FROM planned)`, lease.BindingID, lease.ActorUID, lease.Owner, lease.Epoch,
		digest, desired, status, reason, gate.Mode, gate.SubstrateVersion, gate.MeasuredAt, !gate.MeasuredAt.IsZero()).Scan(&saved)
	if err == nil && !saved {
		return pgx.ErrNoRows
	}
	return err
}
