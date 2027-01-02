package store

import (
	"context"
	"fmt"

	"github.com/ai-hermes/vela/control-plane/internal/db"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

func (s *Store) AgentNeedsConfigBundle(ctx context.Context, tenant string, agentID uuid.UUID, clusters []string) (bool, error) {
	var needed bool
	err := s.pool.QueryRow(ctx, `SELECT EXISTS (
SELECT FROM vela.aggregate_bindings a
JOIN vela.actor_bindings b ON b.id = a.active_binding_id
JOIN vela.binding_config_gates g ON g.binding_id = b.id
WHERE a.tenant_id = $1 AND a.agent_id = $2 AND b.cluster_id = ANY($3::text[])
  AND a.state NOT IN ('failed', 'retired') AND g.mode = 'verify' AND g.substrate_version = $4
UNION ALL
SELECT FROM vela.actor_bindings b
JOIN vela.actor_config_assignments x ON x.binding_id = b.id AND x.actor_uid = b.actor_uid
JOIN vela.binding_config_gates g ON g.binding_id = b.id
WHERE b.tenant_id = $1 AND b.agent_id = $2 AND b.cluster_id = ANY($3::text[])
  AND b.aggregate_id IS NULL AND x.status <> 'retired' AND g.mode = 'verify' AND g.substrate_version = $4
)`, tenant, agentID, clusters, domain.ConfigImageVolumeVersion).Scan(&needed)
	return needed, err
}

// GetBindingConfigGate reads the evidence for a pinned binding without contacting the Actor.
func (s *Store) GetBindingConfigGate(ctx context.Context, id uuid.UUID) (domain.BindingConfigGate, error) {
	return readBindingConfigGate(ctx, s.pool, id)
}

func readBindingConfigGate(ctx context.Context, conn db.DBTX, id uuid.UUID) (domain.BindingConfigGate, error) {
	var gate domain.BindingConfigGate
	err := conn.QueryRow(ctx, `SELECT COALESCE(g.mode, ''), COALESCE(g.substrate_version, ''), COALESCE(g.measured_at, '0001-01-01 UTC')
FROM vela.actor_bindings b LEFT JOIN vela.binding_config_gates g ON g.binding_id = b.id WHERE b.id = $1`, id).Scan(&gate.Mode, &gate.SubstrateVersion, &gate.MeasuredAt)
	return gate, err
}

func (s *Store) ObserveBindingConfigGate(ctx context.Context, b domain.Binding, gate domain.BindingConfigGate) error {
	return observeBindingConfigGate(ctx, s.pool, b, gate)
}

func (s *Store) ObserveConfigGateUnderLease(ctx context.Context, b domain.Binding, gate domain.BindingConfigGate, l domain.AggregateLease) error {
	if l.BindingID == nil || *l.BindingID != b.ID || l.TenantID != b.TenantID || l.AgentID != b.AgentID || l.AggregateID != b.AggregateID {
		return domain.ErrAggregateStateChanged
	}
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if err := checkAggregateLease(ctx, tx, l, true); err != nil {
		return err
	}
	if err := observeBindingConfigGate(ctx, tx, b, gate); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

func observeBindingConfigGate(ctx context.Context, q db.DBTX, b domain.Binding, gate domain.BindingConfigGate) error {
	if gate.MeasuredAt.IsZero() {
		return nil
	}
	if gate.Mode != "verify" {
		_, err := q.Exec(ctx, `UPDATE vela.binding_config_gates g
SET mode = $3, substrate_version = $4, measured_at = $5
FROM vela.actor_bindings b
WHERE g.binding_id = b.id AND b.id = $1 AND b.actor_uid = $2 AND b.aggregate_id IS NOT NULL
  AND g.measured_at < $5`, b.ID, b.ActorUID, gate.Mode, gate.SubstrateVersion, gate.MeasuredAt)
		return err
	}
	_, err := q.Exec(ctx, `INSERT INTO vela.binding_config_gates AS g (binding_id, mode, substrate_version, measured_at)
SELECT id, $6, $7, $8 FROM vela.actor_bindings
WHERE cluster_id = $1 AND atespace = $2 AND actor_name = $3 AND actor_uid = $4 AND harness_id = $5
  AND id = $9 AND aggregate_id IS NOT NULL
ON CONFLICT (binding_id) DO UPDATE SET mode = EXCLUDED.mode, substrate_version = EXCLUDED.substrate_version, measured_at = EXCLUDED.measured_at
WHERE g.measured_at < EXCLUDED.measured_at`,
		b.ClusterID, b.Atespace, b.ActorName, b.ActorUID, b.HarnessID, gate.Mode, gate.SubstrateVersion, gate.MeasuredAt, b.ID)
	return err
}

func (s *Store) ListConfigReconcileBindings(ctx context.Context, after uuid.UUID, limit int) ([]uuid.UUID, error) {
	rows, err := s.pool.Query(ctx, `SELECT g.binding_id FROM vela.binding_config_gates g
JOIN vela.aggregate_bindings a ON a.active_binding_id = g.binding_id
WHERE g.binding_id > $1 AND g.mode = 'verify' AND a.state IN ('active', 'suspended')
ORDER BY g.binding_id LIMIT $2`, after, limit)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowTo[uuid.UUID])
}

func (s *Store) ConfigPlanEpoch(ctx context.Context, binding domain.Binding) (int64, error) {
	var epoch int64
	err := s.pool.QueryRow(ctx, `SELECT config_fence_epoch FROM vela.aggregate_bindings
WHERE tenant_id = $1 AND agent_id = $2 AND aggregate_id = $3 AND active_binding_id = $4
  AND state IN ('active', 'suspended')
  AND (lease_expires_at IS NULL OR lease_expires_at <= clock_timestamp())`,
		binding.TenantID, binding.AgentID, binding.AggregateID, binding.ID).Scan(&epoch)
	return epoch, err
}

// MarkConfigTemplateIneligible retires only the observed gate and preserves
// the mounted set. The aggregate lock serializes this with resume and switch claims.
func (s *Store) MarkConfigTemplateIneligible(ctx context.Context, lease AssignmentLease, gate domain.BindingConfigGate, aggregateEpoch int64) error {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	rows, err := tx.Exec(ctx, `WITH current_binding AS (
  SELECT a.active_binding_id FROM vela.aggregate_bindings a
  WHERE a.active_binding_id = $1 AND a.config_fence_epoch = $2 AND a.state IN ('active', 'suspended')
    AND (a.lease_expires_at IS NULL OR a.lease_expires_at <= clock_timestamp())
  FOR NO KEY UPDATE OF a
)
UPDATE vela.binding_config_gates g SET mode = '' FROM current_binding a
WHERE g.binding_id = a.active_binding_id AND g.mode = 'verify' AND g.substrate_version = $3 AND g.measured_at = $4`,
		lease.BindingID, aggregateEpoch, gate.SubstrateVersion, gate.MeasuredAt)
	if err != nil {
		return fmt.Errorf("invalidate incompatible config gate: %w", err)
	}
	if rows.RowsAffected() != 1 {
		return pgx.ErrNoRows
	}
	rows, err = tx.Exec(ctx, `UPDATE vela.actor_config_assignments
SET status = 'blocked', blocked_reason = 'incompatible config volume', last_error = 'incompatible config volume',
    attempts = 0, retry_at = NULL, updated_at = clock_timestamp()
WHERE `+assignmentLeaseGuard+` AND status NOT IN ('applying', 'retired') AND switch_phase IS NULL`,
		lease.BindingID, lease.ActorUID, lease.Owner, lease.Epoch)
	if err != nil {
		return fmt.Errorf("mark Actor config template ineligible: %w", err)
	}
	if rows.RowsAffected() != 1 {
		return pgx.ErrNoRows
	}
	return tx.Commit(ctx)
}

// SaveConfigPlan writes intent without claiming a mounted set or taking over a switch.
func (s *Store) SaveConfigPlan(ctx context.Context, lease AssignmentLease, target string,
	desired []string, status AssignmentStatus, reason, deployedVersion string, aggregateEpoch int64) error {
	updated, err := s.updateActorConfigAssignment(ctx, lease, `UPDATE vela.actor_config_assignments AS x
SET target_digest = NULLIF($5, ''),
    desired_digests = COALESCE($6, desired_digests), status = $7,
    blocked_reason = CASE WHEN $7 = 'blocked' THEN $8 END, last_error = NULLIF($8, ''),
    attempts = CASE WHEN $7 = 'retry_wait' THEN LEAST(attempts, 63) + 1 WHEN $7 = 'pending' THEN attempts ELSE 0 END,
    busy_window_seconds = CASE WHEN $7 IN ('pending', 'retry_wait') AND target_digest IS NOT DISTINCT FROM NULLIF($5, '')
      THEN busy_window_seconds ELSE 0 END,
    retry_at = CASE WHEN $7 = 'retry_wait' THEN clock_timestamp() + LEAST(60, 1 << LEAST(attempts, 6)) * interval '1 second' END,
    updated_at = clock_timestamp()
WHERE `+assignmentLeaseGuard+` AND switch_phase IS NULL AND status NOT IN ('applying', 'retired')
  AND EXISTS (SELECT FROM vela.aggregate_bindings a JOIN vela.actor_bindings b ON b.id = a.active_binding_id
    JOIN vela.binding_config_gates g ON g.binding_id = b.id
    WHERE b.id = x.binding_id AND b.actor_uid = x.actor_uid AND g.mode = 'verify' AND g.substrate_version = $9
      AND a.state IN ('active', 'suspended') AND a.config_fence_epoch = $10
      AND (a.lease_expires_at IS NULL OR a.lease_expires_at <= clock_timestamp())
      AND (SELECT digest FROM vela.agent_config_revisions r WHERE r.agent_id = b.agent_id
        AND r.tenant_id = b.tenant_id AND r.status = 'active') IS NOT DISTINCT FROM NULLIF($5, '')
    FOR SHARE OF a)`,
		target, desired, status, reason, deployedVersion, aggregateEpoch)
	if err == nil && !updated {
		return pgx.ErrNoRows
	}
	return err
}

const (
	ReadySkillLicenseBasisHistorical = "historical_approval"
	ReadySkillLicenseBasisPolicy     = "policy_decision"
)

func (s *Store) ConfigLayer(ctx context.Context, tenant, digest string) (status string, bytes int64, contentKey, manifestDigest string, err error) {
	err = s.pool.QueryRow(ctx, `SELECT status, COALESCE(CASE WHEN unpacked_diff_id = layer_diff_id THEN unpacked_bytes END, 0),
  content_key, COALESCE(manifest_digest, '') FROM vela.config_bundles
WHERE tenant_id = $1 AND config_digest = $2 AND schema_version = 1`, tenant, digest).Scan(&status, &bytes, &contentKey, &manifestDigest)
	return
}

// HasReadySkillLicenseBasis reports whether a historical approval or current
// policy decision matches this exact ready reference.
func (s *Store) HasReadySkillLicenseBasis(ctx context.Context, tenantID string, agentID uuid.UUID, revisionID, configDigest, contentKey, manifestDigest string) (bool, error) {
	if contentKey == "" || manifestDigest == "" {
		return false, nil
	}
	var found bool
	err := s.pool.QueryRow(ctx, `SELECT EXISTS (SELECT FROM vela.ready_skill_license_basis
WHERE tenant_id = $1 AND agent_id = $2 AND revision_id = $3 AND config_digest = $4
  AND content_key = $5 AND manifest_digest = $6)`,
		tenantID, agentID, revisionID, configDigest, contentKey, manifestDigest).Scan(&found)
	return found, err
}

// RecordReadySkillLicenseBasis records the license basis for a ready layer. The
// manifest digest is read from the ready bundle itself so the row always matches
// the deployed content.
func (s *Store) RecordReadySkillLicenseBasis(ctx context.Context, tenantID string, agentID uuid.UUID, revisionID, configDigest, contentKey, source string) error {
	tag, err := s.pool.Exec(ctx, `INSERT INTO vela.ready_skill_license_basis
(tenant_id, agent_id, revision_id, config_digest, content_key, manifest_digest, basis_source)
SELECT b.tenant_id, $2, $3, b.config_digest, b.content_key, b.manifest_digest, $6
FROM vela.config_bundles b
WHERE b.tenant_id = $1 AND b.config_digest = $4 AND b.content_key = $5
  AND b.schema_version = 1 AND b.status = 'ready' AND b.manifest_digest IS NOT NULL
ON CONFLICT (tenant_id, agent_id, revision_id, config_digest, content_key)
DO UPDATE SET manifest_digest = EXCLUDED.manifest_digest, basis_source = EXCLUDED.basis_source, recorded_at = clock_timestamp()`,
		tenantID, agentID, revisionID, configDigest, contentKey, source)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return domain.ErrConfigTransition
	}
	return nil
}

func (s *Store) SaveConfigLayerSize(ctx context.Context, tenant, key, diffID string, bytes int64) error {
	_, err := s.pool.Exec(ctx, `UPDATE vela.config_bundles SET unpacked_bytes = $4, unpacked_diff_id = $3
WHERE tenant_id = $1 AND content_key = $2 AND layer_diff_id = $3 AND unpacked_diff_id IS DISTINCT FROM $3`, tenant, key, diffID, bytes)
	return err
}

func (s *Store) ConfigRevisionBytes(ctx context.Context, b domain.Binding, ref domain.ConfigReference) ([]byte, error) {
	var raw []byte
	err := s.pool.QueryRow(ctx, `SELECT canonical_config FROM vela.agent_config_revisions
WHERE tenant_id = $1 AND agent_id = $2 AND revision_id = $3 AND digest = $4`,
		b.TenantID, b.AgentID, ref.RevisionID, ref.Digest).Scan(&raw)
	return raw, err
}
