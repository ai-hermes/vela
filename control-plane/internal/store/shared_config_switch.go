package store

import (
	"context"
	"fmt"
	"slices"
	"strconv"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/jackc/pgx/v5"
)

// SharedConfigSwitchTarget records the templates needed to resolve an interrupted
// switch. Verified mount metadata remains unchanged until the target is probed.
type SharedConfigSwitchTarget struct {
	PreviousAtespace string              `json:"previousAtespace"`
	PreviousTemplate string              `json:"previousTemplate"`
	Mount            VerifiedConfigMount `json:"mount"`
	BusyUntil        *time.Time          `json:"busyUntil,omitempty"`
}

// SharedConfigSwitchProbe identifies the running Actor and the template
// confirmed by the executor after checking its runtime.
type SharedConfigSwitchProbe struct {
	ActorUID, HarnessID            string
	TemplateAtespace, TemplateName string
}

// ClaimSharedConfigSwitch freezes the desired mount and sets the binding fence
// under the same assignment row lock that serializes ordinary dispatch claims.
// The target must still cover every live request or input pin at claim time.
func (s *Store) ClaimSharedConfigSwitch(ctx context.Context, b domain.Binding, lease AssignmentLease,
	ttl time.Duration, activeDigest string, target SharedConfigSwitchTarget, suspended bool) (AssignmentLease, error) {
	mount := target.Mount
	if b.AggregateID != "" || b.ID != lease.BindingID || b.ActorUID != lease.ActorUID || ttl.Microseconds() <= 0 ||
		target.PreviousAtespace == "" || target.PreviousTemplate == "" || mount.TemplateName == "" ||
		(target.PreviousAtespace == b.Atespace && target.PreviousTemplate == mount.TemplateName) ||
		mount.BaseTemplate == "" || mount.BaseUID == "" || mount.BaseVersion <= 0 ||
		activeDigest == "" || !slices.Contains(mount.Digests, activeDigest) {
		return AssignmentLease{}, domain.ErrAggregateStateChanged
	}
	if _, err := domain.ParseSkillImage(mount.ImageReference); err != nil {
		return AssignmentLease{}, fmt.Errorf("claim shared config switch: %w", err)
	}
	target.Mount.Digests = slices.Clone(mount.Digests)
	slices.Sort(target.Mount.Digests)
	target.Mount.Digests = slices.Compact(target.Mount.Digests)
	target.BusyUntil = nil
	err := s.pool.QueryRow(ctx, `WITH locked AS MATERIALIZED (
    SELECT b.id FROM vela.actor_config_assignments x JOIN vela.actor_bindings b ON b.id = x.binding_id
    WHERE x.binding_id = $1 AND x.actor_uid = $2 AND b.actor_uid = $2
      AND b.aggregate_id IS NULL AND b.harness_id = $5 AND b.atespace = $10
    FOR UPDATE OF x
)
UPDATE vela.actor_config_assignments x
SET status = 'applying', switch_phase = 'claimed', shared_switch_target = $8::jsonb,
    target_digest = $6, desired_digests = $7, attempts = LEAST(attempts, 63) + 1,
    busy_window_seconds = CASE WHEN target_digest = $6 THEN busy_window_seconds ELSE 0 END,
    fence_epoch = fence_epoch + 1, lease_expires_at = clock_timestamp() + $11::bigint * interval '1 microsecond',
    blocked_reason = NULL, retry_at = NULL, last_error = NULL, updated_at = clock_timestamp()
FROM locked
WHERE `+assignmentLeaseGuard+` AND binding_id = locked.id
  AND status NOT IN ('applying', 'retired') AND switch_phase IS NULL
  AND NOT ($7::text[] <@ mounted_digests)
  AND (NOT $12 OR EXISTS (SELECT `+sharedConfigWakeRequests+`
    AND NOT (rev.digest = ANY(x.mounted_digests))
    AND r.created_at > clock_timestamp() - $13::bigint * interval '1 microsecond'))
  AND NOT EXISTS (
      SELECT FROM (`+configAssignmentReferencesSQL+`) refs WHERE NOT (refs.digest = ANY($7::text[]))
  )
  AND EXISTS (
      SELECT FROM vela.actor_bindings b
      JOIN vela.binding_config_gates g ON g.binding_id = b.id
      JOIN vela.agent_config_revisions r ON r.tenant_id = b.tenant_id AND r.agent_id = b.agent_id
      WHERE b.id = locked.id AND g.mode = 'verify' AND g.substrate_version = $9
        AND r.status = 'active' AND r.digest = $6
  )
RETURNING fence_epoch`, lease.BindingID, lease.ActorUID, lease.Owner, lease.Epoch,
		b.HarnessID, activeDigest, target.Mount.Digests, target, domain.ConfigImageVolumeVersion, b.Atespace, ttl.Microseconds(),
		suspended, domain.ConfigWaitLimit.Microseconds()).Scan(&lease.Epoch)
	if err != nil {
		return AssignmentLease{}, fmt.Errorf("claim shared config switch: %w", aggregateLeaseError(err))
	}
	return lease, nil
}

const sharedSwitchGuard = assignmentLeaseGuard + ` AND status = 'applying'
  AND switch_phase IS NOT NULL AND shared_switch_target IS NOT NULL`

// ClaimDrainedSharedConfigSwitches picks up fenced switches whose dispatch
// claims have all resolved, including claims that expired after a possible Submit.
func (s *Store) ClaimDrainedSharedConfigSwitches(ctx context.Context, owner string, ttl time.Duration, limit int) ([]AssignmentLease, error) {
	if owner == "" || ttl.Microseconds() <= 0 || limit <= 0 {
		return nil, fmt.Errorf("shared switch batch claim requires an owner, positive lease duration and batch size")
	}
	rows, err := s.pool.Query(ctx, `WITH candidates AS MATERIALIZED (
    SELECT x.binding_id, x.actor_uid
    FROM vela.actor_config_assignments x
    JOIN vela.actor_bindings b ON b.id = x.binding_id AND b.actor_uid = x.actor_uid
    WHERE b.aggregate_id IS NULL AND x.status = 'applying'
      AND x.switch_phase IS NOT NULL AND x.shared_switch_target IS NOT NULL
      AND (x.lease_expires_at IS NULL OR x.lease_expires_at <= clock_timestamp())
      AND (x.retry_at IS NULL OR x.retry_at <= clock_timestamp())
      AND NOT EXISTS (SELECT FROM vela.dispatch_claims d WHERE d.binding_id = x.binding_id)
      AND NOT EXISTS (SELECT FROM vela.config_drain_claims d
                      WHERE d.binding_id = x.binding_id AND d.expires_at > clock_timestamp())
    ORDER BY x.lease_expires_at NULLS FIRST, x.binding_id
    FOR UPDATE OF x SKIP LOCKED LIMIT $3
)
UPDATE vela.actor_config_assignments x
SET lease_owner = $1, lease_expires_at = clock_timestamp() + $2::bigint * interval '1 microsecond',
    fence_epoch = x.fence_epoch + 1, updated_at = clock_timestamp()
FROM candidates c
WHERE x.binding_id = c.binding_id AND x.actor_uid = c.actor_uid
RETURNING x.binding_id, x.actor_uid, x.lease_owner, x.fence_epoch`, owner, ttl.Microseconds(), limit)
	if err != nil {
		return nil, fmt.Errorf("claim drained shared config switches: %w", err)
	}
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (AssignmentLease, error) {
		var lease AssignmentLease
		err := row.Scan(&lease.BindingID, &lease.ActorUID, &lease.Owner, &lease.Epoch)
		return lease, err
	})
}

// CurrentSharedConfigSwitch revalidates an assignment lease. Existing claims,
// including expired claims with unresolved Submit outcomes, hold the drain open.
func (s *Store) CurrentSharedConfigSwitch(ctx context.Context, lease AssignmentLease, drained bool) (ActorConfigAssignment, error) {
	a, err := s.readActorConfigAssignment(ctx, `SELECT * FROM vela.actor_config_assignments WHERE `+sharedSwitchGuard+
		` AND (NOT $5::boolean OR (`+configSwitchDrained+`))`, lease.BindingID, lease.ActorUID, lease.Owner, lease.Epoch, drained)
	return a, aggregateLeaseError(err)
}

// AdvanceSharedConfigSwitch records progress under the same proof of ownership
// required for the next Actor RPC.
func (s *Store) AdvanceSharedConfigSwitch(ctx context.Context, lease AssignmentLease, from, to string) error {
	return sharedSwitchResult(s.updateActorConfigAssignment(ctx, lease, `UPDATE vela.actor_config_assignments
SET switch_phase = $6,
    last_error = CASE WHEN $6 = 'snapshot_wait' THEN $7 ELSE last_error END,
    updated_at = clock_timestamp()
WHERE `+sharedSwitchGuard+` AND switch_phase = $5 AND `+configSwitchDrained+`
  AND (($6 = 'preparing' AND $5 IN ('claimed', 'draining'))
    OR ($6 IN ('prepared', 'draining') AND $5 = 'preparing')
    OR ($6 IN ('suspended', 'snapshot_wait') AND $5 IN ('claimed', 'draining', 'preparing', 'prepared', 'snapshot_wait'))
    OR ($6 = 'snapshot_wait' AND $5 = 'suspended')
    OR ($6 = 'updating' AND $5 = 'suspended')
    OR ($6 = 'updated' AND $5 = 'updating'))`, from, to, ConfigSwitchFailurePrefix+SharedConfigSnapshotUnavailable))
}

const SharedConfigSnapshotUnavailable = "durable snapshot unavailable"

// FinishSharedConfigSwitch commits the verified mount and clears the fence in
// one write. The probe must match the persisted target and pinned identity.
func (s *Store) FinishSharedConfigSwitch(ctx context.Context, lease AssignmentLease, probe SharedConfigSwitchProbe) error {
	if probe.ActorUID != lease.ActorUID {
		return domain.ErrAggregateStateChanged
	}
	a, err := s.CurrentSharedConfigSwitch(ctx, lease, true)
	if err != nil {
		return err
	}
	m := a.SharedSwitchTarget.Mount
	if m.TemplateName != probe.TemplateName {
		return domain.ErrAggregateStateChanged
	}
	image, err := domain.ParseSkillImage(m.ImageReference)
	if err != nil {
		return err
	}
	return sharedSwitchResult(s.updateActorConfigAssignment(ctx, lease, `UPDATE vela.actor_config_assignments
SET status = 'ready', switch_phase = NULL, shared_switch_target = NULL,
    mounted_digests = desired_digests, composite_digest = $8,
    derived_template = $7, base_template = $9, base_uid = $10, base_version = $11,
    lease_owner = NULL, lease_expires_at = NULL, retry_at = NULL, last_error = NULL,
    busy_window_seconds = 0, attempts = 0, updated_at = clock_timestamp()
WHERE `+sharedSwitchGuard+` AND switch_phase = 'updated' AND `+configSwitchDrained+`
  AND EXISTS (SELECT FROM vela.actor_bindings b WHERE b.id = $1 AND b.aggregate_id IS NULL
    AND b.actor_uid = $2 AND b.harness_id = $5 AND b.atespace = $6)`,
		probe.HarnessID, probe.TemplateAtespace, probe.TemplateName, image.Digest, m.BaseTemplate, m.BaseUID, strconv.FormatInt(m.BaseVersion, 10)))
}

// RestoreSharedConfigSwitch clears the fence only after the executor confirms
// the previous template on the same running Actor. A confirmed update can only
// exit through FinishSharedConfigSwitch.
func (s *Store) RestoreSharedConfigSwitch(ctx context.Context, lease AssignmentLease, phase, reason string, retry bool, probe SharedConfigSwitchProbe) error {
	if probe.ActorUID != lease.ActorUID || reason == "" {
		return domain.ErrAggregateStateChanged
	}
	return sharedSwitchResult(s.updateActorConfigAssignment(ctx, lease, `UPDATE vela.actor_config_assignments
SET status = CASE WHEN $7 THEN 'retry_wait' ELSE 'blocked' END,
    retry_at = CASE WHEN $7 THEN clock_timestamp() + LEAST(60, 1 << LEAST(GREATEST(attempts - 1, 0), 6)) * interval '1 second' END,
    blocked_reason = CASE WHEN NOT $7 THEN $6 END, last_error = $6,
    busy_window_seconds = CASE WHEN $7 THEN busy_window_seconds ELSE 0 END,
    switch_phase = NULL, shared_switch_target = NULL, lease_owner = NULL, lease_expires_at = NULL,
    updated_at = clock_timestamp()
WHERE `+sharedSwitchGuard+` AND switch_phase = $5 AND switch_phase <> 'updated' AND `+configSwitchDrained+`
  AND shared_switch_target->>'previousAtespace' = $9 AND shared_switch_target->>'previousTemplate' = $10
  AND EXISTS (SELECT FROM vela.actor_bindings b WHERE b.id = $1 AND b.aggregate_id IS NULL
    AND b.actor_uid = $2 AND b.harness_id = $8)`,
		phase, ConfigSwitchFailurePrefix+reason, retry, probe.HarnessID, probe.TemplateAtespace, probe.TemplateName))
}

func sharedSwitchResult(updated bool, err error) error {
	if err == nil && !updated {
		return domain.ErrAggregateStateChanged
	}
	return err
}
