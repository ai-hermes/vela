package store

import (
	"context"
	"fmt"
	"strconv"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

const configSwitchOwner = switchDrainOwner + ` AND a.switch_kind = 'config'`
const configSwitchInitialBackoffSeconds = 1
const ConfigSwitchBusy = "actor_busy"

const configSwitchDrained = `NOT EXISTS (SELECT FROM vela.dispatch_claims WHERE binding_id = $1)
  AND NOT EXISTS (SELECT FROM vela.config_drain_claims WHERE binding_id = $1 AND expires_at > clock_timestamp())`

// ClaimConfigSwitch takes the aggregate fence and freezes the planned set in
// the same transaction. A suspended binding waits for a nonterminal request.
func (s *Store) ClaimConfigSwitch(ctx context.Context, b domain.Binding, plan AssignmentLease, aggregateEpoch int64, ttl time.Duration, target VerifiedConfigMount) (ConfigSwitchLease, error) {
	if b.ID != plan.BindingID || b.ActorUID != plan.ActorUID || plan.Owner == "" || ttl.Microseconds() <= 0 {
		return ConfigSwitchLease{}, domain.ErrAggregateStateChanged
	}
	lease := ConfigSwitchLease{BindingID: b.ID, Owner: plan.Owner}
	err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		err := tx.QueryRow(ctx, `UPDATE vela.aggregate_bindings a
SET state = 'config_switching', switch_kind = 'config',
    switch_phase = CASE WHEN a.state = 'suspended' THEN 'suspended' ELSE 'claimed' END,
    config_fence_epoch = a.config_fence_epoch + 1, config_prepared_epoch = NULL, config_switch_takeovers = 0,
    config_busy_until = NULL, config_busy_recheck_scheduled = false,
    lease_owner = $2, lease_expires_at = clock_timestamp() + ($3::bigint * interval '1 microsecond'),
    updated_at = clock_timestamp()
WHERE a.active_binding_id = $1 AND a.config_fence_epoch = $4
  AND a.tenant_id = $5 AND a.agent_id = $6 AND a.aggregate_id = $7
  AND (a.lease_expires_at IS NULL OR a.lease_expires_at <= clock_timestamp())
  AND (a.state = 'active' OR (a.state = 'suspended' AND EXISTS (
    SELECT FROM vela.agent_requests r WHERE r.binding_id = $1 AND r.status IN ('queued', 'dispatching', 'admitted'))))
  AND EXISTS (SELECT FROM vela.actor_bindings b JOIN vela.binding_config_gates g ON g.binding_id = b.id
    WHERE b.id = $1 AND b.actor_uid = $8 AND b.harness_id = $9 AND g.mode = 'verify' AND g.substrate_version = $10)
RETURNING a.config_fence_epoch`, b.ID, plan.Owner, ttl.Microseconds(), aggregateEpoch,
			b.TenantID, b.AgentID, b.AggregateID, b.ActorUID, b.HarnessID, domain.ConfigImageVolumeVersion).Scan(&lease.Epoch)
		if err != nil {
			return err
		}
		rows, err := tx.Exec(ctx, `UPDATE vela.actor_config_assignments x
SET status = 'applying', switch_phase = 'claimed', attempts = LEAST(attempts, 63) + 1,
    derived_template = $7, base_template = $8, base_uid = $9, base_version = $10,
    lease_owner = NULL, lease_expires_at = NULL, updated_at = clock_timestamp()
WHERE `+assignmentLeaseGuard+` AND status = 'pending' AND switch_phase IS NULL
  AND (NOT (desired_digests <@ mounted_digests) OR last_error LIKE $11 || '%')
  AND target_digest IS NOT DISTINCT FROM (SELECT digest FROM vela.agent_config_revisions
    WHERE tenant_id = $5 AND agent_id = $6 AND status = 'active')`,
			plan.BindingID, plan.ActorUID, plan.Owner, plan.Epoch, b.TenantID, b.AgentID,
			target.TemplateName, target.BaseTemplate, target.BaseUID, strconv.FormatInt(target.BaseVersion, 10), ConfigMismatchReason)
		if err == nil && rows.RowsAffected() != 1 {
			return pgx.ErrNoRows
		}
		return err
	})
	if err != nil {
		return ConfigSwitchLease{}, fmt.Errorf("claim config switch: %w", aggregateLeaseError(err))
	}
	return lease, nil
}

func (s *Store) ExpiredConfigSwitches(ctx context.Context, limit int) ([]uuid.UUID, error) {
	rows, err := s.pool.Query(ctx, `SELECT active_binding_id FROM vela.aggregate_bindings
WHERE state = 'config_switching' AND switch_kind = 'config' AND lease_expires_at <= clock_timestamp()
ORDER BY lease_expires_at, active_binding_id LIMIT $1`, limit)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowTo[uuid.UUID])
}

func (s *Store) TakeOverConfigSwitch(ctx context.Context, b domain.Binding, owner string, ttl time.Duration) (ConfigSwitchLease, int, error) {
	lease := ConfigSwitchLease{BindingID: b.ID, Owner: owner}
	var takeovers int
	err := s.pool.QueryRow(ctx, `UPDATE vela.aggregate_bindings
SET config_switch_takeovers = config_switch_takeovers + CASE WHEN config_busy_recheck_scheduled THEN 0 ELSE 1 END,
    config_prepared_epoch = CASE WHEN config_prepared_epoch = config_fence_epoch
      THEN config_fence_epoch + CASE WHEN config_busy_recheck_scheduled THEN 0 ELSE 1 END END,
    config_fence_epoch = config_fence_epoch + CASE WHEN config_busy_recheck_scheduled THEN 0 ELSE 1 END,
    config_busy_recheck_scheduled = false, lease_owner = $5,
    lease_expires_at = clock_timestamp() + ($6::bigint * interval '1 microsecond'), updated_at = clock_timestamp()
WHERE active_binding_id = $1 AND tenant_id = $2 AND agent_id = $3 AND aggregate_id = $4
  AND state = 'config_switching' AND switch_kind = 'config' AND lease_expires_at <= clock_timestamp()
  AND $5 <> '' AND $6 > 0
RETURNING config_switch_takeovers, config_fence_epoch`,
		b.ID, b.TenantID, b.AgentID, b.AggregateID, owner, ttl.Microseconds()).Scan(&takeovers, &lease.Epoch)
	return lease, takeovers, err
}

func (s *Store) ConfigSwitchPhase(ctx context.Context, lease ConfigSwitchLease, drained bool) (string, error) {
	var phase string
	err := s.pool.QueryRow(ctx, `SELECT a.switch_phase FROM vela.aggregate_bindings a WHERE `+configSwitchOwner+
		` AND (NOT $4::boolean OR (`+configSwitchDrained+`))`, lease.BindingID, lease.Owner, lease.Epoch, drained).Scan(&phase)
	return phase, aggregateLeaseError(err)
}

// SetConfigSwitchVolumePhase records intent before UpdateActor and confirmation before resume.
func (s *Store) SetConfigSwitchVolumePhase(ctx context.Context, lease ConfigSwitchLease, phase string) error {
	rows, err := s.pool.Exec(ctx, `UPDATE vela.aggregate_bindings a
SET switch_phase = $4, updated_at = clock_timestamp()
WHERE `+configSwitchOwner+`
  AND (($4 = 'updating' AND a.switch_phase IN ('prepared', 'suspended', 'updating'))
    OR ($4 = 'updated' AND a.switch_phase IN ('updating', 'updated')))
  AND `+configSwitchDrained, lease.BindingID, lease.Owner, lease.Epoch, phase)
	if err == nil && rows.RowsAffected() != 1 {
		err = domain.ErrAggregateStateChanged
	}
	if err != nil {
		return fmt.Errorf("record config volume update: %w", err)
	}
	return nil
}

const ConfigSwitchFailurePrefix = "config switch: "

type ConfigSwitchExit struct {
	Phase, ActorUID, State, Reason string
	PreviousTemplate               string
	Retry, PreserveMount           bool
}

// ExitConfigSwitch changes the assignment and releases its aggregate fence together.
func (s *Store) ExitConfigSwitch(ctx context.Context, lease ConfigSwitchLease, exit ConfigSwitchExit) error {
	if (exit.State != "active" && exit.State != "suspended") || exit.Reason == "" ||
		(exit.Retry && (exit.Phase == "updated" || !exit.PreserveMount ||
			(exit.Phase == "updating" && exit.PreviousTemplate == ""))) {
		return domain.ErrAggregateStateChanged
	}
	return pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		rows, err := tx.Exec(ctx, `UPDATE vela.aggregate_bindings a
SET state = $5, switch_kind = NULL, switch_phase = NULL, config_prepared_epoch = NULL,
    config_busy_until = NULL, config_busy_recheck_scheduled = false,
    suspended_at = CASE WHEN $5 = 'suspended' THEN COALESCE(suspended_at, clock_timestamp()) END,
    suspend_claimed_at = NULL, lease_owner = NULL, lease_expires_at = NULL, updated_at = clock_timestamp()
WHERE `+configSwitchOwner+` AND a.switch_phase = $4
  AND (NOT ($4 = 'updating' AND $6::boolean) OR (`+configSwitchDrained+`))`,
			lease.BindingID, lease.Owner, lease.Epoch, exit.Phase, exit.State, exit.Retry)
		if err != nil {
			return err
		}
		if rows.RowsAffected() != 1 {
			return domain.ErrAggregateStateChanged
		}
		rows, err = tx.Exec(ctx, `UPDATE vela.actor_config_assignments
SET status = CASE WHEN $3 THEN 'retry_wait' ELSE 'stale' END, switch_phase = NULL,
    retry_at = CASE WHEN $3 THEN clock_timestamp() + LEAST(60, $8::int << LEAST(GREATEST(attempts - 1, 0), 6)) * interval '1 second' END,
    busy_window_seconds = CASE WHEN $3 THEN busy_window_seconds ELSE 0 END,
    last_error = $4, derived_template = NULLIF($5, ''),
    mounted_digests = CASE WHEN $6 THEN mounted_digests ELSE '{}' END,
    composite_digest = CASE WHEN $6 THEN composite_digest END, updated_at = clock_timestamp()
WHERE binding_id = $1 AND actor_uid = $2 AND status = 'applying' AND switch_phase = 'claimed'
  AND (NOT ($3 AND $7 = 'updating') OR derived_template <> $5)`,
			lease.BindingID, exit.ActorUID, exit.Retry, ConfigSwitchFailurePrefix+exit.Reason, exit.PreviousTemplate, exit.PreserveMount,
			exit.Phase, configSwitchInitialBackoffSeconds)
		if err == nil && rows.RowsAffected() != 1 {
			return domain.ErrAggregateStateChanged
		}
		return err
	})
}

type VerifiedConfigMount struct {
	ActorUID, HarnessID          string
	Digests                      []string
	ImageReference, TemplateName string
	BaseTemplate, BaseUID        string
	BaseVersion                  int64
}

// FinishConfigSwitch accepts the identity observed after resume/probe. The
// updated phase must already have been recorded after the template swap.
func (s *Store) FinishConfigSwitch(ctx context.Context, lease ConfigSwitchLease, mount VerifiedConfigMount) error {
	image, err := domain.ParseSkillImage(mount.ImageReference)
	if err != nil {
		return fmt.Errorf("finish config switch: %w", err)
	}
	if mount.ActorUID == "" || mount.HarnessID == "" || len(mount.Digests) == 0 || mount.TemplateName == "" ||
		mount.BaseTemplate == "" || mount.BaseUID == "" || mount.BaseVersion <= 0 {
		return fmt.Errorf("finish config switch: %w", domain.ErrAggregateStateChanged)
	}
	err = pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		rows, err := tx.Exec(ctx, `UPDATE vela.aggregate_bindings a
SET state = 'active', switch_kind = NULL, switch_phase = NULL, config_prepared_epoch = NULL,
    config_busy_until = NULL, config_busy_recheck_scheduled = false,
    suspended_at = NULL, suspend_claimed_at = NULL, last_activity_at = clock_timestamp(),
    lease_owner = NULL, lease_expires_at = NULL, updated_at = clock_timestamp()
WHERE `+configSwitchOwner+` AND a.switch_phase = 'updated'
  AND EXISTS (SELECT FROM vela.actor_bindings b WHERE b.id = $1 AND b.actor_uid = $4 AND b.harness_id = $5)
  AND `+configSwitchDrained,
			lease.BindingID, lease.Owner, lease.Epoch, mount.ActorUID, mount.HarnessID)
		if err != nil {
			return err
		}
		if rows.RowsAffected() != 1 {
			return domain.ErrAggregateStateChanged
		}
		rows, err = tx.Exec(ctx, `UPDATE vela.actor_config_assignments
SET status = 'ready', switch_phase = NULL, mounted_digests = desired_digests, composite_digest = $4,
    derived_template = $5, base_template = $6, base_uid = $7, base_version = $8,
    blocked_reason = NULL, last_error = NULL, retry_at = NULL, attempts = 0, busy_window_seconds = 0,
    updated_at = clock_timestamp()
WHERE binding_id = $1 AND actor_uid = $2 AND desired_digests = $3 AND derived_template = $5
  AND base_template = $6 AND base_uid = $7 AND base_version = $8
  AND status = 'applying' AND switch_phase = 'claimed'`,
			lease.BindingID, mount.ActorUID, mount.Digests, image.Digest, mount.TemplateName,
			mount.BaseTemplate, mount.BaseUID, strconv.FormatInt(mount.BaseVersion, 10))
		if err == nil && rows.RowsAffected() != 1 {
			return domain.ErrAggregateStateChanged
		}
		return err
	})
	if err != nil {
		return fmt.Errorf("finish config switch: %w", err)
	}
	return nil
}
