package store

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/db"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

type AssignmentStatus string

const (
	AssignmentPending   AssignmentStatus = "pending"
	AssignmentApplying  AssignmentStatus = "applying"
	AssignmentReady     AssignmentStatus = "ready"
	AssignmentRetryWait AssignmentStatus = "retry_wait"
	AssignmentBlocked   AssignmentStatus = "blocked"
	AssignmentStale     AssignmentStatus = "stale"
	AssignmentRetired   AssignmentStatus = "retired"
)

type AssignmentKey struct {
	BindingID uuid.UUID
	ActorUID  string
}

type ActorConfigAssignment struct {
	AssignmentKey
	Status            AssignmentStatus
	BlockedReason     *string
	MountedDigests    []string
	DesiredDigests    []string
	BaseTemplate      *string
	TargetDigest      *string
	CompositeDigest   *string
	SwitchPhase       *string
	FenceEpoch        int64
	DerivedTemplate   *string
	BaseUID           *string
	BaseVersion       *string
	LeaseOwner        *string
	LeaseExpiresAt    *time.Time
	Attempts          int32
	BusyWindowSeconds int
	RetryAt           *time.Time
	LastError         *string
	CreatedAt         time.Time
	UpdatedAt         time.Time

	SharedSwitchTarget *SharedConfigSwitchTarget
}

type AssignmentLease struct {
	AssignmentKey
	Owner string
	Epoch int64
}

type AssignmentUpdate struct {
	// A nil target preserves the previous target. An empty target clears it.
	TargetDigest *string
	// Ready requires an explicit mounted set, including an empty set.
	MountedDigests  []string
	CompositeDigest *string
	BlockedReason   *string
	RetryAt         *time.Time
	LastError       *string
}

var ErrAssignmentTransition = errors.New("invalid assignment state transition")

// ConfigMismatchReason records that the runtime rejected a pinned digest with
// typed 409 config mismatch. The mounted set is preserved for re-verification.
const ConfigMismatchReason = "actor config mismatch"

// MarkConfigAssignmentStale keeps the old mounted revision set and schedules
// reconciler re-verification after a runtime config mismatch.
func (s *Store) MarkConfigAssignmentStale(ctx context.Context, bindingID uuid.UUID, actorUID, reason string) (bool, error) {
	if reason == "" {
		reason = ConfigMismatchReason
	}
	result, err := s.pool.Exec(ctx, `UPDATE vela.actor_config_assignments
SET status = 'stale', blocked_reason = NULL, last_error = $3, updated_at = clock_timestamp()
WHERE binding_id = $1 AND actor_uid = $2 AND status IN ('ready', 'pending') AND switch_phase IS NULL`,
		bindingID, actorUID, reason)
	if err != nil {
		return false, fmt.Errorf("mark actor config assignment stale: %w", err)
	}
	return result.RowsAffected() == 1, nil
}

func (s *Store) EnsureActorConfigAssignment(ctx context.Context, key AssignmentKey) (ActorConfigAssignment, error) {
	if err := ensureActorConfigAssignment(ctx, s.pool, key, false); err != nil {
		return ActorConfigAssignment{}, err
	}
	return s.readActorConfigAssignment(ctx, `SELECT * FROM vela.actor_config_assignments
WHERE binding_id = $1 AND actor_uid = $2`, key.BindingID, key.ActorUID)
}

// A shared assignment records explicit opt-in and is inserted only by registration.
func ensureActorConfigAssignment(ctx context.Context, conn db.DBTX, key AssignmentKey, sharedOptIn bool) error {
	_, err := conn.Exec(ctx, `INSERT INTO vela.actor_config_assignments (binding_id, actor_uid)
SELECT id, $2 FROM vela.actor_bindings WHERE id = $1 AND (aggregate_id IS NOT NULL OR ($3 AND actor_uid = $2))
ON CONFLICT (binding_id, actor_uid) DO NOTHING`, key.BindingID, key.ActorUID, sharedOptIn)
	if err != nil {
		return fmt.Errorf("ensure actor config assignment: %w", err)
	}
	return nil
}

// ConfigSwitchKind returns the active aggregate switch kind for a binding, or
// an empty string when the binding is not inside a config_switching fence.
func (s *Store) ConfigSwitchKind(ctx context.Context, bindingID uuid.UUID) (string, error) {
	var kind string
	err := s.pool.QueryRow(ctx, `SELECT COALESCE(switch_kind, '') FROM vela.aggregate_bindings
WHERE active_binding_id = $1`, bindingID).Scan(&kind)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", nil
	}
	if err != nil {
		return "", fmt.Errorf("read aggregate switch kind: %w", err)
	}
	return kind, nil
}

// ConfigLayerFailed reports a permanent config bundle failure for a digest.
func (s *Store) ConfigLayerFailed(ctx context.Context, tenantID, digest string) (bool, error) {
	var failed bool
	err := s.pool.QueryRow(ctx, `SELECT EXISTS (
SELECT FROM vela.config_bundles WHERE tenant_id = $1 AND config_digest = $2
  AND schema_version = 1 AND status = 'failed')`, tenantID, digest).Scan(&failed)
	if err != nil {
		return false, fmt.Errorf("read config layer failure: %w", err)
	}
	return failed, nil
}

// ClaimActorConfigAssignment returns pgx.ErrNoRows if the lease is unavailable.
func (s *Store) ClaimActorConfigAssignment(ctx context.Context, key AssignmentKey, owner string, ttl time.Duration) (ActorConfigAssignment, error) {
	if owner == "" || ttl.Microseconds() <= 0 {
		return ActorConfigAssignment{}, errors.New("assignment claim requires an owner and positive lease duration")
	}
	return s.readActorConfigAssignment(ctx, `UPDATE vela.actor_config_assignments
SET lease_owner = $3, lease_expires_at = clock_timestamp() + $4::bigint * interval '1 microsecond',
    fence_epoch = fence_epoch + 1, updated_at = clock_timestamp()
WHERE binding_id = $1 AND actor_uid = $2 AND status <> 'retired'
  AND (lease_expires_at IS NULL OR lease_expires_at <= clock_timestamp())
  AND (retry_at IS NULL OR retry_at <= clock_timestamp())
RETURNING *`, key.BindingID, key.ActorUID, owner, ttl.Microseconds())
}

func (s *Store) readActorConfigAssignment(ctx context.Context, query string, args ...any) (ActorConfigAssignment, error) {
	rows, err := s.pool.Query(ctx, query, args...)
	if err != nil {
		return ActorConfigAssignment{}, fmt.Errorf("query actor config assignment: %w", err)
	}
	return pgx.CollectExactlyOneRow(rows, pgx.RowToStructByName[ActorConfigAssignment])
}

const assignmentLeaseGuard = `binding_id = $1 AND actor_uid = $2 AND lease_owner = $3
  AND fence_epoch = $4 AND lease_expires_at > clock_timestamp()`

func (s *Store) RenewActorConfigAssignment(ctx context.Context, lease AssignmentLease, ttl time.Duration) (bool, error) {
	if ttl.Microseconds() <= 0 {
		return false, errors.New("assignment renewal requires a positive lease duration")
	}
	return s.updateActorConfigAssignment(ctx, lease, `UPDATE vela.actor_config_assignments
SET lease_expires_at = clock_timestamp() + $5::bigint * interval '1 microsecond', updated_at = clock_timestamp()
WHERE `+assignmentLeaseGuard, ttl.Microseconds())
}

func (s *Store) ReleaseActorConfigAssignment(ctx context.Context, lease AssignmentLease) (bool, error) {
	return s.updateActorConfigAssignment(ctx, lease, `UPDATE vela.actor_config_assignments
SET lease_owner = NULL, lease_expires_at = NULL, updated_at = clock_timestamp()
WHERE `+assignmentLeaseGuard)
}

func (s *Store) updateActorConfigAssignment(ctx context.Context, lease AssignmentLease, query string, args ...any) (bool, error) {
	result, err := s.pool.Exec(ctx, query, append([]any{lease.BindingID, lease.ActorUID, lease.Owner, lease.Epoch}, args...)...)
	if err != nil {
		return false, fmt.Errorf("update actor config assignment: %w", err)
	}
	return result.RowsAffected() == 1, nil
}

// TransitionActorConfigAssignment uses the expected state and lease epoch as
// guards. A false result means the expected state or lease is no longer current.
// For shared bindings, a non-null switch phase fences the whole assignment,
// including after the lease expires. Dispatch must take a share lock on this row.
func (s *Store) TransitionActorConfigAssignment(ctx context.Context, lease AssignmentLease, from, to AssignmentStatus, update AssignmentUpdate) (bool, error) {
	if !assignmentTransitionAllowed(from, to) || (to == AssignmentReady) != (update.MountedDigests != nil) ||
		(to == AssignmentBlocked) != (update.BlockedReason != nil) || (to == AssignmentRetryWait) != (update.RetryAt != nil) ||
		(to != AssignmentReady && update.CompositeDigest != nil) {
		return false, fmt.Errorf("%w: %s -> %s", ErrAssignmentTransition, from, to)
	}
	mounted := slices.Clone(update.MountedDigests)
	slices.Sort(mounted)
	mounted = slices.Compact(mounted)
	return s.updateActorConfigAssignment(ctx, lease, `WITH binding AS MATERIALIZED (
    SELECT b.aggregate_id IS NULL AS shared, b.tenant_id, b.agent_id
    FROM vela.actor_config_assignments x JOIN vela.actor_bindings b ON b.id = x.binding_id
    WHERE x.binding_id = $1 AND x.actor_uid = $2
    FOR UPDATE OF x
)
UPDATE vela.actor_config_assignments
SET status = $6, blocked_reason = $7, retry_at = $8, last_error = $9,
    target_digest = CASE WHEN $10::text IS NULL THEN target_digest ELSE NULLIF($10, '') END,
    mounted_digests = COALESCE($11::text[], mounted_digests),
    composite_digest = CASE WHEN $6 = 'ready' THEN $12 ELSE composite_digest END,
    switch_phase = CASE WHEN NOT binding.shared THEN switch_phase WHEN $6 = 'applying' THEN 'claimed' END,
    attempts = attempts + CASE WHEN $6 = 'applying' THEN 1 ELSE 0 END,
    lease_owner = CASE WHEN $6 = 'retired' THEN NULL ELSE lease_owner END,
    lease_expires_at = CASE WHEN $6 = 'retired' THEN NULL ELSE lease_expires_at END,
    updated_at = clock_timestamp()
FROM binding
WHERE `+assignmentLeaseGuard+` AND status = $5 AND shared_switch_target IS NULL
  AND ($6 <> 'applying' OR retry_at IS NULL OR retry_at <= clock_timestamp())
  AND (NOT binding.shared OR CASE
    WHEN $6 = 'applying' THEN EXISTS (
      SELECT FROM vela.binding_config_gates WHERE binding_id = $1 AND mode = 'verify' AND substrate_version = $13
    ) AND EXISTS (
      SELECT FROM vela.agent_config_revisions WHERE tenant_id = binding.tenant_id AND agent_id = binding.agent_id AND status = 'active'
    )
    WHEN switch_phase IS NOT NULL THEN NOT EXISTS (SELECT FROM vela.dispatch_claims WHERE binding_id = $1)
    ELSE true END)`,
		from, to, update.BlockedReason, update.RetryAt, update.LastError, update.TargetDigest, mounted, update.CompositeDigest,
		domain.ConfigImageVolumeVersion)
}

func assignmentTransitionAllowed(from, to AssignmentStatus) bool {
	switch from {
	case AssignmentPending, AssignmentReady, AssignmentBlocked, AssignmentStale, AssignmentRetryWait:
		return to != from && (to == AssignmentApplying || to == AssignmentBlocked || to == AssignmentStale || to == AssignmentRetired)
	case AssignmentApplying:
		return to == AssignmentReady || to == AssignmentRetryWait || to == AssignmentBlocked || to == AssignmentStale || to == AssignmentRetired
	default:
		return false
	}
}
