package store

import (
	"context"

	"github.com/ai-hermes/vela/control-plane/internal/domain"
)

const sharedConfigWakeRequests = `FROM vela.agent_requests r
JOIN vela.request_config_pins p ON p.request_id = r.id
JOIN vela.agent_config_revisions rev ON rev.id = p.config_revision_id
JOIN vela.tenants t ON t.id = r.tenant_id
CROSS JOIN vela.global_kill_switch g
WHERE r.binding_id = x.binding_id AND r.status = 'queued' AND r.actor_submission_id IS NULL
  AND r.cancel_requested_at IS NULL AND NOT r.dedicated_dispatch_started
  AND COALESCE(r.created_at > GREATEST(g.kill_cutoff, t.kill_cutoff), true)`

// SharedConfigQueuedWakeDemand separates work that can wake the current
// template from new-digest work that needs the switch before dispatch.
func (s *Store) SharedConfigQueuedWakeDemand(ctx context.Context, key AssignmentKey, mounted bool) (bool, error) {
	var demand bool
	err := s.pool.QueryRow(ctx, `SELECT EXISTS (
SELECT FROM vela.actor_config_assignments x WHERE x.binding_id = $1 AND x.actor_uid = $2
  AND EXISTS (SELECT `+sharedConfigWakeRequests+`
    AND (rev.digest = ANY(x.mounted_digests)) = $3
    AND ($3 OR r.created_at > clock_timestamp() - $4::bigint * interval '1 microsecond'))
)`, key.BindingID, key.ActorUID, mounted, domain.ConfigWaitLimit.Microseconds()).Scan(&demand)
	return demand, err
}

// SharedConfigSnapshotInputDemand reports durable input work for admitted
// submissions the current template can serve after a normal resume.
func (s *Store) SharedConfigSnapshotInputDemand(ctx context.Context, key AssignmentKey) (bool, error) {
	var demand bool
	err := s.pool.QueryRow(ctx, `SELECT EXISTS (
    SELECT FROM vela.actor_config_assignments x
    JOIN vela.agent_requests r ON r.binding_id = x.binding_id
    LEFT JOIN vela.request_config_pins p ON p.request_id = r.id
    LEFT JOIN vela.agent_config_revisions rev ON rev.id = p.config_revision_id
    WHERE x.binding_id = $1 AND x.actor_uid = $2
      AND r.status = 'admitted' AND r.actor_submission_id IS NOT NULL
      AND (p.request_id IS NULL OR rev.digest = ANY(x.mounted_digests))
      AND (EXISTS (
        SELECT FROM vela.request_waits w WHERE w.request_uuid = r.id
          AND w.subject_type = 'submission_input' AND w.state IN ('resolved', 'delivering')
          AND (w.submission_id IS NULL OR w.submission_id = r.actor_submission_id)
      ) OR EXISTS (
        SELECT FROM vela.request_input_receipts i WHERE i.request_uuid = r.id
          AND i.wait_id IS NULL AND i.kind = 'message' AND i.state IN ('queued', 'delivering')
      ))
)`, key.BindingID, key.ActorUID).Scan(&demand)
	return demand, err
}

const sharedSnapshotWaitOwner = sharedSwitchGuard + ` AND switch_phase = 'snapshot_wait' AND ` + configSwitchDrained

func (s *Store) SettleExpiredSharedSnapshotWaits(ctx context.Context, lease AssignmentLease) error {
	return s.settleExpiredSharedConfigWaits(ctx, lease, sharedSnapshotWaitOwner)
}

func (s *Store) ScheduleSharedSnapshotRecheck(ctx context.Context, lease AssignmentLease) error {
	return sharedSwitchResult(s.updateActorConfigAssignment(ctx, lease, `UPDATE vela.actor_config_assignments
SET lease_expires_at = LEAST(lease_expires_at, clock_timestamp() + interval '5 seconds'),
    updated_at = clock_timestamp()
WHERE `+sharedSnapshotWaitOwner))
}
