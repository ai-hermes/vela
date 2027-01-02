package store

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/db"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

const configBusyOwner = configSwitchOwner + ` AND a.switch_phase = 'draining'`

const configBusyWaits = `FROM vela.agent_requests r
JOIN vela.request_config_pins p ON p.request_id = r.id
JOIN vela.agent_config_revisions rev ON rev.id = p.config_revision_id
JOIN vela.actor_config_assignments x ON x.binding_id = r.binding_id AND x.actor_uid = $2
WHERE r.binding_id = $1 AND r.status = 'queued' AND r.actor_submission_id IS NULL
  AND r.cancel_requested_at IS NULL AND NOT r.dedicated_dispatch_started
  AND NOT EXISTS (SELECT FROM vela.dispatch_claims c WHERE c.request_id = r.id)
  AND NOT (rev.digest = ANY(x.mounted_digests))`

// SettleExpiredConfigBusyWaits shares Q12's unknown-outcome guard. The
// aggregate row remains locked through each request's terminal transaction.
func (s *Store) SettleExpiredConfigBusyWaits(ctx context.Context, lease ConfigSwitchLease, actorUID string) error {
	check := func(tx pgx.Tx) error {
		var owned bool
		err := tx.QueryRow(ctx, `SELECT true FROM vela.aggregate_bindings a WHERE `+configBusyOwner+
			` FOR NO KEY UPDATE OF a`, lease.BindingID, lease.Owner, lease.Epoch).Scan(&owned)
		return aggregateLeaseError(err)
	}
	return s.settleExpiredConfigBusyWaits(ctx, lease.BindingID, actorUID, check)
}

func (s *Store) settleExpiredConfigBusyWaits(ctx context.Context, bindingID uuid.UUID, actorUID string, check func(pgx.Tx) error) error {
	rows, err := s.pool.Query(ctx, `SELECT r.id `+configBusyWaits+
		` AND r.created_at <= clock_timestamp() - ($3::bigint * interval '1 microsecond')
ORDER BY r.created_at, r.id`, bindingID, actorUID, domain.ConfigWaitLimit.Microseconds())
	if err != nil {
		return fmt.Errorf("list expired config waits: %w", err)
	}
	expired, err := pgx.CollectRows(rows, pgx.RowTo[uuid.UUID])
	if err != nil {
		return err
	}
	for _, id := range expired {
		if err := s.settleRequest(ctx, domain.UnavailableConfigSettlement(id), check); err != nil && !errors.Is(err, ErrDispatchOutcomeUnknown) {
			return fmt.Errorf("settle expired config wait: %w", err)
		}
	}
	return nil
}

// ScheduleConfigBusyRecheck records a window on the first 409 of each switch.
// It returns expired only after a 409 at or beyond the stored deadline.
func (s *Store) ScheduleConfigBusyRecheck(ctx context.Context, lease ConfigSwitchLease, actorUID string) (expired bool, err error) {
	if err := s.SettleExpiredConfigBusyWaits(ctx, lease, actorUID); err != nil {
		return false, err
	}
	err = pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		var now time.Time
		var deadline *time.Time
		var seconds int
		err := tx.QueryRow(ctx, `SELECT clock_timestamp(), a.config_busy_until, x.busy_window_seconds
FROM vela.aggregate_bindings a JOIN vela.actor_config_assignments x
    ON x.binding_id = a.active_binding_id AND x.actor_uid = $4
WHERE `+configBusyOwner+` AND x.status = 'applying'
FOR NO KEY UPDATE OF a`, lease.BindingID, lease.Owner, lease.Epoch, actorUID).Scan(&now, &deadline, &seconds)
		if err != nil {
			return aggregateLeaseError(err)
		}
		var oldest *time.Time
		if err := tx.QueryRow(ctx, `SELECT min(r.created_at) `+configBusyWaits, lease.BindingID, actorUID).Scan(&oldest); err != nil {
			return err
		}
		until, seconds := configBusyDeadline(now, deadline, oldest, seconds)
		if expired = !now.Before(until); expired {
			return nil
		}
		if _, err := tx.Exec(ctx, `UPDATE vela.actor_config_assignments SET busy_window_seconds = $3,
    last_error = CASE WHEN last_error LIKE $5 || '%' THEN $5 || ': ' || $4 ELSE $6 || $4 END,
    updated_at = clock_timestamp()
WHERE binding_id = $1 AND actor_uid = $2`, lease.BindingID, actorUID, seconds, ConfigSwitchBusy, ConfigMismatchReason,
			ConfigSwitchFailurePrefix); err != nil {
			return err
		}
		return scheduleConfigDrainRecheck(ctx, tx, lease, &until)
	})
	if err != nil {
		return false, fmt.Errorf("schedule config busy recheck: %w", err)
	}
	return expired, nil
}

// ScheduleConfigDrainRecheck yields while an in-flight claim drains. A planned
// recheck keeps the fence epoch, including for in-flight cancel and live reads.
func (s *Store) ScheduleConfigDrainRecheck(ctx context.Context, lease ConfigSwitchLease) error {
	return scheduleConfigDrainRecheck(ctx, s.pool, lease, nil)
}

func scheduleConfigDrainRecheck(ctx context.Context, conn db.DBTX, lease ConfigSwitchLease, deadline *time.Time) error {
	tag, err := conn.Exec(ctx, `UPDATE vela.aggregate_bindings a SET config_busy_until = COALESCE($4, config_busy_until),
    config_busy_recheck_scheduled = true,
    lease_expires_at = LEAST(lease_expires_at, $4, clock_timestamp() + interval '1 second'),
    updated_at = clock_timestamp()
WHERE `+configSwitchOwner+` AND a.switch_phase IN ('claimed', 'draining', 'preparing')`,
		lease.BindingID, lease.Owner, lease.Epoch, deadline)
	if err == nil && tag.RowsAffected() != 1 {
		return domain.ErrAggregateStateChanged
	}
	return err
}

func configBusyDeadline(now time.Time, deadline, oldest *time.Time, seconds int) (time.Time, int) {
	if deadline == nil {
		seconds = nextConfigBusyWindow(seconds, oldest != nil)
		until := now.Add(time.Duration(seconds) * time.Second)
		deadline = &until
	}
	if oldest != nil {
		budget := oldest.Add(domain.ConfigWaitLimit)
		if budget.Before(*deadline) {
			return budget, seconds
		}
	}
	return *deadline, seconds
}

func nextConfigBusyWindow(previous int, waiting bool) int {
	if !waiting || previous == 0 {
		return configSwitchInitialBackoffSeconds
	}
	return min(previous*2, int(domain.ConfigWaitLimit/time.Second))
}
