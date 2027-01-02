package store

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
)

const sharedConfigBusyOwner = sharedSwitchGuard + ` AND switch_phase IN ('preparing', 'draining') AND ` + configSwitchDrained

func (s *Store) SettleExpiredSharedConfigBusyWaits(ctx context.Context, lease AssignmentLease) error {
	return s.settleExpiredSharedConfigWaits(ctx, lease, sharedConfigBusyOwner)
}

func (s *Store) settleExpiredSharedConfigWaits(ctx context.Context, lease AssignmentLease, guard string) error {
	check := func(tx pgx.Tx) error {
		var owned bool
		err := tx.QueryRow(ctx, `SELECT true FROM vela.actor_config_assignments WHERE `+guard+
			` FOR UPDATE`, lease.BindingID, lease.ActorUID, lease.Owner, lease.Epoch).Scan(&owned)
		return aggregateLeaseError(err)
	}
	return s.settleExpiredConfigBusyWaits(ctx, lease.BindingID, lease.ActorUID, check)
}

// ScheduleSharedConfigBusyRecheck records a busy prepare-sleep result and
// schedules lease takeover while keeping the binding fenced.
func (s *Store) ScheduleSharedConfigBusyRecheck(ctx context.Context, lease AssignmentLease) (expired bool, err error) {
	if err := s.SettleExpiredSharedConfigBusyWaits(ctx, lease); err != nil {
		return false, err
	}
	err = pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		var now time.Time
		var deadline, oldest *time.Time
		var seconds int
		err := tx.QueryRow(ctx, `SELECT clock_timestamp(), (shared_switch_target->>'busyUntil')::timestamptz, busy_window_seconds
FROM vela.actor_config_assignments WHERE `+sharedConfigBusyOwner+` FOR UPDATE`,
			lease.BindingID, lease.ActorUID, lease.Owner, lease.Epoch).Scan(&now, &deadline, &seconds)
		if err != nil {
			return aggregateLeaseError(err)
		}
		if err := tx.QueryRow(ctx, `SELECT min(r.created_at) `+configBusyWaits, lease.BindingID, lease.ActorUID).Scan(&oldest); err != nil {
			return err
		}
		until, seconds := configBusyDeadline(now, deadline, oldest, seconds)
		expired = !now.Before(until)
		result, err := tx.Exec(ctx, `UPDATE vela.actor_config_assignments
SET switch_phase = 'draining', shared_switch_target = jsonb_set(shared_switch_target, '{busyUntil}', to_jsonb($5::timestamptz)),
    busy_window_seconds = $6, last_error = $8,
    lease_expires_at = CASE WHEN $7 THEN lease_expires_at
      ELSE LEAST(lease_expires_at, $5, clock_timestamp() + interval '1 second') END,
    updated_at = clock_timestamp()
WHERE `+sharedConfigBusyOwner, lease.BindingID, lease.ActorUID, lease.Owner, lease.Epoch,
			until, seconds, expired, ConfigSwitchFailurePrefix+ConfigSwitchBusy)
		return sharedSwitchResult(result.RowsAffected() == 1, err)
	})
	if err != nil {
		return false, fmt.Errorf("schedule shared config busy recheck: %w", err)
	}
	return expired, nil
}
