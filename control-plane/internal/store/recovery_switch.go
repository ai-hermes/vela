package store

import (
	"context"
	"errors"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

func (s *Store) ClaimRecoverySwitch(ctx context.Context, b domain.Binding, owner string, ttl time.Duration, dispatch *DispatchClaim) (ConfigSwitchLease, error) {
	l := ConfigSwitchLease{BindingID: b.ID, Owner: owner}
	var requestID *uuid.UUID
	if dispatch != nil {
		requestID = &dispatch.RequestID
	}
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return l, err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	err = tx.QueryRow(ctx, `UPDATE vela.aggregate_bindings SET state = 'config_switching',
		switch_kind = 'recover', switch_phase = 'recovering', config_fence_epoch = config_fence_epoch + 1,
		recovery_dispatch_request_id = CASE WHEN state = 'active' THEN $7::uuid ELSE recovery_dispatch_request_id END,
		config_prepared_epoch = NULL, lease_owner = $2,
		lease_expires_at = clock_timestamp() + ($6::bigint * interval '1 microsecond'), updated_at = clock_timestamp()
	WHERE active_binding_id = $1 AND tenant_id = $3 AND agent_id = $4 AND aggregate_id = $5
	  AND (state = 'active' OR (state = 'config_switching' AND switch_kind = 'recover'))
	  AND (lease_expires_at IS NULL OR lease_expires_at <= clock_timestamp())
	  AND (state = 'active' OR ($7::uuid IS NULL AND NOT EXISTS (
		SELECT FROM vela.dispatch_claims WHERE request_id = recovery_dispatch_request_id AND binding_id = $1
		AND expires_at > clock_timestamp())))
	RETURNING config_fence_epoch`, b.ID, owner, b.TenantID, b.AgentID, b.AggregateID, ttl.Microseconds(), requestID).Scan(&l.Epoch)
	if errors.Is(err, pgx.ErrNoRows) {
		return l, domain.ErrAggregateConfigSwitching
	}
	if err != nil {
		return l, err
	}
	if dispatch != nil {
		rows, err := tx.Exec(ctx, `UPDATE vela.dispatch_claims SET fence_epoch = $5
		WHERE request_id = $1 AND binding_id = $2 AND owner = $3 AND fence_epoch = $4
		  AND expires_at > clock_timestamp()`, dispatch.RequestID, b.ID, dispatch.Owner, l.Epoch-1, l.Epoch)
		if err != nil {
			return l, err
		}
		if rows.RowsAffected() != 1 || dispatch.BindingID != b.ID || dispatch.Epoch != l.Epoch-1 {
			return l, domain.ErrAggregateStateChanged
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return l, err
	}
	if dispatch != nil {
		dispatch.Epoch = l.Epoch
	}
	return l, nil
}

const recoveryOwner = switchDrainOwner + ` AND a.switch_kind = 'recover'
	AND ($4 = '00000000-0000-0000-0000-000000000000'::uuid OR EXISTS (
		SELECT FROM vela.dispatch_claims c WHERE c.binding_id = $1 AND c.request_id = $4
		AND c.owner = $5 AND c.fence_epoch = $3 AND c.expires_at > clock_timestamp()))`

// Recovery wakes the same Actor without cutting over its configuration.
// Expired Submit claims remain durable for replay once the Actor is awake.
const recoveryDrained = `NOT EXISTS (SELECT FROM vela.dispatch_claims WHERE binding_id = $1
	AND request_id IS DISTINCT FROM a.recovery_dispatch_request_id AND expires_at > clock_timestamp())
	AND NOT EXISTS (SELECT FROM vela.config_drain_claims WHERE binding_id = $1 AND expires_at > clock_timestamp())`

func (s *Store) CheckRecoverySwitch(ctx context.Context, l ConfigSwitchLease, own DispatchClaim) (bool, error) {
	var drained bool
	err := s.pool.QueryRow(ctx, `SELECT `+recoveryDrained+` FROM vela.aggregate_bindings a WHERE `+recoveryOwner,
		l.BindingID, l.Owner, l.Epoch, own.RequestID, own.Owner).Scan(&drained)
	return drained, aggregateLeaseError(err)
}

func (s *Store) FinishRecoverySwitch(ctx context.Context, l ConfigSwitchLease, own DispatchClaim) error {
	rows, err := s.pool.Exec(ctx, `UPDATE vela.aggregate_bindings a SET state = 'active',
		switch_kind = NULL, switch_phase = NULL, lease_owner = NULL, lease_expires_at = NULL,
		recovery_dispatch_request_id = NULL, updated_at = clock_timestamp()
	WHERE `+recoveryOwner+` AND `+recoveryDrained+`
	  AND NOT EXISTS (SELECT FROM vela.binding_rollback_states st
	    WHERE st.binding_id = a.active_binding_id
	      AND (st.revert_pending OR st.revert_epoch > st.reconciled_epoch))`,
		l.BindingID, l.Owner, l.Epoch, own.RequestID, own.Owner)
	if err == nil && rows.RowsAffected() != 1 {
		return domain.ErrAggregateStateChanged
	}
	return err
}

func (s *Store) ListExpiredRecoverySwitches(ctx context.Context, limit int) ([]domain.AggregateBindingRecord, error) {
	rows, err := s.pool.Query(ctx, `SELECT tenant_id, agent_id, aggregate_id FROM vela.aggregate_bindings
	WHERE state = 'config_switching' AND switch_kind = 'recover' AND lease_expires_at <= clock_timestamp()
	ORDER BY lease_expires_at LIMIT $1`, limit)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (domain.AggregateBindingRecord, error) {
		var record domain.AggregateBindingRecord
		err := row.Scan(&record.TenantID, &record.AgentID, &record.AggregateID)
		return record, err
	})
}
