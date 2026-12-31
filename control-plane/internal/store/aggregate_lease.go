package store

import (
	"context"
	"errors"

	"github.com/ai-hermes/vela/control-plane/internal/db"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/jackc/pgx/v5"
)

const aggregateLeaseWhere = `tenant_id = $1 AND agent_id = $2 AND aggregate_id = $3
	AND active_binding_id IS NOT DISTINCT FROM $4::uuid AND state = $5 AND lease_owner = $6
	AND lease_expires_at > clock_timestamp()`

func (s *Store) ReadAggregateLease(ctx context.Context, l domain.AggregateLease) (int64, error) {
	var epoch int64
	err := s.pool.QueryRow(ctx, `SELECT config_fence_epoch FROM vela.aggregate_bindings WHERE `+aggregateLeaseWhere,
		l.TenantID, l.AgentID, l.AggregateID, l.BindingID, l.State, l.Owner).Scan(&epoch)
	return epoch, aggregateLeaseError(err)
}

func (s *Store) CheckAggregateLease(ctx context.Context, l domain.AggregateLease) error {
	return checkAggregateLease(ctx, s.pool, l, false)
}

func checkAggregateLease(ctx context.Context, q db.DBTX, l domain.AggregateLease, lock bool) error {
	query := `SELECT true FROM vela.aggregate_bindings WHERE ` + aggregateLeaseWhere + ` AND config_fence_epoch = $7`
	if lock {
		query += ` FOR NO KEY UPDATE`
	}
	var current bool
	return aggregateLeaseError(q.QueryRow(ctx, query,
		l.TenantID, l.AgentID, l.AggregateID, l.BindingID, l.State, l.Owner, l.Epoch).Scan(&current))
}

func aggregateLeaseError(err error) error {
	if errors.Is(err, pgx.ErrNoRows) {
		return domain.ErrAggregateStateChanged
	}
	return err
}

func (s *Store) writeUnderAggregateLease(ctx context.Context, l domain.AggregateLease, write func(*db.Queries) error) error {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if err := checkAggregateLease(ctx, tx, l, true); err != nil {
		return err
	}
	if err := write(s.queries.WithTx(tx)); err != nil {
		return err
	}
	return tx.Commit(ctx)
}
