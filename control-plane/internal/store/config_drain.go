package store

import (
	"context"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

const drainOpen = `(a.state IN ('active', 'suspended') OR
    (a.state = 'config_switching' AND a.switch_phase IN ('claimed', 'draining')))`

type DrainClaim struct {
	ID        uuid.UUID
	Epoch     int64
	Switching bool
}

func (s *Store) ClaimConfigDrain(ctx context.Context, r domain.Request, ttl time.Duration) (DrainClaim, error) {
	c := DrainClaim{ID: uuid.New()}
	err := s.pool.QueryRow(ctx, `WITH candidate AS MATERIALIZED (
    SELECT a.active_binding_id, a.config_fence_epoch, a.state FROM vela.aggregate_bindings a
    WHERE a.tenant_id = $1 AND a.agent_id = $2 AND a.aggregate_id = $3 AND a.active_binding_id = $4 AND `+drainOpen+`
    FOR NO KEY UPDATE OF a
), claimed AS (
    INSERT INTO vela.config_drain_claims (id, binding_id, fence_epoch, expires_at)
    SELECT $5, active_binding_id, config_fence_epoch, clock_timestamp() + ($6::bigint * interval '1 microsecond') FROM candidate
    RETURNING id
) SELECT config_fence_epoch, state = 'config_switching' FROM candidate, claimed`,
		r.TenantID, r.AgentID, r.AggregateID, r.BindingID, c.ID, ttl.Microseconds()).Scan(&c.Epoch, &c.Switching)
	return c, err
}

func (s *Store) CheckConfigDrain(ctx context.Context, c DrainClaim) (bool, error) {
	if c.Epoch == -1 {
		return s.checkSharedConfigRPC(ctx, c)
	}
	var ok bool
	err := s.pool.QueryRow(ctx, `SELECT EXISTS (
    SELECT FROM vela.config_drain_claims c JOIN vela.aggregate_bindings a ON a.active_binding_id = c.binding_id
    WHERE c.id = $1 AND c.fence_epoch = $2 AND a.config_fence_epoch = c.fence_epoch
      AND c.expires_at > clock_timestamp() AND `+drainOpen+`
)`, c.ID, c.Epoch).Scan(&ok)
	return ok, err
}

func (s *Store) ReleaseConfigDrain(ctx context.Context, c DrainClaim) {
	_, _ = s.pool.Exec(ctx, `DELETE FROM vela.config_drain_claims WHERE id = $1`, c.ID)
}

func (s *Store) ConfigDrainPrepared(ctx context.Context, r domain.Request) (bool, error) {
	var prepared bool
	err := s.pool.QueryRow(ctx, `SELECT EXISTS (SELECT FROM vela.aggregate_bindings
    WHERE tenant_id = $1 AND agent_id = $2 AND aggregate_id = $3 AND active_binding_id = $4
      AND state = 'config_switching' AND config_prepared_epoch = config_fence_epoch)`,
		r.TenantID, r.AgentID, r.AggregateID, r.BindingID).Scan(&prepared)
	return prepared, err
}

type ConfigSwitchLease struct {
	BindingID uuid.UUID
	Owner     string
	Epoch     int64
}

const switchDrainOwner = `a.active_binding_id = $1 AND a.lease_owner = $2 AND a.config_fence_epoch = $3
    AND a.state = 'config_switching' AND a.lease_expires_at > clock_timestamp()`

func (s *Store) SetConfigDrainPhase(ctx context.Context, l ConfigSwitchLease, phase string) error {
	rows, err := s.pool.Exec(ctx, `UPDATE vela.aggregate_bindings a SET switch_phase = $4, updated_at = clock_timestamp(),
    config_prepared_epoch = CASE WHEN $4 = 'prepared' THEN a.config_fence_epoch END,
    suspend_claimed_at = CASE WHEN $4 = 'preparing' THEN clock_timestamp() ELSE suspend_claimed_at END
WHERE `+switchDrainOwner+`
    AND (($4 = 'preparing' AND (a.switch_phase IN ('claimed', 'draining', 'preparing')
      OR (a.switch_kind = 'egress' AND a.switch_phase = 'prepared')))
      OR ($4 IN ('prepared', 'draining') AND a.switch_phase = 'preparing'))
    AND NOT EXISTS (SELECT FROM vela.dispatch_claims WHERE binding_id = $1)`, l.BindingID, l.Owner, l.Epoch, phase)
	if err == nil && rows.RowsAffected() != 1 {
		return domain.ErrAggregateConfigSwitching
	}
	return err
}

func (s *Store) CheckConfigDrainClosed(ctx context.Context, l ConfigSwitchLease) error {
	_, err := s.pool.Exec(ctx, `DELETE FROM vela.config_drain_claims WHERE id IN
    (SELECT id FROM vela.config_drain_claims WHERE expires_at <= clock_timestamp() LIMIT 100)`)
	if err != nil {
		return err
	}
	var ready bool
	err = s.pool.QueryRow(ctx, `SELECT EXISTS (SELECT FROM vela.aggregate_bindings a WHERE `+switchDrainOwner+`
    AND a.switch_phase = 'preparing'
    AND NOT EXISTS (SELECT FROM vela.config_drain_claims WHERE binding_id = $1 AND expires_at > clock_timestamp()))`,
		l.BindingID, l.Owner, l.Epoch).Scan(&ready)
	if err == nil && !ready {
		return domain.ErrAggregateConfigSwitching
	}
	return err
}

func (s *Store) lockConfigSnapshot(ctx context.Context, tx pgx.Tx, l ConfigSwitchLease, requestID uuid.UUID) error {
	var valid bool
	return tx.QueryRow(ctx, `SELECT true FROM vela.aggregate_bindings a WHERE `+switchDrainOwner+`
    AND a.switch_phase = 'preparing' AND EXISTS (SELECT FROM vela.agent_requests WHERE id = $4 AND binding_id = $1)
    FOR NO KEY UPDATE OF a`, l.BindingID, l.Owner, l.Epoch, requestID).Scan(&valid)
}
