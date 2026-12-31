package store

import (
	"context"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/domain"
)

func (s *Store) ClaimEgressSwitch(ctx context.Context, b domain.Binding, owner string, lease time.Duration) (ConfigSwitchLease, string, error) {
	l := ConfigSwitchLease{BindingID: b.ID, Owner: owner}
	var phase string
	err := s.pool.QueryRow(ctx, `UPDATE vela.aggregate_bindings SET
	state = 'config_switching', switch_kind = 'egress',
	switch_phase = COALESCE(switch_phase, CASE WHEN state = 'suspended' THEN 'egress_suspended' ELSE 'claimed' END),
	config_prepared_epoch = CASE WHEN switch_phase = 'prepared' THEN config_fence_epoch + 1 END,
	config_fence_epoch = config_fence_epoch + 1, lease_owner = $2,
	lease_expires_at = clock_timestamp() + ($5::bigint * interval '1 microsecond'), updated_at = clock_timestamp()
WHERE active_binding_id = $1 AND tenant_id = $3 AND agent_id = $4 AND aggregate_id = $6
	AND (state IN ('active', 'suspended') OR (state = 'config_switching' AND switch_kind = 'egress'))
	AND (lease_expires_at IS NULL OR lease_expires_at <= clock_timestamp())
RETURNING config_fence_epoch, switch_phase`, b.ID, owner, b.TenantID, b.AgentID, lease.Microseconds(), b.AggregateID).Scan(&l.Epoch, &phase)
	return l, phase, err
}

const egressSwitchOwner = switchDrainOwner + ` AND a.switch_kind = 'egress'`

func (s *Store) CheckEgressSwitch(ctx context.Context, l ConfigSwitchLease) error {
	var current bool
	err := s.pool.QueryRow(ctx, `SELECT EXISTS (SELECT FROM vela.aggregate_bindings a WHERE `+egressSwitchOwner+`
	AND NOT EXISTS (SELECT FROM vela.dispatch_claims WHERE binding_id = $1)
	AND NOT EXISTS (SELECT FROM vela.config_drain_claims WHERE binding_id = $1 AND expires_at > clock_timestamp()))`,
		l.BindingID, l.Owner, l.Epoch).Scan(&current)
	if err == nil && !current {
		return domain.ErrAggregateConfigSwitching
	}
	return err
}

func (s *Store) FinishEgressSwitch(ctx context.Context, l ConfigSwitchLease, state string, hash *string) error {
	rows, err := s.pool.Exec(ctx, `UPDATE vela.aggregate_bindings a SET state = $4,
	egress_template_hash = COALESCE($5, egress_template_hash), switch_kind = NULL, switch_phase = NULL,
	config_prepared_epoch = NULL, lease_owner = NULL, lease_expires_at = NULL, updated_at = clock_timestamp()
WHERE `+egressSwitchOwner+` AND NOT EXISTS (SELECT FROM vela.dispatch_claims WHERE binding_id = $1)`,
		l.BindingID, l.Owner, l.Epoch, state, hash)
	if err == nil && rows.RowsAffected() != 1 {
		return domain.ErrAggregateStateChanged
	}
	return err
}
