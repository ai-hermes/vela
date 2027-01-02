package store

import (
	"context"
	"errors"
	"slices"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

// ClaimSharedConfigRPC protects an admitted submission's runtime calls. A
// switch can set its fence while the claim is held, but must drain it before
// touching the Actor. Shared claims use -1 because routine assignment leases
// can change the assignment epoch without switching the mount.
func (s *Store) ClaimSharedConfigRPC(ctx context.Context, r domain.Request, b domain.Binding,
	submissionID int64, version string, ttl time.Duration) (DrainClaim, error) {
	if b.ID != r.BindingID || b.AggregateID != "" || ttl.Microseconds() <= 0 {
		return DrainClaim{}, domain.ErrAggregateStateChanged
	}
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return DrainClaim{}, err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	var fenced, retired bool
	var mounted []string
	err = tx.QueryRow(ctx, `SELECT switch_phase IS NOT NULL, status = 'retired', mounted_digests
FROM vela.actor_config_assignments WHERE binding_id = $1 AND actor_uid = $2 FOR SHARE`,
		b.ID, b.ActorUID).Scan(&fenced, &retired, &mounted)
	if errors.Is(err, pgx.ErrNoRows) {
		return DrainClaim{}, ErrSharedConfigNotOptedIn
	}
	if err != nil {
		return DrainClaim{}, err
	}
	if fenced || retired {
		return DrainClaim{}, domain.ErrAggregateConfigSwitching
	}
	gate, err := readBindingConfigGate(ctx, tx, b.ID)
	if err != nil {
		return DrainClaim{}, err
	}
	if gate.AllowsMaterialization(version) {
		pin, err := readRequestConfigPin(ctx, tx, r.ID)
		if err != nil {
			return DrainClaim{}, err
		}
		if pin != nil && !slices.Contains(mounted, pin.Digest) {
			return DrainClaim{}, ErrDispatchConfigNotMounted
		}
	}
	c := DrainClaim{ID: uuid.New(), Epoch: -1}
	rows, err := tx.Exec(ctx, `INSERT INTO vela.config_drain_claims (id, binding_id, fence_epoch, expires_at)
SELECT $1, r.binding_id, $2, clock_timestamp() + ($3::bigint * interval '1 microsecond')
FROM vela.agent_requests r JOIN vela.actor_bindings b ON b.id = r.binding_id
WHERE r.id = $4 AND r.binding_id = $5 AND r.tenant_id = $6 AND r.agent_id = $7
  AND r.status = 'admitted' AND r.actor_submission_id = $8
  AND b.aggregate_id IS NULL AND b.actor_uid = $9 AND b.harness_id = $10`,
		c.ID, c.Epoch, ttl.Microseconds(), r.ID, b.ID, r.TenantID, r.AgentID, submissionID, b.ActorUID, r.HarnessID)
	if err != nil {
		return DrainClaim{}, err
	}
	if rows.RowsAffected() != 1 {
		return DrainClaim{}, domain.ErrAggregateStateChanged
	}
	return c, tx.Commit(ctx)
}

func (s *Store) checkSharedConfigRPC(ctx context.Context, c DrainClaim) (bool, error) {
	var valid bool
	err := s.pool.QueryRow(ctx, `SELECT EXISTS (
    SELECT FROM vela.config_drain_claims c
    JOIN vela.actor_bindings b ON b.id = c.binding_id
    JOIN vela.actor_config_assignments x ON x.binding_id = b.id AND x.actor_uid = b.actor_uid
    WHERE c.id = $1 AND c.fence_epoch = -1 AND c.expires_at > clock_timestamp() AND x.status <> 'retired'
)`, c.ID).Scan(&valid)
	return valid, err
}
