// Hand-maintained queries matching the sqlc style used by the other files in
// this package (sqlc is not run in this repository). Source: queries/harvest.sql.

package db

import (
	"context"
	"encoding/json"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgtype"
)

const stageRequestSettlement = `-- name: StageRequestSettlement :execrows
UPDATE vela.agent_requests
SET pending_settlement = $2,
    harvest_state = 'pending',
    harvest_deadline_at = clock_timestamp() + ($3::bigint * interval '1 microsecond'),
    harvest_lease_owner = NULL,
    harvest_lease_expires_at = NULL,
    runtime_state = NULL,
    runtime_observed_at = clock_timestamp()
WHERE id = $1
  AND status = 'admitted'
  AND harvest_state IS DISTINCT FROM 'pending'
`

type StageRequestSettlementParams struct {
	ID                uuid.UUID
	PendingSettlement json.RawMessage
	TimeoutMicros     int64
}

func (q *Queries) StageRequestSettlement(ctx context.Context, arg StageRequestSettlementParams) (int64, error) {
	result, err := q.db.Exec(ctx, stageRequestSettlement, arg.ID, arg.PendingSettlement, arg.TimeoutMicros)
	if err != nil {
		return 0, err
	}
	return result.RowsAffected(), nil
}

const claimPendingHarvests = `-- name: ClaimPendingHarvests :many
WITH due AS (
    SELECT id
    FROM vela.agent_requests
    WHERE harvest_state = 'pending'
      AND status = 'admitted'
      AND (harvest_lease_expires_at IS NULL OR harvest_lease_expires_at <= clock_timestamp())
    ORDER BY harvest_deadline_at, id
    FOR UPDATE SKIP LOCKED
    LIMIT $3
)
UPDATE vela.agent_requests r
SET harvest_lease_owner = $1,
    harvest_lease_expires_at = clock_timestamp() + ($2::bigint * interval '1 microsecond')
FROM due
WHERE r.id = due.id
RETURNING r.id, r.tenant_id, r.agent_id, r.binding_id, r.aggregate_id, r.harness_id,
          r.request_id, r.actor_submission_id, r.status, r.pending_settlement,
          r.harvest_deadline_at, r.harvest_lease_owner, r.harvest_lease_expires_at
`

type HarvestClaimRow struct {
	ID                    uuid.UUID
	TenantID              string
	AgentID               uuid.UUID
	BindingID             uuid.UUID
	AggregateID           string
	HarnessID             string
	RequestID             string
	ActorSubmissionID     pgtype.Int8
	Status                string
	PendingSettlement     []byte
	HarvestDeadlineAt     pgtype.Timestamptz
	HarvestLeaseOwner     pgtype.Text
	HarvestLeaseExpiresAt pgtype.Timestamptz
}

func (q *Queries) ClaimPendingHarvests(ctx context.Context, owner string, leaseMicros int64, limit int32) ([]HarvestClaimRow, error) {
	rows, err := q.db.Query(ctx, claimPendingHarvests, owner, leaseMicros, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	items := []HarvestClaimRow{}
	for rows.Next() {
		var i HarvestClaimRow
		if err := rows.Scan(
			&i.ID, &i.TenantID, &i.AgentID, &i.BindingID, &i.AggregateID, &i.HarnessID,
			&i.RequestID, &i.ActorSubmissionID, &i.Status, &i.PendingSettlement,
			&i.HarvestDeadlineAt, &i.HarvestLeaseOwner, &i.HarvestLeaseExpiresAt,
		); err != nil {
			return nil, err
		}
		items = append(items, i)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return items, nil
}

const lockHarvestClaim = `-- name: LockHarvestClaim :one
SELECT harvest_state, harvest_lease_owner, harvest_lease_expires_at, pending_settlement
FROM vela.agent_requests
WHERE id = $1
FOR UPDATE
`

type LockHarvestClaimRow struct {
	HarvestState          pgtype.Text
	HarvestLeaseOwner     pgtype.Text
	HarvestLeaseExpiresAt pgtype.Timestamptz
	PendingSettlement     []byte
}

func (q *Queries) LockHarvestClaim(ctx context.Context, id uuid.UUID) (LockHarvestClaimRow, error) {
	row := q.db.QueryRow(ctx, lockHarvestClaim, id)
	var i LockHarvestClaimRow
	err := row.Scan(&i.HarvestState, &i.HarvestLeaseOwner, &i.HarvestLeaseExpiresAt, &i.PendingSettlement)
	return i, err
}

const setRequestHarvest = `-- name: SetRequestHarvest :execrows
UPDATE vela.agent_requests
SET harvest_state = 'done',
    harvest = COALESCE($2::jsonb, harvest, '{}'::jsonb),
    pending_settlement = NULL,
    harvest_lease_owner = NULL,
    harvest_lease_expires_at = NULL
WHERE id = $1
`

type SetRequestHarvestParams struct {
	ID      uuid.UUID
	Harvest json.RawMessage
}

func (q *Queries) SetRequestHarvest(ctx context.Context, arg SetRequestHarvestParams) (int64, error) {
	result, err := q.db.Exec(ctx, setRequestHarvest, arg.ID, arg.Harvest)
	if err != nil {
		return 0, err
	}
	return result.RowsAffected(), nil
}

const setHarvestTimeoutDiagnostic = `-- name: SetHarvestTimeoutDiagnostic :execrows
UPDATE vela.agent_requests
SET last_error = CASE
        WHEN last_error IS NULL THEN 'request harvest timed out'
        ELSE last_error || '; request harvest timed out'
    END
WHERE id = $1
`

func (q *Queries) SetHarvestTimeoutDiagnostic(ctx context.Context, id uuid.UUID) (int64, error) {
	result, err := q.db.Exec(ctx, setHarvestTimeoutDiagnostic, id)
	if err != nil {
		return 0, err
	}
	return result.RowsAffected(), nil
}
