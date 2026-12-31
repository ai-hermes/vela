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
    harvest_claim_token = NULL,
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
    SELECT id, gen_random_uuid() AS claim_token
    FROM vela.agent_requests
    WHERE harvest_state = 'pending'
      AND status = 'admitted'
      AND NOT EXISTS (
          SELECT 1 FROM vela.aggregate_bindings b
          WHERE b.active_binding_id = agent_requests.binding_id AND b.state = 'config_switching'
            AND b.tenant_id = agent_requests.tenant_id AND b.agent_id = agent_requests.agent_id
            AND b.aggregate_id = agent_requests.aggregate_id
      )
      AND (harvest_lease_expires_at IS NULL OR harvest_lease_expires_at <= clock_timestamp())
    ORDER BY harvest_deadline_at, id
    FOR UPDATE SKIP LOCKED
    LIMIT $3
)
UPDATE vela.agent_requests r
SET harvest_lease_owner = $1,
    harvest_claim_token = due.claim_token,
    harvest_lease_expires_at = clock_timestamp()
        + GREATEST(COALESCE(r.harvest_deadline_at - clock_timestamp(), INTERVAL '0'), INTERVAL '0')
        + ($2::bigint * interval '1 microsecond')
FROM due
WHERE r.id = due.id
RETURNING r.id, r.tenant_id, r.agent_id, r.binding_id, r.aggregate_id, r.harness_id,
          r.request_id, r.actor_submission_id, r.status, r.pending_settlement,
          r.harvest_deadline_at, r.harvest_lease_owner, r.harvest_lease_expires_at,
          r.harvest_claim_token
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
	HarvestClaimToken     uuid.UUID
}

func (q *Queries) ClaimPendingHarvests(ctx context.Context, owner string, graceMicros int64, limit int32) ([]HarvestClaimRow, error) {
	rows, err := q.db.Query(ctx, claimPendingHarvests, owner, graceMicros, limit)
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
			&i.HarvestDeadlineAt, &i.HarvestLeaseOwner, &i.HarvestLeaseExpiresAt, &i.HarvestClaimToken,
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

const releaseHarvestClaim = `-- name: ReleaseHarvestClaim :execrows
UPDATE vela.agent_requests
SET harvest_lease_owner = NULL,
    harvest_lease_expires_at = NULL,
    harvest_claim_token = NULL
WHERE id = $1
  AND harvest_state = 'pending'
  AND harvest_lease_owner = $2
  AND harvest_lease_expires_at = $3
  AND harvest_claim_token = $4
`

type ReleaseHarvestClaimParams struct {
	ID                    uuid.UUID
	HarvestLeaseOwner     string
	HarvestLeaseExpiresAt pgtype.Timestamptz
	HarvestClaimToken     uuid.UUID
}

func (q *Queries) ReleaseHarvestClaim(ctx context.Context, arg ReleaseHarvestClaimParams) (int64, error) {
	result, err := q.db.Exec(ctx, releaseHarvestClaim, arg.ID, arg.HarvestLeaseOwner,
		arg.HarvestLeaseExpiresAt, arg.HarvestClaimToken)
	if err != nil {
		return 0, err
	}
	return result.RowsAffected(), nil
}

const lockHarvestClaim = `-- name: LockHarvestClaim :one
SELECT harvest_state, harvest_lease_owner, harvest_lease_expires_at,
       harvest_claim_token, pending_settlement
FROM vela.agent_requests
WHERE id = $1
FOR UPDATE
`

type LockHarvestClaimRow struct {
	HarvestState          pgtype.Text
	HarvestLeaseOwner     pgtype.Text
	HarvestLeaseExpiresAt pgtype.Timestamptz
	HarvestClaimToken     pgtype.UUID
	PendingSettlement     []byte
}

func (q *Queries) LockHarvestClaim(ctx context.Context, id uuid.UUID) (LockHarvestClaimRow, error) {
	row := q.db.QueryRow(ctx, lockHarvestClaim, id)
	var i LockHarvestClaimRow
	err := row.Scan(&i.HarvestState, &i.HarvestLeaseOwner, &i.HarvestLeaseExpiresAt,
		&i.HarvestClaimToken, &i.PendingSettlement)
	return i, err
}

const setRequestHarvest = `-- name: SetRequestHarvest :execrows
UPDATE vela.agent_requests
SET harvest_state = 'done',
    harvest = COALESCE($2::jsonb, harvest, '{}'::jsonb),
    pending_settlement = NULL,
    harvest_lease_owner = NULL,
    harvest_lease_expires_at = NULL,
    harvest_claim_token = NULL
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
