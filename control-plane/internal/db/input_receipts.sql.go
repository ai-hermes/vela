// Hand-maintained queries matching the sqlc style used by the other files in
// this package (sqlc is not run in this repository). Source: queries/input_receipts.sql.

package db

import (
	"context"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgtype"
)

type InputReceipt struct {
	ID                  uuid.UUID          `json:"id"`
	TenantID            string             `json:"tenant_id"`
	AgentID             uuid.UUID          `json:"agent_id"`
	RequestUUID         uuid.UUID          `json:"request_uuid"`
	WaitID              uuid.NullUUID      `json:"wait_id"`
	IdempotencyKey      string             `json:"idempotency_key"`
	RequestHash         string             `json:"request_hash"`
	Kind                string             `json:"kind"`
	Payload             []byte             `json:"payload"`
	State               string             `json:"state"`
	InputID             pgtype.Text        `json:"input_id"`
	CreatedSubmissionID pgtype.Int8        `json:"created_submission_id"`
	RejectionStatus     pgtype.Int4        `json:"rejection_status"`
	LastError           pgtype.Text        `json:"last_error"`
	DeliveryAttempts    int32              `json:"delivery_attempts"`
	NextAttemptAt       pgtype.Timestamptz `json:"next_attempt_at"`
	ClaimGen            int64              `json:"claim_gen"`
	LeaseOwner          pgtype.Text        `json:"lease_owner"`
	LeaseExpiresAt      pgtype.Timestamptz `json:"lease_expires_at"`
	CreatedAt           pgtype.Timestamptz `json:"created_at"`
	UpdatedAt           pgtype.Timestamptz `json:"updated_at"`
	AcceptedAt          pgtype.Timestamptz `json:"accepted_at"`
	RejectedAt          pgtype.Timestamptz `json:"rejected_at"`
}

func scanInputReceipt(row interface{ Scan(...any) error }) (InputReceipt, error) {
	var i InputReceipt
	err := row.Scan(
		&i.ID, &i.TenantID, &i.AgentID, &i.RequestUUID, &i.WaitID, &i.IdempotencyKey, &i.RequestHash,
		&i.Kind, &i.Payload, &i.State, &i.InputID, &i.CreatedSubmissionID, &i.RejectionStatus,
		&i.LastError, &i.DeliveryAttempts, &i.NextAttemptAt, &i.ClaimGen, &i.LeaseOwner,
		&i.LeaseExpiresAt, &i.CreatedAt, &i.UpdatedAt, &i.AcceptedAt, &i.RejectedAt,
	)
	return i, err
}

const inputReceiptColumns = `id, tenant_id, agent_id, request_uuid, wait_id, idempotency_key,
       request_hash, kind, payload, state, input_id, created_submission_id,
       rejection_status, last_error, delivery_attempts, next_attempt_at, claim_gen,
       lease_owner, lease_expires_at, created_at, updated_at, accepted_at, rejected_at`

const insertInputReceipt = `-- name: InsertInputReceipt :execrows
INSERT INTO vela.request_input_receipts
    (id, tenant_id, agent_id, request_uuid, wait_id, idempotency_key, request_hash, kind, payload, state)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
`

type InsertInputReceiptParams struct {
	ID             uuid.UUID     `json:"id"`
	TenantID       string        `json:"tenant_id"`
	AgentID        uuid.UUID     `json:"agent_id"`
	RequestUUID    uuid.UUID     `json:"request_uuid"`
	WaitID         uuid.NullUUID `json:"wait_id"`
	IdempotencyKey string        `json:"idempotency_key"`
	RequestHash    string        `json:"request_hash"`
	Kind           string        `json:"kind"`
	Payload        []byte        `json:"payload"`
	State          string        `json:"state"`
}

func (q *Queries) InsertInputReceipt(ctx context.Context, arg InsertInputReceiptParams) (int64, error) {
	result, err := q.db.Exec(ctx, insertInputReceipt,
		arg.ID, arg.TenantID, arg.AgentID, arg.RequestUUID, arg.WaitID, arg.IdempotencyKey,
		arg.RequestHash, arg.Kind, arg.Payload, arg.State,
	)
	if err != nil {
		return 0, err
	}
	return result.RowsAffected(), nil
}

const getInputReceiptByKey = `-- name: GetInputReceiptByKey :one
SELECT id, tenant_id, agent_id, request_uuid, wait_id, idempotency_key, request_hash, kind, payload,
       state, input_id, created_submission_id, rejection_status, last_error,
       delivery_attempts, next_attempt_at, claim_gen, lease_owner, lease_expires_at,
       created_at, updated_at, accepted_at, rejected_at
FROM vela.request_input_receipts
WHERE request_uuid = $1 AND idempotency_key = $2
`

type GetInputReceiptByKeyParams struct {
	RequestUUID    uuid.UUID `json:"request_uuid"`
	IdempotencyKey string    `json:"idempotency_key"`
}

func (q *Queries) GetInputReceiptByKey(ctx context.Context, arg GetInputReceiptByKeyParams) (InputReceipt, error) {
	row := q.db.QueryRow(ctx, getInputReceiptByKey, arg.RequestUUID, arg.IdempotencyKey)
	return scanInputReceipt(row)
}

const getInputReceiptByID = `-- name: GetInputReceiptByID :one
SELECT id, tenant_id, agent_id, request_uuid, wait_id, idempotency_key, request_hash, kind, payload,
       state, input_id, created_submission_id, rejection_status, last_error,
       delivery_attempts, next_attempt_at, claim_gen, lease_owner, lease_expires_at,
       created_at, updated_at, accepted_at, rejected_at
FROM vela.request_input_receipts
WHERE id = $1
`

func (q *Queries) GetInputReceiptByID(ctx context.Context, id uuid.UUID) (InputReceipt, error) {
	row := q.db.QueryRow(ctx, getInputReceiptByID, id)
	return scanInputReceipt(row)
}

const claimMessageInputByID = `-- name: ClaimMessageInputByID :one
UPDATE vela.request_input_receipts r
SET state = 'delivering',
    claim_gen = r.claim_gen + 1,
    lease_owner = $2,
    lease_expires_at = clock_timestamp() + ($3::bigint * interval '1 microsecond'),
    updated_at = clock_timestamp()
WHERE r.id = $1 AND r.wait_id IS NULL AND r.state = 'queued'
  AND NOT EXISTS (
    SELECT 1
    FROM vela.request_input_receipts e
    WHERE e.wait_id IS NULL
      AND e.request_uuid = r.request_uuid
      AND e.state IN ('queued', 'delivering')
      AND (e.created_at, e.id) < (r.created_at, r.id)
  )
RETURNING r.id, r.tenant_id, r.agent_id, r.request_uuid, r.wait_id, r.idempotency_key, r.request_hash, r.kind, r.payload,
          r.state, r.input_id, r.created_submission_id, r.rejection_status, r.last_error,
          r.delivery_attempts, r.next_attempt_at, r.claim_gen, r.lease_owner, r.lease_expires_at,
          r.created_at, r.updated_at, r.accepted_at, r.rejected_at
`

func (q *Queries) ClaimMessageInputByID(ctx context.Context, id uuid.UUID, owner string, leaseMicros int64) (InputReceipt, error) {
	row := q.db.QueryRow(ctx, claimMessageInputByID, id, owner, leaseMicros)
	return scanInputReceipt(row)
}

const claimDueMessageInputs = `-- name: ClaimDueMessageInputs :many
WITH due AS (
    SELECT r.id
    FROM vela.request_input_receipts r
    WHERE r.wait_id IS NULL
      AND (
        (r.state = 'queued'
          AND (r.next_attempt_at IS NULL OR r.next_attempt_at <= clock_timestamp())
          AND EXISTS (
            SELECT 1 FROM vela.agent_requests req
            WHERE req.id = r.request_uuid
              AND req.status = 'admitted'
              AND req.actor_submission_id IS NOT NULL
          ))
        OR
        (r.state = 'delivering'
          AND (r.lease_expires_at IS NULL OR r.lease_expires_at <= clock_timestamp()))
      )
      AND NOT EXISTS (
        SELECT 1
        FROM vela.request_input_receipts e
        WHERE e.wait_id IS NULL
          AND e.request_uuid = r.request_uuid
          AND e.state IN ('queued', 'delivering')
          AND (e.created_at, e.id) < (r.created_at, r.id)
      )
    ORDER BY r.created_at, r.id
    FOR UPDATE SKIP LOCKED
    LIMIT $2
)
UPDATE vela.request_input_receipts r
SET state = 'delivering',
    delivery_attempts = r.delivery_attempts + CASE WHEN r.state = 'delivering' THEN 1 ELSE 0 END,
    claim_gen = r.claim_gen + 1,
    lease_owner = $1,
    lease_expires_at = clock_timestamp() + ($3::bigint * interval '1 microsecond'),
    updated_at = clock_timestamp()
FROM due
WHERE r.id = due.id
RETURNING r.id, r.tenant_id, r.agent_id, r.request_uuid, r.wait_id, r.idempotency_key, r.request_hash, r.kind, r.payload,
          r.state, r.input_id, r.created_submission_id, r.rejection_status, r.last_error,
          r.delivery_attempts, r.next_attempt_at, r.claim_gen, r.lease_owner, r.lease_expires_at,
          r.created_at, r.updated_at, r.accepted_at, r.rejected_at
`

func (q *Queries) ClaimDueMessageInputs(ctx context.Context, owner string, leaseMicros int64, limit int32) ([]InputReceipt, error) {
	rows, err := q.db.Query(ctx, claimDueMessageInputs, owner, limit, leaseMicros)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	items := []InputReceipt{}
	for rows.Next() {
		item, err := scanInputReceipt(rows)
		if err != nil {
			return nil, err
		}
		items = append(items, item)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return items, nil
}

const acceptMessageInput = `-- name: AcceptMessageInput :execrows
UPDATE vela.request_input_receipts
SET state = 'accepted',
    input_id = $2,
    created_submission_id = $3,
    accepted_at = COALESCE(accepted_at, clock_timestamp()),
    rejection_status = NULL,
    rejected_at = NULL,
    lease_owner = NULL,
    lease_expires_at = NULL,
    last_error = NULL,
    updated_at = clock_timestamp()
WHERE id = $1 AND wait_id IS NULL AND state <> 'accepted'
`

type AcceptMessageInputParams struct {
	ID                  uuid.UUID   `json:"id"`
	ClaimGen            int64       `json:"claim_gen"`
	InputID             pgtype.Text `json:"input_id"`
	CreatedSubmissionID pgtype.Int8 `json:"created_submission_id"`
}

func (q *Queries) AcceptMessageInput(ctx context.Context, arg AcceptMessageInputParams) (int64, error) {
	result, err := q.db.Exec(ctx, acceptMessageInput, arg.ID, arg.InputID, arg.CreatedSubmissionID)
	if err != nil {
		return 0, err
	}
	return result.RowsAffected(), nil
}

const rejectMessageInput = `-- name: RejectMessageInput :execrows
UPDATE vela.request_input_receipts
SET state = 'rejected',
    rejection_status = $3,
    last_error = $4,
    rejected_at = clock_timestamp(),
    lease_owner = NULL,
    lease_expires_at = NULL,
    updated_at = clock_timestamp()
WHERE id = $1 AND wait_id IS NULL AND claim_gen = $2 AND state = 'delivering'
`

type RejectMessageInputParams struct {
	ID              uuid.UUID   `json:"id"`
	ClaimGen        int64       `json:"claim_gen"`
	RejectionStatus int32       `json:"rejection_status"`
	LastError       pgtype.Text `json:"last_error"`
}

func (q *Queries) RejectMessageInput(ctx context.Context, arg RejectMessageInputParams) (int64, error) {
	result, err := q.db.Exec(ctx, rejectMessageInput, arg.ID, arg.ClaimGen, arg.RejectionStatus, arg.LastError)
	if err != nil {
		return 0, err
	}
	return result.RowsAffected(), nil
}

const retryMessageInput = `-- name: RetryMessageInput :execrows
UPDATE vela.request_input_receipts
SET state = 'queued',
    delivery_attempts = delivery_attempts + 1,
    next_attempt_at = $3,
    last_error = $4,
    lease_owner = NULL,
    lease_expires_at = NULL,
    updated_at = clock_timestamp()
WHERE id = $1 AND wait_id IS NULL AND claim_gen = $2 AND state = 'delivering'
`

type RetryMessageInputParams struct {
	ID            uuid.UUID          `json:"id"`
	ClaimGen      int64              `json:"claim_gen"`
	NextAttemptAt pgtype.Timestamptz `json:"next_attempt_at"`
	LastError     pgtype.Text        `json:"last_error"`
}

func (q *Queries) RetryMessageInput(ctx context.Context, arg RetryMessageInputParams) (int64, error) {
	result, err := q.db.Exec(ctx, retryMessageInput, arg.ID, arg.ClaimGen, arg.NextAttemptAt, arg.LastError)
	if err != nil {
		return 0, err
	}
	return result.RowsAffected(), nil
}

const deferMessageInput = `-- name: DeferMessageInput :execrows
UPDATE vela.request_input_receipts
SET state = 'queued',
    next_attempt_at = $3,
    last_error = $4,
    lease_owner = NULL,
    lease_expires_at = NULL,
    updated_at = clock_timestamp()
WHERE id = $1 AND wait_id IS NULL AND claim_gen = $2 AND state = 'delivering'
`

type DeferMessageInputParams struct {
	ID            uuid.UUID          `json:"id"`
	ClaimGen      int64              `json:"claim_gen"`
	NextAttemptAt pgtype.Timestamptz `json:"next_attempt_at"`
	LastError     pgtype.Text        `json:"last_error"`
}

func (q *Queries) DeferMessageInput(ctx context.Context, arg DeferMessageInputParams) (int64, error) {
	result, err := q.db.Exec(ctx, deferMessageInput, arg.ID, arg.ClaimGen, arg.NextAttemptAt, arg.LastError)
	if err != nil {
		return 0, err
	}
	return result.RowsAffected(), nil
}

const rejectRequestMessageInputs = `-- name: RejectRequestMessageInputs :execrows
UPDATE vela.request_input_receipts
SET state = 'rejected',
    rejection_status = 409,
    last_error = 'message input cannot target a terminal submission',
    rejected_at = clock_timestamp(),
    lease_owner = NULL,
    lease_expires_at = NULL,
    updated_at = clock_timestamp()
WHERE request_uuid = $1 AND wait_id IS NULL AND state = 'queued'
`

func (q *Queries) RejectRequestMessageInputs(ctx context.Context, requestUuid uuid.UUID) (int64, error) {
	result, err := q.db.Exec(ctx, rejectRequestMessageInputs, requestUuid)
	if err != nil {
		return 0, err
	}
	return result.RowsAffected(), nil
}

const rejectRequestWaitReceipts = `-- name: RejectRequestWaitReceipts :execrows
UPDATE vela.request_input_receipts
SET state = 'rejected',
    rejection_status = 409,
    last_error = 'input already resolved',
    rejected_at = clock_timestamp(),
    lease_owner = NULL,
    lease_expires_at = NULL,
    updated_at = clock_timestamp()
WHERE request_uuid = $1 AND wait_id IS NOT NULL AND state IN ('queued', 'delivering')
`

func (q *Queries) RejectRequestWaitReceipts(ctx context.Context, requestUuid uuid.UUID) (int64, error) {
	result, err := q.db.Exec(ctx, rejectRequestWaitReceipts, requestUuid)
	if err != nil {
		return 0, err
	}
	return result.RowsAffected(), nil
}

const acceptWaitReceipt = `-- name: AcceptWaitReceipt :execrows
UPDATE vela.request_input_receipts r
SET state = 'accepted',
    rejection_status = NULL,
    last_error = NULL,
    rejected_at = NULL,
    accepted_at = COALESCE(r.accepted_at, clock_timestamp()),
    lease_owner = NULL,
    lease_expires_at = NULL,
    updated_at = clock_timestamp()
FROM vela.request_waits w
WHERE w.id = $1
  AND r.wait_id = w.id
  AND r.request_uuid = w.request_uuid
  AND (w.resolution_key IS NULL OR r.idempotency_key = w.resolution_key)
  AND r.state <> 'accepted'
`

func (q *Queries) AcceptWaitReceipt(ctx context.Context, waitId uuid.UUID) (int64, error) {
	result, err := q.db.Exec(ctx, acceptWaitReceipt, waitId)
	if err != nil {
		return 0, err
	}
	return result.RowsAffected(), nil
}

const rejectWaitReceipt = `-- name: RejectWaitReceipt :execrows
UPDATE vela.request_input_receipts r
SET state = 'rejected',
    rejection_status = $2,
    last_error = $3,
    rejected_at = clock_timestamp(),
    lease_owner = NULL,
    lease_expires_at = NULL,
    updated_at = clock_timestamp()
FROM vela.request_waits w
WHERE w.id = $1
  AND w.resolution_key IS NOT NULL
  AND r.wait_id = w.id
  AND r.request_uuid = w.request_uuid
  AND r.idempotency_key = w.resolution_key
  AND r.state IN ('queued', 'delivering')
`

type RejectWaitReceiptParams struct {
	WaitID          uuid.UUID   `json:"wait_id"`
	RejectionStatus int32       `json:"rejection_status"`
	LastError       pgtype.Text `json:"last_error"`
}

func (q *Queries) RejectWaitReceipt(ctx context.Context, arg RejectWaitReceiptParams) (int64, error) {
	result, err := q.db.Exec(ctx, rejectWaitReceipt, arg.WaitID, arg.RejectionStatus, arg.LastError)
	if err != nil {
		return 0, err
	}
	return result.RowsAffected(), nil
}

const retryWaitReceipt = `-- name: RetryWaitReceipt :execrows
UPDATE vela.request_input_receipts r
SET state = 'queued',
    lease_owner = NULL,
    lease_expires_at = NULL,
    updated_at = clock_timestamp()
FROM vela.request_waits w
WHERE w.id = $1
  AND w.resolution_key IS NOT NULL
  AND r.wait_id = w.id
  AND r.request_uuid = w.request_uuid
  AND r.idempotency_key = w.resolution_key
  AND r.state IN ('queued', 'delivering')
`

func (q *Queries) RetryWaitReceipt(ctx context.Context, waitId uuid.UUID) (int64, error) {
	result, err := q.db.Exec(ctx, retryWaitReceipt, waitId)
	if err != nil {
		return 0, err
	}
	return result.RowsAffected(), nil
}
