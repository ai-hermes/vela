// Hand-maintained queries matching the sqlc style used by the other files in
// this package (sqlc is not run in this repository). Source: queries/waits.sql.

package db

import (
	"context"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgtype"
)

const getRequestForWaitUpdate = `-- name: GetRequestForWaitUpdate :one
SELECT id, tenant_id, agent_id, status, actor_submission_id, runtime_state, runtime_observed_at,
       cancel_requested_at, cancel_reason, cancel_attempts, cancel_claim_gen, cancel_accepted_at,
       parent_request_id, root_request_id, parent_wait_id, last_error, budget_tokens, budget_deadline_at
FROM vela.agent_requests
WHERE id = $1
FOR UPDATE
`

type GetRequestForWaitUpdateRow struct {
	ID                uuid.UUID          `json:"id"`
	TenantID          string             `json:"tenant_id"`
	AgentID           uuid.UUID          `json:"agent_id"`
	Status            string             `json:"status"`
	ActorSubmissionID pgtype.Int8        `json:"actor_submission_id"`
	RuntimeState      pgtype.Text        `json:"runtime_state"`
	RuntimeObservedAt pgtype.Timestamptz `json:"runtime_observed_at"`
	CancelRequestedAt pgtype.Timestamptz `json:"cancel_requested_at"`
	CancelReason      pgtype.Text        `json:"cancel_reason"`
	CancelAttempts    int32              `json:"cancel_attempts"`
	CancelClaimGen    int64              `json:"cancel_claim_gen"`
	CancelAcceptedAt  pgtype.Timestamptz `json:"cancel_accepted_at"`
	ParentRequestID   uuid.NullUUID      `json:"parent_request_id"`
	RootRequestID     uuid.NullUUID      `json:"root_request_id"`
	ParentWaitID      uuid.NullUUID      `json:"parent_wait_id"`
	LastError         pgtype.Text        `json:"last_error"`
	BudgetTokens      pgtype.Int8        `json:"budget_tokens"`
	BudgetDeadlineAt  pgtype.Timestamptz `json:"budget_deadline_at"`
}

func (q *Queries) GetRequestForWaitUpdate(ctx context.Context, id uuid.UUID) (GetRequestForWaitUpdateRow, error) {
	row := q.db.QueryRow(ctx, getRequestForWaitUpdate, id)
	var i GetRequestForWaitUpdateRow
	err := row.Scan(
		&i.ID,
		&i.TenantID,
		&i.AgentID,
		&i.Status,
		&i.ActorSubmissionID,
		&i.RuntimeState,
		&i.RuntimeObservedAt,
		&i.CancelRequestedAt,
		&i.CancelReason,
		&i.CancelAttempts,
		&i.CancelClaimGen,
		&i.CancelAcceptedAt,
		&i.ParentRequestID,
		&i.RootRequestID,
		&i.ParentWaitID,
		&i.LastError,
		&i.BudgetTokens,
		&i.BudgetDeadlineAt,
	)
	return i, err
}

const openSubmissionWait = `-- name: OpenSubmissionWait :one
INSERT INTO vela.request_waits
    (tenant_id, agent_id, subject_type, request_uuid, submission_id, pending_id,
     kind, name, call_id, display, state, deadline_at)
SELECT $1, $2, 'submission_input', $3, $4, $5, $6, $7, $8, $9, 'open', $10
WHERE NOT EXISTS (SELECT FROM vela.request_waits
    WHERE request_uuid = $3 AND pending_id = $5 AND subject_type = 'submission_input' AND state = 'void')
ON CONFLICT (request_uuid, pending_id) WHERE subject_type = 'submission_input' AND state <> 'void' DO NOTHING
RETURNING id
`

type OpenSubmissionWaitParams struct {
	TenantID     string             `json:"tenant_id"`
	AgentID      uuid.UUID          `json:"agent_id"`
	RequestUUID  uuid.UUID          `json:"request_uuid"`
	SubmissionID int64              `json:"submission_id"`
	PendingID    string             `json:"pending_id"`
	Kind         string             `json:"kind"`
	Name         pgtype.Text        `json:"name"`
	CallID       pgtype.Text        `json:"call_id"`
	Display      []byte             `json:"display"`
	DeadlineAt   pgtype.Timestamptz `json:"deadline_at"`
}

func (q *Queries) OpenSubmissionWait(ctx context.Context, arg OpenSubmissionWaitParams) (uuid.UUID, error) {
	row := q.db.QueryRow(ctx, openSubmissionWait,
		arg.TenantID,
		arg.AgentID,
		arg.RequestUUID,
		arg.SubmissionID,
		arg.PendingID,
		arg.Kind,
		arg.Name,
		arg.CallID,
		arg.Display,
		arg.DeadlineAt,
	)
	var id uuid.UUID
	err := row.Scan(&id)
	return id, err
}

const voidMissingSubmissionWaits = `-- name: VoidMissingSubmissionWaits :execrows
UPDATE vela.request_waits
SET state = 'void',
    resolution_source = 'runtime',
    resolution = NULL,
    display = CASE WHEN display IS NULL THEN NULL ELSE display - 'arguments' END,
    last_rejection = NULL,
    last_rejection_status = NULL,
    cleared_at = COALESCE(cleared_at, clock_timestamp()),
    updated_at = clock_timestamp()
WHERE request_uuid = $1 AND subject_type = 'submission_input'
  AND state = 'open'
  AND (pending_id IS NULL OR NOT (pending_id = ANY($2::text[])))
  AND created_at < $3::timestamptz
`

type VoidMissingSubmissionWaitsParams struct {
	RequestUUID uuid.UUID          `json:"request_uuid"`
	PendingIDs  []string           `json:"pending_ids"`
	IssuedAt    pgtype.Timestamptz `json:"issued_at"`
}

func (q *Queries) VoidMissingSubmissionWaits(ctx context.Context, arg VoidMissingSubmissionWaitsParams) (int64, error) {
	result, err := q.db.Exec(ctx, voidMissingSubmissionWaits, arg.RequestUUID, arg.PendingIDs, arg.IssuedAt)
	if err != nil {
		return 0, err
	}
	return result.RowsAffected(), nil
}

const clearMissingSubmissionWaits = `-- name: ClearMissingSubmissionWaits :execrows
UPDATE vela.request_waits
SET resolution = NULL,
    display = CASE WHEN display IS NULL THEN NULL ELSE display - 'arguments' END,
    last_rejection = NULL,
    last_rejection_status = NULL,
    cleared_at = COALESCE(cleared_at, clock_timestamp()),
    updated_at = clock_timestamp()
WHERE request_uuid = $1 AND subject_type = 'submission_input'
  AND state IN ('accepted', 'void')
  AND cleared_at IS NULL
  AND (pending_id IS NULL OR NOT (pending_id = ANY($2::text[])))
  AND created_at < $3::timestamptz
`

type ClearMissingSubmissionWaitsParams struct {
	RequestUUID uuid.UUID          `json:"request_uuid"`
	PendingIDs  []string           `json:"pending_ids"`
	IssuedAt    pgtype.Timestamptz `json:"issued_at"`
}

func (q *Queries) ClearMissingSubmissionWaits(ctx context.Context, arg ClearMissingSubmissionWaitsParams) (int64, error) {
	result, err := q.db.Exec(ctx, clearMissingSubmissionWaits, arg.RequestUUID, arg.PendingIDs, arg.IssuedAt)
	if err != nil {
		return 0, err
	}
	return result.RowsAffected(), nil
}

const updateRequestObservation = `-- name: UpdateRequestObservation :execrows
UPDATE vela.agent_requests
SET runtime_state = $2,
    runtime_observed_at = $3,
    updated_at = CASE WHEN $4::boolean THEN clock_timestamp() ELSE updated_at END
WHERE id = $1 AND status = 'admitted'
`

type UpdateRequestObservationParams struct {
	ID           uuid.UUID          `json:"id"`
	RuntimeState pgtype.Text        `json:"runtime_state"`
	IssuedAt     pgtype.Timestamptz `json:"issued_at"`
	Touch        bool               `json:"touch"`
}

func (q *Queries) UpdateRequestObservation(ctx context.Context, arg UpdateRequestObservationParams) (int64, error) {
	result, err := q.db.Exec(ctx, updateRequestObservation,
		arg.ID,
		arg.RuntimeState,
		arg.IssuedAt,
		arg.Touch,
	)
	if err != nil {
		return 0, err
	}
	return result.RowsAffected(), nil
}

const acceptWait = `-- name: AcceptWait :one
UPDATE vela.request_waits
SET state = 'accepted',
    accepted_at = clock_timestamp(),
    lease_owner = NULL,
    lease_expires_at = NULL,
    last_error = NULL,
    last_rejection = NULL,
    last_rejection_status = NULL,
    updated_at = clock_timestamp()
WHERE id = $1 AND claim_gen = $2 AND state = 'delivering'
RETURNING request_uuid
`

type AcceptWaitParams struct {
	ID       uuid.UUID `json:"id"`
	ClaimGen int64     `json:"claim_gen"`
}

func (q *Queries) AcceptWait(ctx context.Context, arg AcceptWaitParams) (uuid.NullUUID, error) {
	row := q.db.QueryRow(ctx, acceptWait, arg.ID, arg.ClaimGen)
	var requestUuid uuid.NullUUID
	err := row.Scan(&requestUuid)
	return requestUuid, err
}

const markRequestAccepted = `-- name: MarkRequestAccepted :execrows
UPDATE vela.agent_requests
SET runtime_state = NULL,
    runtime_observed_at = clock_timestamp(),
    updated_at = clock_timestamp()
WHERE id = $1 AND status = 'admitted'
`

func (q *Queries) MarkRequestAccepted(ctx context.Context, id uuid.UUID) (int64, error) {
	result, err := q.db.Exec(ctx, markRequestAccepted, id)
	if err != nil {
		return 0, err
	}
	return result.RowsAffected(), nil
}

const resolveWait = `-- name: ResolveWait :execrows
UPDATE vela.request_waits
SET state = 'resolved',
    resolution_kind = $3,
    resolution_source = $4,
    resolution = $5,
    resolution_key = $6,
    resolution_hash = $7,
    resolved_by = $8,
    last_rejection = NULL,
    last_rejection_status = NULL,
    resolved_at = clock_timestamp(),
    updated_at = clock_timestamp(),
    next_attempt_at = clock_timestamp()
WHERE id = $1 AND request_uuid = $2 AND state = 'open'
`

type ResolveWaitParams struct {
	ID               uuid.UUID   `json:"id"`
	RequestUUID      uuid.UUID   `json:"request_uuid"`
	ResolutionKind   string      `json:"resolution_kind"`
	ResolutionSource string      `json:"resolution_source"`
	Resolution       []byte      `json:"resolution"`
	ResolutionKey    pgtype.Text `json:"resolution_key"`
	ResolutionHash   pgtype.Text `json:"resolution_hash"`
	ResolvedBy       pgtype.Text `json:"resolved_by"`
}

func (q *Queries) ResolveWait(ctx context.Context, arg ResolveWaitParams) (int64, error) {
	result, err := q.db.Exec(ctx, resolveWait,
		arg.ID,
		arg.RequestUUID,
		arg.ResolutionKind,
		arg.ResolutionSource,
		arg.Resolution,
		arg.ResolutionKey,
		arg.ResolutionHash,
		arg.ResolvedBy,
	)
	if err != nil {
		return 0, err
	}
	return result.RowsAffected(), nil
}

const voidWait = `-- name: VoidWait :execrows
UPDATE vela.request_waits
SET state = 'void',
    resolution_source = $2,
    resolution = NULL,
    display = CASE WHEN display IS NULL THEN NULL ELSE display - 'arguments' END,
    last_rejection = NULL,
    last_rejection_status = NULL,
    cleared_at = COALESCE(cleared_at, clock_timestamp()),
    updated_at = clock_timestamp()
WHERE id = $1 AND state IN ('open', 'resolved', 'delivering')
`

type VoidWaitParams struct {
	ID               uuid.UUID `json:"id"`
	ResolutionSource string    `json:"resolution_source"`
}

func (q *Queries) VoidWait(ctx context.Context, arg VoidWaitParams) (int64, error) {
	result, err := q.db.Exec(ctx, voidWait, arg.ID, arg.ResolutionSource)
	if err != nil {
		return 0, err
	}
	return result.RowsAffected(), nil
}

const cleanupWait = `-- name: CleanupWait :execrows
UPDATE vela.request_waits
SET state = CASE WHEN state IN ('open', 'resolved', 'delivering') THEN 'void' ELSE state END,
    resolution = NULL,
    display = CASE WHEN display IS NULL THEN NULL ELSE display - 'arguments' END,
    last_rejection = NULL,
    last_rejection_status = NULL,
    cleared_at = COALESCE(cleared_at, clock_timestamp()),
    updated_at = clock_timestamp()
WHERE id = $1 AND cleared_at IS NULL
`

func (q *Queries) CleanupWait(ctx context.Context, id uuid.UUID) (int64, error) {
	result, err := q.db.Exec(ctx, cleanupWait, id)
	if err != nil {
		return 0, err
	}
	return result.RowsAffected(), nil
}

const getWait = `-- name: GetWait :one
SELECT id, tenant_id, agent_id, subject_type, request_uuid, subject_ref, submission_id,
       pending_id, kind, name, call_id, display, route, state, deadline_at,
       resolution_kind, resolution_source, resolution, resolution_key, resolution_hash,
       resolved_by, child_request_id, delivery_attempts, next_attempt_at, claim_gen,
       lease_owner, lease_expires_at, last_error, last_rejection, last_rejection_status, created_at, updated_at, resolved_at,
       accepted_at, cleared_at
FROM vela.request_waits
WHERE id = $1
`

func (q *Queries) GetWait(ctx context.Context, id uuid.UUID) (VelaRequestWait, error) {
	row := q.db.QueryRow(ctx, getWait, id)
	var i VelaRequestWait
	err := row.Scan(
		&i.ID,
		&i.TenantID,
		&i.AgentID,
		&i.SubjectType,
		&i.RequestUUID,
		&i.SubjectRef,
		&i.SubmissionID,
		&i.PendingID,
		&i.Kind,
		&i.Name,
		&i.CallID,
		&i.Display,
		&i.Route,
		&i.State,
		&i.DeadlineAt,
		&i.ResolutionKind,
		&i.ResolutionSource,
		&i.Resolution,
		&i.ResolutionKey,
		&i.ResolutionHash,
		&i.ResolvedBy,
		&i.ChildRequestID,
		&i.DeliveryAttempts,
		&i.NextAttemptAt,
		&i.ClaimGen,
		&i.LeaseOwner,
		&i.LeaseExpiresAt,
		&i.LastError,
		&i.LastRejection,
		&i.LastRejectionStatus,
		&i.CreatedAt,
		&i.UpdatedAt,
		&i.ResolvedAt,
		&i.AcceptedAt,
		&i.ClearedAt,
	)
	return i, err
}

const getWaitReceipt = `-- name: GetWaitReceipt :one
SELECT id, tenant_id, agent_id, subject_type, request_uuid, subject_ref, submission_id,
       pending_id, kind, name, call_id, display, route, state, deadline_at,
       resolution_kind, resolution_source, resolution, resolution_key, resolution_hash,
       resolved_by, child_request_id, delivery_attempts, next_attempt_at, claim_gen,
       lease_owner, lease_expires_at, last_error, last_rejection, last_rejection_status, created_at, updated_at, resolved_at,
       accepted_at, cleared_at
FROM vela.request_waits
WHERE request_uuid = $1 AND resolution_key = $2
`

type GetWaitReceiptParams struct {
	RequestUUID   uuid.UUID   `json:"request_uuid"`
	ResolutionKey pgtype.Text `json:"resolution_key"`
}

func (q *Queries) GetWaitReceipt(ctx context.Context, arg GetWaitReceiptParams) (VelaRequestWait, error) {
	row := q.db.QueryRow(ctx, getWaitReceipt, arg.RequestUUID, arg.ResolutionKey)
	var i VelaRequestWait
	err := row.Scan(
		&i.ID,
		&i.TenantID,
		&i.AgentID,
		&i.SubjectType,
		&i.RequestUUID,
		&i.SubjectRef,
		&i.SubmissionID,
		&i.PendingID,
		&i.Kind,
		&i.Name,
		&i.CallID,
		&i.Display,
		&i.Route,
		&i.State,
		&i.DeadlineAt,
		&i.ResolutionKind,
		&i.ResolutionSource,
		&i.Resolution,
		&i.ResolutionKey,
		&i.ResolutionHash,
		&i.ResolvedBy,
		&i.ChildRequestID,
		&i.DeliveryAttempts,
		&i.NextAttemptAt,
		&i.ClaimGen,
		&i.LeaseOwner,
		&i.LeaseExpiresAt,
		&i.LastError,
		&i.LastRejection,
		&i.LastRejectionStatus,
		&i.CreatedAt,
		&i.UpdatedAt,
		&i.ResolvedAt,
		&i.AcceptedAt,
		&i.ClearedAt,
	)
	return i, err
}

const settleRequest = `-- name: SettleRequest :execrows
UPDATE vela.agent_requests
SET status = $2,
    result = $3,
    last_error = $4,
    dispatch_next_attempt_at = NULL,
    cancel_next_attempt_at = NULL,
    updated_at = clock_timestamp()
WHERE id = $1 AND status IN ('queued', 'admitted')
`

type SettleRequestParams struct {
	ID        uuid.UUID   `json:"id"`
	Status    string      `json:"status"`
	Result    []byte      `json:"result"`
	LastError pgtype.Text `json:"last_error"`
}

func (q *Queries) SettleRequest(ctx context.Context, arg SettleRequestParams) (int64, error) {
	result, err := q.db.Exec(ctx, settleRequest,
		arg.ID,
		arg.Status,
		arg.Result,
		arg.LastError,
	)
	if err != nil {
		return 0, err
	}
	return result.RowsAffected(), nil
}

const voidRequestWaits = `-- name: VoidRequestWaits :execrows
UPDATE vela.request_waits
SET state = CASE WHEN state IN ('open', 'resolved', 'delivering') THEN 'void' ELSE state END,
    resolution = NULL,
    display = CASE WHEN display IS NULL THEN NULL ELSE display - 'arguments' END,
    last_rejection = NULL,
    last_rejection_status = NULL,
    cleared_at = COALESCE(cleared_at, clock_timestamp()),
    updated_at = clock_timestamp()
WHERE request_uuid = $1 AND cleared_at IS NULL
`

func (q *Queries) VoidRequestWaits(ctx context.Context, requestUuid uuid.UUID) (int64, error) {
	result, err := q.db.Exec(ctx, voidRequestWaits, requestUuid)
	if err != nil {
		return 0, err
	}
	return result.RowsAffected(), nil
}

const listBindingInFlightRequestIDs = `-- name: ListBindingInFlightRequestIDs :many
SELECT id
FROM vela.agent_requests
WHERE binding_id = $1 AND status IN ('queued', 'admitted')
ORDER BY COALESCE(root_request_id, id), id
FOR UPDATE
`

func (q *Queries) ListBindingInFlightRequestIDs(ctx context.Context, bindingID uuid.UUID) ([]uuid.UUID, error) {
	rows, err := q.db.Query(ctx, listBindingInFlightRequestIDs, bindingID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	items := []uuid.UUID{}
	for rows.Next() {
		var id uuid.UUID
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		items = append(items, id)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return items, nil
}

const resolveParentWait = `-- name: ResolveParentWait :execrows
UPDATE vela.request_waits
SET state = 'resolved',
    resolution_kind = $2,
    resolution_source = 'subagent',
    resolution = $3,
    resolved_by = $4,
    last_rejection = NULL,
    last_rejection_status = NULL,
    resolved_at = clock_timestamp(),
    updated_at = clock_timestamp(),
    next_attempt_at = clock_timestamp()
WHERE id = $1 AND state = 'open'
`

type ResolveParentWaitParams struct {
	ID             uuid.UUID   `json:"id"`
	ResolutionKind string      `json:"resolution_kind"`
	Resolution     []byte      `json:"resolution"`
	ResolvedBy     pgtype.Text `json:"resolved_by"`
}

func (q *Queries) ResolveParentWait(ctx context.Context, arg ResolveParentWaitParams) (int64, error) {
	result, err := q.db.Exec(ctx, resolveParentWait,
		arg.ID,
		arg.ResolutionKind,
		arg.Resolution,
		arg.ResolvedBy,
	)
	if err != nil {
		return 0, err
	}
	return result.RowsAffected(), nil
}

const cancelChildRequests = `-- name: CancelChildRequests :execrows
UPDATE vela.agent_requests
SET cancel_requested_at = clock_timestamp(),
    cancel_reason = $2,
    updated_at = clock_timestamp()
WHERE (parent_request_id = $1
       OR parent_wait_id IN (SELECT id FROM vela.request_waits WHERE request_uuid = $1))
  AND status IN ('queued', 'admitted')
  AND cancel_requested_at IS NULL
`

type CancelChildRequestsParams struct {
	ParentRequestID uuid.UUID   `json:"parent_request_id"`
	CancelReason    pgtype.Text `json:"cancel_reason"`
}

func (q *Queries) CancelChildRequests(ctx context.Context, arg CancelChildRequestsParams) (int64, error) {
	result, err := q.db.Exec(ctx, cancelChildRequests, arg.ParentRequestID, arg.CancelReason)
	if err != nil {
		return 0, err
	}
	return result.RowsAffected(), nil
}

const cancelRequestByID = `-- name: CancelRequestByID :execrows
UPDATE vela.agent_requests
SET cancel_requested_at = clock_timestamp(),
    cancel_reason = $2,
    updated_at = clock_timestamp()
WHERE id = $1
  AND status IN ('queued', 'admitted')
  AND cancel_requested_at IS NULL
`

type CancelRequestByIDParams struct {
	ID           uuid.UUID   `json:"id"`
	CancelReason pgtype.Text `json:"cancel_reason"`
}

func (q *Queries) CancelRequestByID(ctx context.Context, arg CancelRequestByIDParams) (int64, error) {
	result, err := q.db.Exec(ctx, cancelRequestByID, arg.ID, arg.CancelReason)
	if err != nil {
		return 0, err
	}
	return result.RowsAffected(), nil
}

const touchRequestUpdatedAt = `-- name: TouchRequestUpdatedAt :execrows
UPDATE vela.agent_requests
SET updated_at = clock_timestamp()
WHERE id = $1
`

func (q *Queries) TouchRequestUpdatedAt(ctx context.Context, id uuid.UUID) (int64, error) {
	result, err := q.db.Exec(ctx, touchRequestUpdatedAt, id)
	if err != nil {
		return 0, err
	}
	return result.RowsAffected(), nil
}

const getSubmissionWaitByPending = `-- name: GetSubmissionWaitByPending :one
SELECT id, tenant_id, agent_id, subject_type, request_uuid, subject_ref, submission_id,
       pending_id, kind, name, call_id, display, route, state, deadline_at,
       resolution_kind, resolution_source, resolution, resolution_key, resolution_hash,
       resolved_by, child_request_id, delivery_attempts, next_attempt_at, claim_gen,
       lease_owner, lease_expires_at, last_error, last_rejection, last_rejection_status,
       created_at, updated_at, resolved_at, accepted_at, cleared_at
FROM vela.request_waits
WHERE tenant_id = $1 AND request_uuid = $2 AND pending_id = $3
  AND subject_type = 'submission_input'
ORDER BY (state <> 'void') DESC, created_at DESC, id DESC
LIMIT 1
FOR UPDATE
`

type GetSubmissionWaitByPendingParams struct {
	TenantID    string      `json:"tenant_id"`
	RequestUUID uuid.UUID   `json:"request_uuid"`
	PendingID   pgtype.Text `json:"pending_id"`
}

func (q *Queries) GetSubmissionWaitByPending(ctx context.Context, arg GetSubmissionWaitByPendingParams) (VelaRequestWait, error) {
	row := q.db.QueryRow(ctx, getSubmissionWaitByPending, arg.TenantID, arg.RequestUUID, arg.PendingID)
	var i VelaRequestWait
	err := row.Scan(
		&i.ID,
		&i.TenantID,
		&i.AgentID,
		&i.SubjectType,
		&i.RequestUUID,
		&i.SubjectRef,
		&i.SubmissionID,
		&i.PendingID,
		&i.Kind,
		&i.Name,
		&i.CallID,
		&i.Display,
		&i.Route,
		&i.State,
		&i.DeadlineAt,
		&i.ResolutionKind,
		&i.ResolutionSource,
		&i.Resolution,
		&i.ResolutionKey,
		&i.ResolutionHash,
		&i.ResolvedBy,
		&i.ChildRequestID,
		&i.DeliveryAttempts,
		&i.NextAttemptAt,
		&i.ClaimGen,
		&i.LeaseOwner,
		&i.LeaseExpiresAt,
		&i.LastError,
		&i.LastRejection,
		&i.LastRejectionStatus,
		&i.CreatedAt,
		&i.UpdatedAt,
		&i.ResolvedAt,
		&i.AcceptedAt,
		&i.ClearedAt,
	)
	return i, err
}

const lookupSubmissionWaitByPending = `-- name: LookupSubmissionWaitByPending :one
SELECT id, tenant_id, agent_id, subject_type, request_uuid, subject_ref, submission_id,
       pending_id, kind, name, call_id, display, route, state, deadline_at,
       resolution_kind, resolution_source, resolution, resolution_key, resolution_hash,
       resolved_by, child_request_id, delivery_attempts, next_attempt_at, claim_gen,
       lease_owner, lease_expires_at, last_error, last_rejection, last_rejection_status,
       created_at, updated_at, resolved_at, accepted_at, cleared_at
FROM vela.request_waits
WHERE tenant_id = $1 AND request_uuid = $2 AND pending_id = $3
  AND subject_type = 'submission_input'
ORDER BY (state <> 'void') DESC, created_at DESC, id DESC
LIMIT 1
`

func (q *Queries) LookupSubmissionWaitByPending(ctx context.Context, arg GetSubmissionWaitByPendingParams) (VelaRequestWait, error) {
	row := q.db.QueryRow(ctx, lookupSubmissionWaitByPending, arg.TenantID, arg.RequestUUID, arg.PendingID)
	return scanWait(row)
}

const claimWaitByID = `-- name: ClaimWaitByID :one
UPDATE vela.request_waits
SET state = 'delivering',
    claim_gen = claim_gen + 1,
    lease_owner = $2,
    lease_expires_at = clock_timestamp() + ($3::bigint * interval '1 microsecond'),
    updated_at = clock_timestamp()
WHERE id = $1 AND state = 'resolved'
RETURNING id, tenant_id, agent_id, subject_type, request_uuid, subject_ref, submission_id, pending_id, kind, name, call_id, display, route, state, deadline_at, resolution_kind, resolution_source, resolution, resolution_key, resolution_hash, resolved_by, child_request_id, delivery_attempts, next_attempt_at, claim_gen, lease_owner, lease_expires_at, last_error, last_rejection, last_rejection_status, created_at, updated_at, resolved_at, accepted_at, cleared_at
`

func (q *Queries) ClaimWaitByID(ctx context.Context, id uuid.UUID, owner string, leaseMicros int64) (VelaRequestWait, error) {
	row := q.db.QueryRow(ctx, claimWaitByID, id, owner, leaseMicros)
	return scanWait(row)
}

const reopenWaitUserInput = `-- name: ReopenWaitUserInput :one
UPDATE vela.request_waits
SET state = 'open',
    resolution_kind = NULL,
    resolution_source = NULL,
    resolution = NULL,
    resolved_at = NULL,
    next_attempt_at = NULL,
    lease_owner = NULL,
    lease_expires_at = NULL,
    last_error = $3,
    last_rejection = $3,
    last_rejection_status = $2,
    updated_at = clock_timestamp()
WHERE id = $1 AND claim_gen = $4 AND state = 'delivering'
RETURNING request_uuid
`

type ReopenWaitUserInputParams struct {
	ID                  uuid.UUID   `json:"id"`
	LastRejectionStatus pgtype.Int4 `json:"last_rejection_status"`
	LastRejection       pgtype.Text `json:"last_rejection"`
	ClaimGen            int64       `json:"claim_gen"`
}

func (q *Queries) ReopenWaitUserInput(ctx context.Context, arg ReopenWaitUserInputParams) (uuid.NullUUID, error) {
	row := q.db.QueryRow(ctx, reopenWaitUserInput, arg.ID, arg.LastRejectionStatus, arg.LastRejection, arg.ClaimGen)
	var requestUUID uuid.NullUUID
	err := row.Scan(&requestUUID)
	return requestUUID, err
}

const requestHasOpenWait = `-- name: RequestHasOpenWait :one
SELECT EXISTS (
    SELECT 1 FROM vela.request_waits
    WHERE tenant_id = $1 AND request_uuid = $2
      AND subject_type = 'submission_input' AND state = 'open' AND kind <> 'approval'
)::boolean
`

type RequestHasOpenWaitParams struct {
	TenantID    string    `json:"tenant_id"`
	RequestUUID uuid.UUID `json:"request_uuid"`
}

func (q *Queries) RequestHasOpenWait(ctx context.Context, arg RequestHasOpenWaitParams) (bool, error) {
	row := q.db.QueryRow(ctx, requestHasOpenWait, arg.TenantID, arg.RequestUUID)
	var exists bool
	err := row.Scan(&exists)
	return exists, err
}

const listOpenSubmissionWaits = `-- name: ListOpenSubmissionWaits :many
SELECT id, tenant_id, agent_id, subject_type, request_uuid, subject_ref, submission_id,
       pending_id, kind, name, call_id, display, route, state, deadline_at,
       resolution_kind, resolution_source, resolution, resolution_key, resolution_hash,
       resolved_by, child_request_id, delivery_attempts, next_attempt_at, claim_gen,
       lease_owner, lease_expires_at, last_error, last_rejection, last_rejection_status,
       created_at, updated_at, resolved_at, accepted_at, cleared_at
FROM vela.request_waits
WHERE tenant_id = $1 AND request_uuid = $2
  AND subject_type = 'submission_input' AND state = 'open' AND kind <> 'approval'
ORDER BY created_at, id
`

type ListOpenSubmissionWaitsParams struct {
	TenantID    string    `json:"tenant_id"`
	RequestUUID uuid.UUID `json:"request_uuid"`
}

func (q *Queries) ListOpenSubmissionWaits(ctx context.Context, arg ListOpenSubmissionWaitsParams) ([]VelaRequestWait, error) {
	rows, err := q.db.Query(ctx, listOpenSubmissionWaits, arg.TenantID, arg.RequestUUID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	items := []VelaRequestWait{}
	for rows.Next() {
		item, err := scanWait(rows)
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

const listRequestWaiting = `-- name: ListRequestWaiting :many
SELECT DISTINCT request_uuid
FROM vela.request_waits
WHERE tenant_id = $1 AND request_uuid = ANY($2::uuid[])
  AND subject_type = 'submission_input' AND state = 'open' AND kind <> 'approval'
`

type ListRequestWaitingParams struct {
	TenantID     string      `json:"tenant_id"`
	RequestUUIDs []uuid.UUID `json:"request_uuids"`
}

func (q *Queries) ListRequestWaiting(ctx context.Context, arg ListRequestWaitingParams) ([]uuid.UUID, error) {
	rows, err := q.db.Query(ctx, listRequestWaiting, arg.TenantID, arg.RequestUUIDs)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	items := []uuid.UUID{}
	for rows.Next() {
		var requestUuid uuid.UUID
		if err := rows.Scan(&requestUuid); err != nil {
			return nil, err
		}
		items = append(items, requestUuid)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return items, nil
}
