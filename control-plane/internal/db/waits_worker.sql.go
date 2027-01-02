// Hand-maintained queries matching the sqlc style used by the other files in
// this package (sqlc is not run in this repository). Source: queries/waits.sql.

package db

import (
	"context"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgtype"
)

const waitColumns = `id, tenant_id, agent_id, subject_type, request_uuid, subject_ref,
       submission_id, pending_id, kind, name, call_id, display, route, state,
       deadline_at, resolution_kind, resolution_source, resolution, resolution_key,
       resolution_hash, resolved_by, child_request_id, delivery_attempts,
       next_attempt_at, claim_gen, lease_owner, lease_expires_at, last_error,
       last_rejection, last_rejection_status,
       created_at, updated_at, resolved_at, accepted_at, cleared_at`

func scanWait(row interface{ Scan(...any) error }) (VelaRequestWait, error) {
	var i VelaRequestWait
	err := row.Scan(
		&i.ID, &i.TenantID, &i.AgentID, &i.SubjectType, &i.RequestUUID, &i.SubjectRef,
		&i.SubmissionID, &i.PendingID, &i.Kind, &i.Name, &i.CallID, &i.Display, &i.Route,
		&i.State, &i.DeadlineAt, &i.ResolutionKind, &i.ResolutionSource, &i.Resolution,
		&i.ResolutionKey, &i.ResolutionHash, &i.ResolvedBy, &i.ChildRequestID,
		&i.DeliveryAttempts, &i.NextAttemptAt, &i.ClaimGen, &i.LeaseOwner,
		&i.LeaseExpiresAt, &i.LastError, &i.LastRejection, &i.LastRejectionStatus, &i.CreatedAt, &i.UpdatedAt, &i.ResolvedAt,
		&i.AcceptedAt, &i.ClearedAt,
	)
	return i, err
}

const claimDueWaits = `-- name: ClaimDueWaits :many
WITH due AS (
    SELECT id
    FROM vela.request_waits
    WHERE (state = 'resolved' AND (next_attempt_at IS NULL OR next_attempt_at <= clock_timestamp()))
       OR (state = 'delivering' AND (lease_expires_at IS NULL OR lease_expires_at <= clock_timestamp()))
    ORDER BY COALESCE(next_attempt_at, deadline_at, created_at), id
    FOR UPDATE SKIP LOCKED
    LIMIT $2
)
UPDATE vela.request_waits w
SET state = 'delivering',
    delivery_attempts = w.delivery_attempts + CASE WHEN w.state = 'delivering' THEN 1 ELSE 0 END,
    claim_gen = w.claim_gen + 1,
    lease_owner = $1,
    lease_expires_at = clock_timestamp() + ($3::bigint * interval '1 microsecond'),
    updated_at = clock_timestamp()
FROM due
WHERE w.id = due.id
RETURNING w.id, w.tenant_id, w.agent_id, w.subject_type, w.request_uuid, w.subject_ref, w.submission_id, w.pending_id, w.kind, w.name, w.call_id, w.display, w.route, w.state, w.deadline_at, w.resolution_kind, w.resolution_source, w.resolution, w.resolution_key, w.resolution_hash, w.resolved_by, w.child_request_id, w.delivery_attempts, w.next_attempt_at, w.claim_gen, w.lease_owner, w.lease_expires_at, w.last_error, w.last_rejection, w.last_rejection_status, w.created_at, w.updated_at, w.resolved_at, w.accepted_at, w.cleared_at`

func (q *Queries) ClaimDueWaits(ctx context.Context, owner string, leaseMicros int64, limit int32) ([]VelaRequestWait, error) {
	rows, err := q.db.Query(ctx, claimDueWaits, owner, limit, leaseMicros)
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

const retryWaitDelivery = `-- name: RetryWaitDelivery :execrows
UPDATE vela.request_waits
SET state = 'resolved',
    delivery_attempts = delivery_attempts + 1,
    next_attempt_at = $3,
    last_error = $4,
    lease_owner = NULL,
    lease_expires_at = NULL,
    updated_at = clock_timestamp()
WHERE id = $1 AND claim_gen = $2 AND state = 'delivering'
`

type RetryWaitDeliveryParams struct {
	ID            uuid.UUID          `json:"id"`
	ClaimGen      int64              `json:"claim_gen"`
	NextAttemptAt pgtype.Timestamptz `json:"next_attempt_at"`
	LastError     pgtype.Text        `json:"last_error"`
}

func (q *Queries) RetryWaitDelivery(ctx context.Context, arg RetryWaitDeliveryParams) (int64, error) {
	result, err := q.db.Exec(ctx, retryWaitDelivery, arg.ID, arg.ClaimGen, arg.NextAttemptAt, arg.LastError)
	if err != nil {
		return 0, err
	}
	return result.RowsAffected(), nil
}

const retryWaitConflict = `-- name: RetryWaitConflict :execrows
UPDATE vela.request_waits
SET state = 'resolved',
    next_attempt_at = $3,
    last_error = $4,
    lease_owner = NULL,
    lease_expires_at = NULL,
    updated_at = clock_timestamp()
WHERE id = $1 AND claim_gen = $2 AND state = 'delivering'
`

type RetryWaitConflictParams struct {
	ID            uuid.UUID          `json:"id"`
	ClaimGen      int64              `json:"claim_gen"`
	NextAttemptAt pgtype.Timestamptz `json:"next_attempt_at"`
	LastError     pgtype.Text        `json:"last_error"`
}

func (q *Queries) RetryWaitConflict(ctx context.Context, arg RetryWaitConflictParams) (int64, error) {
	result, err := q.db.Exec(ctx, retryWaitConflict, arg.ID, arg.ClaimGen, arg.NextAttemptAt, arg.LastError)
	if err != nil {
		return 0, err
	}
	return result.RowsAffected(), nil
}

const voidWaitDelivery = `-- name: VoidWaitDelivery :one
UPDATE vela.request_waits
SET state = 'void',
    resolution = NULL,
    display = CASE WHEN display IS NULL THEN NULL ELSE display - 'arguments' END,
    last_rejection = NULL,
    last_rejection_status = NULL,
    cleared_at = COALESCE(cleared_at, clock_timestamp()),
    delivery_attempts = delivery_attempts + 1,
    last_error = $3,
    lease_owner = NULL,
    lease_expires_at = NULL,
    updated_at = clock_timestamp()
WHERE id = $1 AND claim_gen = $2 AND state = 'delivering'
RETURNING request_uuid
`

type VoidWaitDeliveryParams struct {
	ID        uuid.UUID   `json:"id"`
	ClaimGen  int64       `json:"claim_gen"`
	LastError pgtype.Text `json:"last_error"`
}

func (q *Queries) VoidWaitDelivery(ctx context.Context, arg VoidWaitDeliveryParams) (uuid.NullUUID, error) {
	row := q.db.QueryRow(ctx, voidWaitDelivery, arg.ID, arg.ClaimGen, arg.LastError)
	var requestUUID uuid.NullUUID
	err := row.Scan(&requestUUID)
	return requestUUID, err
}

const dueOpenWaits = `-- name: DueOpenWaits :many
SELECT id, tenant_id, agent_id, request_uuid, child_request_id, kind, name, pending_id
FROM vela.request_waits
WHERE state = 'open' AND deadline_at <= clock_timestamp()
  AND NOT (subject_type = 'policy_decision' AND kind = 'tool.call')
ORDER BY deadline_at, id
LIMIT $1
`

type DueOpenWaitRow struct {
	ID             uuid.UUID     `json:"id"`
	TenantID       string        `json:"tenant_id"`
	AgentID        uuid.UUID     `json:"agent_id"`
	RequestUUID    uuid.NullUUID `json:"request_uuid"`
	ChildRequestID uuid.NullUUID `json:"child_request_id"`
	Kind           string        `json:"kind"`
	Name           pgtype.Text   `json:"name"`
	PendingID      pgtype.Text   `json:"pending_id"`
}

func (q *Queries) DueOpenWaits(ctx context.Context, limit int32) ([]DueOpenWaitRow, error) {
	rows, err := q.db.Query(ctx, dueOpenWaits, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	items := []DueOpenWaitRow{}
	for rows.Next() {
		var i DueOpenWaitRow
		if err := rows.Scan(&i.ID, &i.TenantID, &i.AgentID, &i.RequestUUID,
			&i.ChildRequestID, &i.Kind, &i.Name, &i.PendingID); err != nil {
			return nil, err
		}
		items = append(items, i)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return items, nil
}

const expireWait = `-- name: ExpireWait :one
WITH target AS (
    SELECT id, deadline_at,
           CASE WHEN kind = 'event'
                     AND route IS NOT NULL
                     AND route->>'source' = 'timer'
                     AND route->>'at' ~ '^-?[0-9]+$'
                THEN (route->>'at')::numeric <= extract(epoch from deadline_at) * 1000
                ELSE false END AS timer_fires
    FROM vela.request_waits
    WHERE id = $1 AND state = 'open' AND deadline_at <= clock_timestamp()
)
UPDATE vela.request_waits w
SET state = 'resolved',
    resolution_kind = CASE
        WHEN w.subject_type = 'policy_decision' THEN 'deny'
        WHEN t.timer_fires THEN 'result' ELSE 'error' END,
    resolution_source = CASE
        WHEN w.subject_type = 'policy_decision' THEN 'timeout'
        WHEN t.timer_fires THEN 'timer' ELSE 'timeout' END,
    resolution = CASE
        WHEN w.subject_type = 'policy_decision' THEN
            COALESCE(w.resolution, '{}'::jsonb) || jsonb_build_object('decision', jsonb_build_object(
                'decision', 'deny', 'reason', 'policy_timeout', 'source', 'timeout'))
        WHEN t.timer_fires THEN jsonb_build_object(
        'output', jsonb_build_object('source', 'timer', 'firedAt',
            to_char(t.deadline_at AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.MS"Z"')))
        ELSE $2::jsonb END,
    resolved_at = clock_timestamp(),
    next_attempt_at = clock_timestamp(),
    updated_at = clock_timestamp()
FROM target t
WHERE w.id = t.id AND w.state = 'open' AND w.deadline_at <= clock_timestamp()
RETURNING w.resolution_kind, w.resolution_source, w.resolution
`

type ExpireWaitParams struct {
	ID         uuid.UUID `json:"id"`
	Resolution []byte    `json:"resolution"`
}

type ExpireWaitRow struct {
	ResolutionKind   string `json:"resolution_kind"`
	ResolutionSource string `json:"resolution_source"`
	Resolution       []byte `json:"resolution"`
}

func (q *Queries) ExpireWait(ctx context.Context, arg ExpireWaitParams) (ExpireWaitRow, error) {
	row := q.db.QueryRow(ctx, expireWait, arg.ID, arg.Resolution)
	var i ExpireWaitRow
	err := row.Scan(&i.ResolutionKind, &i.ResolutionSource, &i.Resolution)
	return i, err
}

const dueQueuedCancellations = `-- name: DueQueuedCancellations :many
SELECT id, tenant_id, agent_id, actor_submission_id, cancel_reason
FROM vela.agent_requests
WHERE cancel_requested_at IS NOT NULL AND status = 'queued'
  AND (cancel_reason = 'emergency_stop' OR (NOT dedicated_dispatch_started AND NOT EXISTS (
      SELECT FROM vela.dispatch_claims c WHERE c.request_id = agent_requests.id)))
ORDER BY cancel_requested_at, id
FOR UPDATE SKIP LOCKED
LIMIT $1
`

type DueQueuedCancellationRow struct {
	ID                uuid.UUID   `json:"id"`
	TenantID          string      `json:"tenant_id"`
	AgentID           uuid.UUID   `json:"agent_id"`
	ActorSubmissionID pgtype.Int8 `json:"actor_submission_id"`
	CancelReason      pgtype.Text `json:"cancel_reason"`
}

func (q *Queries) DueQueuedCancellations(ctx context.Context, limit int32) ([]DueQueuedCancellationRow, error) {
	rows, err := q.db.Query(ctx, dueQueuedCancellations, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	items := []DueQueuedCancellationRow{}
	for rows.Next() {
		var i DueQueuedCancellationRow
		if err := rows.Scan(&i.ID, &i.TenantID, &i.AgentID, &i.ActorSubmissionID, &i.CancelReason); err != nil {
			return nil, err
		}
		items = append(items, i)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return items, nil
}

const claimCancelCandidates = `-- name: ClaimCancelCandidates :many
WITH due AS (
    SELECT id
    FROM vela.agent_requests
    WHERE cancel_requested_at IS NOT NULL
      AND ($3::uuid IS NULL OR id = $3)
      AND status = 'admitted'
      AND cancel_accepted_at IS NULL
      AND (cancel_next_attempt_at IS NULL OR cancel_next_attempt_at <= clock_timestamp())
    ORDER BY cancel_requested_at, id
    FOR UPDATE SKIP LOCKED
    LIMIT $2
)
UPDATE vela.agent_requests r
SET cancel_claim_gen = r.cancel_claim_gen + 1,
    cancel_next_attempt_at = clock_timestamp() + ($1::bigint * interval '1 microsecond')
FROM due
WHERE r.id = due.id
RETURNING r.id, r.tenant_id, r.harness_id, r.request_id, r.prompt, r.prompt_hash,
          r.status, r.actor_submission_id, r.result, r.last_error, r.created_at,
          r.updated_at, r.agent_id, r.binding_id, r.aggregate_id, r.dispatch_attempts,
          r.dispatch_next_attempt_at, r.origin, r.parent_request_id, r.root_request_id,
          r.parent_wait_id, r.call_depth, r.call_path, r.runtime_state,
          r.runtime_observed_at, r.observed_seq, r.cancel_requested_at, r.cancel_reason,
          r.cancel_attempts, r.cancel_next_attempt_at, r.cancel_claim_gen,
          r.cancel_accepted_at, r.budget_tokens, r.budget_deadline_at, r.artifacts
`

func (q *Queries) ClaimCancelCandidates(ctx context.Context, leaseMicros int64, limit int32, target uuid.NullUUID) ([]VelaAgentRequest, error) {
	rows, err := q.db.Query(ctx, claimCancelCandidates, leaseMicros, limit, target)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	items := []VelaAgentRequest{}
	for rows.Next() {
		var i VelaAgentRequest
		if err := rows.Scan(
			&i.ID, &i.TenantID, &i.HarnessID, &i.RequestID, &i.Prompt, &i.PromptHash,
			&i.Status, &i.ActorSubmissionID, &i.Result, &i.LastError, &i.CreatedAt,
			&i.UpdatedAt, &i.AgentID, &i.BindingID, &i.AggregateID, &i.DispatchAttempts,
			&i.DispatchNextAttemptAt, &i.Origin, &i.ParentRequestID, &i.RootRequestID,
			&i.ParentWaitID, &i.CallDepth, &i.CallPath, &i.RuntimeState,
			&i.RuntimeObservedAt, &i.ObservedSeq, &i.CancelRequestedAt, &i.CancelReason,
			&i.CancelAttempts, &i.CancelNextAttemptAt, &i.CancelClaimGen,
			&i.CancelAcceptedAt, &i.BudgetTokens, &i.BudgetDeadlineAt, &i.Artifacts,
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

const recordCancelFailure = `-- name: RecordCancelFailure :one
UPDATE vela.agent_requests
SET cancel_attempts = cancel_attempts + 1,
    cancel_next_attempt_at = $3
WHERE id = $1 AND cancel_claim_gen = $2 AND status = 'admitted'
  AND cancel_requested_at IS NOT NULL AND cancel_accepted_at IS NULL
RETURNING cancel_attempts
`

type RecordCancelFailureParams struct {
	ID            uuid.UUID          `json:"id"`
	ClaimGen      int64              `json:"claim_gen"`
	NextAttemptAt pgtype.Timestamptz `json:"next_attempt_at"`
}

func (q *Queries) RecordCancelFailure(ctx context.Context, arg RecordCancelFailureParams) (int32, error) {
	row := q.db.QueryRow(ctx, recordCancelFailure, arg.ID, arg.ClaimGen, arg.NextAttemptAt)
	var attempts int32
	err := row.Scan(&attempts)
	return attempts, err
}

const markCancelAccepted = `-- name: MarkCancelAccepted :execrows
UPDATE vela.agent_requests
SET cancel_accepted_at = COALESCE(cancel_accepted_at, clock_timestamp()),
    cancel_next_attempt_at = NULL
WHERE id = $1 AND cancel_claim_gen = $2 AND status = 'admitted'
  AND cancel_requested_at IS NOT NULL
`

type MarkCancelAcceptedParams struct {
	ID       uuid.UUID `json:"id"`
	ClaimGen int64     `json:"claim_gen"`
}

func (q *Queries) MarkCancelAccepted(ctx context.Context, arg MarkCancelAcceptedParams) (int64, error) {
	result, err := q.db.Exec(ctx, markCancelAccepted, arg.ID, arg.ClaimGen)
	if err != nil {
		return 0, err
	}
	return result.RowsAffected(), nil
}

const deferCancel = `-- name: DeferCancel :execrows
UPDATE vela.agent_requests
SET cancel_next_attempt_at = $3
WHERE id = $1 AND cancel_claim_gen = $2 AND status = 'admitted'
  AND cancel_requested_at IS NOT NULL AND cancel_accepted_at IS NULL
`

type DeferCancelParams struct {
	ID            uuid.UUID          `json:"id"`
	ClaimGen      int64              `json:"claim_gen"`
	NextAttemptAt pgtype.Timestamptz `json:"next_attempt_at"`
}

func (q *Queries) DeferCancel(ctx context.Context, arg DeferCancelParams) (int64, error) {
	result, err := q.db.Exec(ctx, deferCancel, arg.ID, arg.ClaimGen, arg.NextAttemptAt)
	if err != nil {
		return 0, err
	}
	return result.RowsAffected(), nil
}
