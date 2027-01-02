// Hand-maintained queries matching the sqlc style used by the other files in
// this package (sqlc is not run in this repository). Source: queries/events.sql.

package db

import (
	"context"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgtype"
)

const openEventWait = `-- name: OpenEventWait :one
INSERT INTO vela.request_waits
    (tenant_id, agent_id, subject_type, request_uuid, submission_id, pending_id,
     kind, name, call_id, display, route, state, deadline_at)
SELECT $1, $2, 'submission_input', $3, $4, $5, 'event', $6, $7, $8, $9, 'open', $10
WHERE NOT EXISTS (SELECT FROM vela.request_waits
    WHERE request_uuid = $3 AND pending_id = $5 AND subject_type = 'submission_input' AND state = 'void')
ON CONFLICT (request_uuid, pending_id) WHERE subject_type = 'submission_input' AND state <> 'void' DO NOTHING
RETURNING id
`

type OpenEventWaitParams struct {
	TenantID     string             `json:"tenant_id"`
	AgentID      uuid.UUID          `json:"agent_id"`
	RequestUUID  uuid.UUID          `json:"request_uuid"`
	SubmissionID int64              `json:"submission_id"`
	PendingID    string             `json:"pending_id"`
	Name         pgtype.Text        `json:"name"`
	CallID       pgtype.Text        `json:"call_id"`
	Display      []byte             `json:"display"`
	Route        []byte             `json:"route"`
	DeadlineAt   pgtype.Timestamptz `json:"deadline_at"`
}

func (q *Queries) OpenEventWait(ctx context.Context, arg OpenEventWaitParams) (uuid.UUID, error) {
	row := q.db.QueryRow(ctx, openEventWait,
		arg.TenantID,
		arg.AgentID,
		arg.RequestUUID,
		arg.SubmissionID,
		arg.PendingID,
		arg.Name,
		arg.CallID,
		arg.Display,
		arg.Route,
		arg.DeadlineAt,
	)
	var id uuid.UUID
	err := row.Scan(&id)
	return id, err
}

const listOpenWebhookEventWaitRequests = `-- name: ListOpenWebhookEventWaitRequests :many
SELECT DISTINCT w.request_uuid, r.harness_id
FROM vela.request_waits w
JOIN vela.agent_requests r
  ON r.tenant_id = w.tenant_id AND r.id = w.request_uuid
WHERE w.tenant_id = $1
  AND w.kind = 'event'
  AND w.state = 'open'
  AND w.request_uuid IS NOT NULL
  AND w.route->>'source' = 'webhook'
  AND w.route->>'key' = $2
ORDER BY w.request_uuid
`

type ListOpenWebhookEventWaitRequestsParams struct {
	TenantID string `json:"tenant_id"`
	Key      string `json:"key"`
}

type ListOpenWebhookEventWaitRequestsRow struct {
	RequestUUID uuid.UUID `json:"request_uuid"`
	HarnessID   string    `json:"harness_id"`
}

func (q *Queries) ListOpenWebhookEventWaitRequests(ctx context.Context, arg ListOpenWebhookEventWaitRequestsParams) ([]ListOpenWebhookEventWaitRequestsRow, error) {
	rows, err := q.db.Query(ctx, listOpenWebhookEventWaitRequests, arg.TenantID, arg.Key)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	items := []ListOpenWebhookEventWaitRequestsRow{}
	for rows.Next() {
		var i ListOpenWebhookEventWaitRequestsRow
		if err := rows.Scan(&i.RequestUUID, &i.HarnessID); err != nil {
			return nil, err
		}
		items = append(items, i)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return items, nil
}

const resolveWebhookEventWaits = `-- name: ResolveWebhookEventWaits :many
UPDATE vela.request_waits
SET state = 'resolved',
    resolution_kind = 'result',
    resolution_source = 'event',
    resolution = $3,
    last_rejection = NULL,
    last_rejection_status = NULL,
    resolved_at = clock_timestamp(),
    next_attempt_at = clock_timestamp(),
    updated_at = clock_timestamp()
WHERE tenant_id = $1
  AND kind = 'event'
  AND state = 'open'
  AND route->>'source' = 'webhook'
  AND route->>'key' = $2
  AND request_uuid IS NOT NULL
  AND request_uuid = ANY($4::uuid[])
RETURNING id, tenant_id, agent_id, request_uuid, submission_id, pending_id, kind, name, child_request_id
`

type ResolveWebhookEventWaitsParams struct {
	TenantID     string      `json:"tenant_id"`
	Key          string      `json:"key"`
	Resolution   []byte      `json:"resolution"`
	RequestUUIDs []uuid.UUID `json:"request_uuids"`
}

type ResolveWebhookEventWaitsRow struct {
	ID             uuid.UUID     `json:"id"`
	TenantID       string        `json:"tenant_id"`
	AgentID        uuid.UUID     `json:"agent_id"`
	RequestUUID    uuid.UUID     `json:"request_uuid"`
	SubmissionID   pgtype.Int8   `json:"submission_id"`
	PendingID      pgtype.Text   `json:"pending_id"`
	Kind           string        `json:"kind"`
	Name           pgtype.Text   `json:"name"`
	ChildRequestID uuid.NullUUID `json:"child_request_id"`
}

func (q *Queries) ResolveWebhookEventWaits(ctx context.Context, arg ResolveWebhookEventWaitsParams) ([]ResolveWebhookEventWaitsRow, error) {
	rows, err := q.db.Query(ctx, resolveWebhookEventWaits,
		arg.TenantID,
		arg.Key,
		arg.Resolution,
		arg.RequestUUIDs,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	items := []ResolveWebhookEventWaitsRow{}
	for rows.Next() {
		var i ResolveWebhookEventWaitsRow
		if err := rows.Scan(
			&i.ID,
			&i.TenantID,
			&i.AgentID,
			&i.RequestUUID,
			&i.SubmissionID,
			&i.PendingID,
			&i.Kind,
			&i.Name,
			&i.ChildRequestID,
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
