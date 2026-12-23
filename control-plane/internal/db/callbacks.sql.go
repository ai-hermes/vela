// Hand-maintained queries matching the sqlc style used by the other files in
// this package (sqlc is not run in this repository). Source: queries/callbacks.sql.

package db

import (
	"context"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgtype"
)

const callbackEndpointColumns = `id, tenant_id, agent_id, url, enabled, events, timeout_ms,
       secret_ciphertext, secret_key_version, created_at, updated_at`

func scanCallbackEndpoint(row interface{ Scan(...any) error }) (VelaCallbackEndpoint, error) {
	var i VelaCallbackEndpoint
	err := row.Scan(
		&i.ID, &i.TenantID, &i.AgentID, &i.URL, &i.Enabled, &i.Events, &i.TimeoutMs,
		&i.SecretCiphertext, &i.SecretKeyVersion, &i.CreatedAt, &i.UpdatedAt,
	)
	return i, err
}

const insertCallbackEndpoint = `-- name: InsertCallbackEndpoint :one
INSERT INTO vela.callback_endpoints
    (id, tenant_id, agent_id, url, enabled, events, timeout_ms, secret_ciphertext, secret_key_version)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
RETURNING ` + callbackEndpointColumns + `
`

type InsertCallbackEndpointParams struct {
	ID               uuid.UUID     `json:"id"`
	TenantID         string        `json:"tenant_id"`
	AgentID          uuid.NullUUID `json:"agent_id"`
	URL              string        `json:"url"`
	Enabled          bool          `json:"enabled"`
	Events           []string      `json:"events"`
	TimeoutMs        int32         `json:"timeout_ms"`
	SecretCiphertext []byte        `json:"secret_ciphertext"`
	SecretKeyVersion int32         `json:"secret_key_version"`
}

func (q *Queries) InsertCallbackEndpoint(ctx context.Context, arg InsertCallbackEndpointParams) (VelaCallbackEndpoint, error) {
	row := q.db.QueryRow(ctx, insertCallbackEndpoint,
		arg.ID, arg.TenantID, arg.AgentID, arg.URL, arg.Enabled, arg.Events,
		arg.TimeoutMs, arg.SecretCiphertext, arg.SecretKeyVersion,
	)
	return scanCallbackEndpoint(row)
}

const listCallbackEndpoints = `-- name: ListCallbackEndpoints :many
SELECT ` + callbackEndpointColumns + `
FROM vela.callback_endpoints
WHERE tenant_id = $1
ORDER BY created_at, id
`

func (q *Queries) ListCallbackEndpoints(ctx context.Context, tenantID string) ([]VelaCallbackEndpoint, error) {
	rows, err := q.db.Query(ctx, listCallbackEndpoints, tenantID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	items := []VelaCallbackEndpoint{}
	for rows.Next() {
		item, err := scanCallbackEndpoint(rows)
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

const getCallbackEndpoint = `-- name: GetCallbackEndpoint :one
SELECT ` + callbackEndpointColumns + `
FROM vela.callback_endpoints
WHERE tenant_id = $1 AND id = $2
`

type GetCallbackEndpointParams struct {
	TenantID string    `json:"tenant_id"`
	ID       uuid.UUID `json:"id"`
}

func (q *Queries) GetCallbackEndpoint(ctx context.Context, arg GetCallbackEndpointParams) (VelaCallbackEndpoint, error) {
	row := q.db.QueryRow(ctx, getCallbackEndpoint, arg.TenantID, arg.ID)
	return scanCallbackEndpoint(row)
}

const updateCallbackEndpoint = `-- name: UpdateCallbackEndpoint :one
UPDATE vela.callback_endpoints
SET agent_id = $3,
    enabled = $4,
    events = $5,
    timeout_ms = $6,
    secret_ciphertext = $7,
    secret_key_version = $8,
    updated_at = clock_timestamp()
WHERE tenant_id = $1 AND id = $2
RETURNING ` + callbackEndpointColumns + `
`

type UpdateCallbackEndpointParams struct {
	TenantID         string        `json:"tenant_id"`
	ID               uuid.UUID     `json:"id"`
	AgentID          uuid.NullUUID `json:"agent_id"`
	Enabled          bool          `json:"enabled"`
	Events           []string      `json:"events"`
	TimeoutMs        int32         `json:"timeout_ms"`
	SecretCiphertext []byte        `json:"secret_ciphertext"`
	SecretKeyVersion int32         `json:"secret_key_version"`
}

func (q *Queries) UpdateCallbackEndpoint(ctx context.Context, arg UpdateCallbackEndpointParams) (VelaCallbackEndpoint, error) {
	row := q.db.QueryRow(ctx, updateCallbackEndpoint,
		arg.TenantID, arg.ID, arg.AgentID, arg.Enabled, arg.Events,
		arg.TimeoutMs, arg.SecretCiphertext, arg.SecretKeyVersion,
	)
	return scanCallbackEndpoint(row)
}

const deleteCallbackEndpoint = `-- name: DeleteCallbackEndpoint :execrows
DELETE FROM vela.callback_endpoints
WHERE tenant_id = $1 AND id = $2
`

type DeleteCallbackEndpointParams struct {
	TenantID string    `json:"tenant_id"`
	ID       uuid.UUID `json:"id"`
}

func (q *Queries) DeleteCallbackEndpoint(ctx context.Context, arg DeleteCallbackEndpointParams) (int64, error) {
	result, err := q.db.Exec(ctx, deleteCallbackEndpoint, arg.TenantID, arg.ID)
	if err != nil {
		return 0, err
	}
	return result.RowsAffected(), nil
}

const resolveCallbackEndpointForRequest = `-- name: ResolveCallbackEndpointForRequest :one
SELECT id
FROM vela.callback_endpoints
WHERE tenant_id = $1
  AND url = $2
  AND enabled
  AND (agent_id IS NULL OR agent_id = $3)
LIMIT 1
FOR KEY SHARE
`

type ResolveCallbackEndpointForRequestParams struct {
	TenantID string    `json:"tenant_id"`
	URL      string    `json:"endpoint_url"`
	AgentID  uuid.UUID `json:"agent_id"`
}

func (q *Queries) ResolveCallbackEndpointForRequest(ctx context.Context, arg ResolveCallbackEndpointForRequestParams) (uuid.UUID, error) {
	row := q.db.QueryRow(ctx, resolveCallbackEndpointForRequest, arg.TenantID, arg.URL, arg.AgentID)
	var id uuid.UUID
	err := row.Scan(&id)
	return id, err
}

// --- Batch 5.2b outbox/delivery queries ---

const callbackDeliveryColumns = `id, tenant_id, endpoint_id, request_id, event, dedupe_key,
       payload, status, attempts, next_attempt_at, lease_until, last_error,
       last_status_code, created_at, delivered_at, dead_at`

// InsertCallbackDelivery writes one outbox row idempotently by dedupe_key.
const insertCallbackDelivery = `-- name: InsertCallbackDelivery :exec
INSERT INTO vela.callback_deliveries
    (id, tenant_id, endpoint_id, request_id, event, dedupe_key, payload)
VALUES ($1, $2, $3, $4, $5, $6, $7)
ON CONFLICT (dedupe_key) DO NOTHING
`

type InsertCallbackDeliveryParams struct {
	ID         uuid.UUID     `json:"id"`
	TenantID   string        `json:"tenant_id"`
	EndpointID uuid.NullUUID `json:"endpoint_id"`
	RequestID  uuid.UUID     `json:"request_id"`
	Event      string        `json:"event"`
	DedupeKey  string        `json:"dedupe_key"`
	Payload    []byte        `json:"payload"`
}

func (q *Queries) InsertCallbackDelivery(ctx context.Context, arg InsertCallbackDeliveryParams) error {
	_, err := q.db.Exec(ctx, insertCallbackDelivery,
		arg.ID, arg.TenantID, arg.EndpointID, arg.RequestID, arg.Event,
		arg.DedupeKey, arg.Payload,
	)
	return err
}

const getNextDueCallbackDeliveryForClaim = `-- name: GetNextDueCallbackDeliveryForClaim :one
SELECT d.id, d.tenant_id, d.endpoint_id, d.request_id, d.event, d.dedupe_key,
       d.payload, d.status, d.attempts, d.next_attempt_at, d.lease_until,
       d.last_error, d.last_status_code, d.created_at, d.delivered_at, d.dead_at,
       COALESCE(e.timeout_ms, 10000)::int AS timeout_ms
FROM vela.callback_deliveries d
LEFT JOIN vela.callback_endpoints e ON e.id = d.endpoint_id
WHERE d.status IN ('pending', 'delivering')
  AND d.next_attempt_at <= clock_timestamp()
  AND (d.lease_until IS NULL OR d.lease_until < clock_timestamp())
  AND NOT (d.id = ANY($1::uuid[]))
ORDER BY d.next_attempt_at, d.id
FOR UPDATE OF d SKIP LOCKED
LIMIT 1
`

type GetNextDueCallbackDeliveryForClaimParams struct {
	ExcludedIDs []uuid.UUID `json:"excluded_ids"`
}

type GetNextDueCallbackDeliveryForClaimRow struct {
	ID             uuid.UUID          `json:"id"`
	TenantID       string             `json:"tenant_id"`
	EndpointID     uuid.NullUUID      `json:"endpoint_id"`
	RequestID      uuid.UUID          `json:"request_id"`
	Event          string             `json:"event"`
	DedupeKey      string             `json:"dedupe_key"`
	Payload        []byte             `json:"payload"`
	Status         string             `json:"status"`
	Attempts       int32              `json:"attempts"`
	NextAttemptAt  pgtype.Timestamptz `json:"next_attempt_at"`
	LeaseUntil     pgtype.Timestamptz `json:"lease_until"`
	LastError      pgtype.Text        `json:"last_error"`
	LastStatusCode pgtype.Int4        `json:"last_status_code"`
	CreatedAt      pgtype.Timestamptz `json:"created_at"`
	DeliveredAt    pgtype.Timestamptz `json:"delivered_at"`
	DeadAt         pgtype.Timestamptz `json:"dead_at"`
	TimeoutMs      int32              `json:"timeout_ms"`
}

func (q *Queries) GetNextDueCallbackDeliveryForClaim(ctx context.Context, excludedIDs []uuid.UUID) (GetNextDueCallbackDeliveryForClaimRow, error) {
	row := q.db.QueryRow(ctx, getNextDueCallbackDeliveryForClaim, excludedIDs)
	var i GetNextDueCallbackDeliveryForClaimRow
	err := row.Scan(
		&i.ID, &i.TenantID, &i.EndpointID, &i.RequestID, &i.Event, &i.DedupeKey,
		&i.Payload, &i.Status, &i.Attempts, &i.NextAttemptAt, &i.LeaseUntil,
		&i.LastError, &i.LastStatusCode, &i.CreatedAt, &i.DeliveredAt, &i.DeadAt,
		&i.TimeoutMs,
	)
	return i, err
}

const claimCallbackDelivery = `-- name: ClaimCallbackDelivery :one
UPDATE vela.callback_deliveries
SET status = 'delivering',
    lease_until = clock_timestamp() + make_interval(secs => ($2::double precision / 1000.0))
WHERE id = $1
RETURNING lease_until
`

type ClaimCallbackDeliveryParams struct {
	ID          uuid.UUID `json:"id"`
	LeaseMillis int64     `json:"lease_millis"`
}

func (q *Queries) ClaimCallbackDelivery(ctx context.Context, arg ClaimCallbackDeliveryParams) (time.Time, error) {
	row := q.db.QueryRow(ctx, claimCallbackDelivery, arg.ID, arg.LeaseMillis)
	var lease time.Time
	err := row.Scan(&lease)
	return lease, err
}

const completeCallbackDelivery = `-- name: CompleteCallbackDelivery :execrows
UPDATE vela.callback_deliveries
SET status = 'delivered',
    attempts = attempts + 1,
    lease_until = NULL,
    last_error = NULL,
    last_status_code = $3,
    delivered_at = clock_timestamp()
WHERE id = $1 AND status = 'delivering' AND lease_until = $2
`

type CompleteCallbackDeliveryParams struct {
	ID             uuid.UUID   `json:"id"`
	LeaseUntil     time.Time   `json:"lease_until"`
	LastStatusCode pgtype.Int4 `json:"last_status_code"`
}

func (q *Queries) CompleteCallbackDelivery(ctx context.Context, arg CompleteCallbackDeliveryParams) (int64, error) {
	result, err := q.db.Exec(ctx, completeCallbackDelivery, arg.ID, arg.LeaseUntil, arg.LastStatusCode)
	if err != nil {
		return 0, err
	}
	return result.RowsAffected(), nil
}

const retryCallbackDelivery = `-- name: RetryCallbackDelivery :execrows
UPDATE vela.callback_deliveries
SET status = 'pending',
    attempts = attempts + 1,
    lease_until = NULL,
    next_attempt_at = clock_timestamp() + make_interval(secs => $4::double precision),
    last_error = $3,
    last_status_code = $5
WHERE id = $1 AND status = 'delivering' AND lease_until = $2
`

type RetryCallbackDeliveryParams struct {
	ID             uuid.UUID   `json:"id"`
	LeaseUntil     time.Time   `json:"lease_until"`
	LastError      string      `json:"last_error"`
	DelaySeconds   float64     `json:"delay_seconds"`
	LastStatusCode pgtype.Int4 `json:"last_status_code"`
}

func (q *Queries) RetryCallbackDelivery(ctx context.Context, arg RetryCallbackDeliveryParams) (int64, error) {
	result, err := q.db.Exec(ctx, retryCallbackDelivery,
		arg.ID, arg.LeaseUntil, arg.LastError, arg.DelaySeconds, arg.LastStatusCode)
	if err != nil {
		return 0, err
	}
	return result.RowsAffected(), nil
}

const deadCallbackDelivery = `-- name: DeadCallbackDelivery :execrows
UPDATE vela.callback_deliveries
SET status = 'dead',
    attempts = attempts + 1,
    lease_until = NULL,
    dead_at = clock_timestamp(),
    last_error = $3,
    last_status_code = $4
WHERE id = $1 AND status = 'delivering' AND lease_until = $2
`

type DeadCallbackDeliveryParams struct {
	ID             uuid.UUID   `json:"id"`
	LeaseUntil     time.Time   `json:"lease_until"`
	LastError      string      `json:"last_error"`
	LastStatusCode pgtype.Int4 `json:"last_status_code"`
}

func (q *Queries) DeadCallbackDelivery(ctx context.Context, arg DeadCallbackDeliveryParams) (int64, error) {
	result, err := q.db.Exec(ctx, deadCallbackDelivery,
		arg.ID, arg.LeaseUntil, arg.LastError, arg.LastStatusCode)
	if err != nil {
		return 0, err
	}
	return result.RowsAffected(), nil
}

const deleteExpiredCallbackDeliveries = `-- name: DeleteExpiredCallbackDeliveries :execrows
DELETE FROM vela.callback_deliveries
WHERE status = 'dead'
  AND dead_at IS NOT NULL
  AND dead_at < clock_timestamp() - interval '30 days'
`

func (q *Queries) DeleteExpiredDeadCallbackDeliveries(ctx context.Context) (int64, error) {
	result, err := q.db.Exec(ctx, deleteExpiredCallbackDeliveries)
	if err != nil {
		return 0, err
	}
	return result.RowsAffected(), nil
}

const deleteExpiredDeliveredCallbacks = `-- name: DeleteExpiredDeliveredCallbacks :execrows
DELETE FROM vela.callback_deliveries
WHERE status = 'delivered'
  AND delivered_at IS NOT NULL
  AND delivered_at < clock_timestamp() - interval '7 days'
`

func (q *Queries) DeleteExpiredDeliveredCallbackDeliveries(ctx context.Context) (int64, error) {
	result, err := q.db.Exec(ctx, deleteExpiredDeliveredCallbacks)
	if err != nil {
		return 0, err
	}
	return result.RowsAffected(), nil
}

const countPendingCallbackDeliveries = `-- name: CountPendingCallbackDeliveries :one
SELECT count(*)
FROM vela.callback_deliveries
WHERE status IN ('pending', 'delivering')
`

func (q *Queries) CountPendingCallbackDeliveries(ctx context.Context) (int64, error) {
	row := q.db.QueryRow(ctx, countPendingCallbackDeliveries)
	var count int64
	err := row.Scan(&count)
	return count, err
}
