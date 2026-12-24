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

const listDueCallbackEndpointsForClaim = `-- name: ListDueCallbackEndpointsForClaim :many
SELECT e.id
FROM vela.callback_endpoints e
WHERE EXISTS (
    SELECT 1
    FROM vela.callback_deliveries d
    WHERE d.endpoint_id = e.id
      AND d.status IN ('pending', 'delivering')
      AND d.next_attempt_at <= clock_timestamp()
      AND (d.lease_until IS NULL OR d.lease_until < clock_timestamp())
)
AND (
    SELECT count(*)
    FROM vela.callback_deliveries f
    WHERE f.endpoint_id = e.id
      AND f.status = 'delivering'
      AND f.lease_until IS NOT NULL
      AND f.lease_until > clock_timestamp()
) < $1
ORDER BY (
    SELECT min(d.next_attempt_at)
    FROM vela.callback_deliveries d
    WHERE d.endpoint_id = e.id
      AND d.status IN ('pending', 'delivering')
      AND d.next_attempt_at <= clock_timestamp()
      AND (d.lease_until IS NULL OR d.lease_until < clock_timestamp())
), e.id
FOR NO KEY UPDATE OF e SKIP LOCKED
LIMIT $2
`

type ListDueCallbackEndpointsForClaimParams struct {
	PerEndpointCap int32 `json:"per_endpoint_cap"`
	ClaimLimit     int32 `json:"claim_limit"`
}

func (q *Queries) ListDueCallbackEndpointsForClaim(ctx context.Context, arg ListDueCallbackEndpointsForClaimParams) ([]uuid.UUID, error) {
	rows, err := q.db.Query(ctx, listDueCallbackEndpointsForClaim,
		arg.PerEndpointCap, arg.ClaimLimit)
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

const countInFlightCallbackDeliveries = `-- name: CountInFlightCallbackDeliveries :one
SELECT count(*)
FROM vela.callback_deliveries
WHERE endpoint_id = $1
  AND status = 'delivering'
  AND lease_until IS NOT NULL
  AND lease_until > clock_timestamp()
`

type CountInFlightCallbackDeliveriesParams struct {
	EndpointID uuid.UUID `json:"endpoint_id"`
}

func (q *Queries) CountInFlightCallbackDeliveries(ctx context.Context, arg CountInFlightCallbackDeliveriesParams) (int64, error) {
	row := q.db.QueryRow(ctx, countInFlightCallbackDeliveries, arg.EndpointID)
	var count int64
	err := row.Scan(&count)
	return count, err
}

// CallbackDeliveryRow is the claim-time view of one due outbox row, including
// the endpoint timeout used for the lease. Shared by the endpoint-specific and
// endpoint-less claim selectors.
type CallbackDeliveryRow struct {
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

func scanCallbackDeliveryRow(row interface{ Scan(...any) error }) (CallbackDeliveryRow, error) {
	var i CallbackDeliveryRow
	err := row.Scan(
		&i.ID, &i.TenantID, &i.EndpointID, &i.RequestID, &i.Event, &i.DedupeKey,
		&i.Payload, &i.Status, &i.Attempts, &i.NextAttemptAt, &i.LeaseUntil,
		&i.LastError, &i.LastStatusCode, &i.CreatedAt, &i.DeliveredAt, &i.DeadAt,
		&i.TimeoutMs,
	)
	return i, err
}

const listDueCallbackDeliveriesForEndpointForClaim = `-- name: ListDueCallbackDeliveriesForEndpointForClaim :many
SELECT d.id, d.tenant_id, d.endpoint_id, d.request_id, d.event, d.dedupe_key,
       d.payload, d.status, d.attempts, d.next_attempt_at, d.lease_until,
       d.last_error, d.last_status_code, d.created_at, d.delivered_at, d.dead_at,
       COALESCE(e.timeout_ms, 10000)::int AS timeout_ms
FROM vela.callback_deliveries d
LEFT JOIN vela.callback_endpoints e ON e.id = d.endpoint_id
WHERE d.endpoint_id = $1
  AND d.status IN ('pending', 'delivering')
  AND d.next_attempt_at <= clock_timestamp()
  AND (d.lease_until IS NULL OR d.lease_until < clock_timestamp())
ORDER BY d.next_attempt_at, d.id
FOR UPDATE OF d SKIP LOCKED
LIMIT $2
`

type ListDueCallbackDeliveriesForEndpointForClaimParams struct {
	EndpointID uuid.UUID `json:"endpoint_id"`
	ClaimLimit int32     `json:"claim_limit"`
}

func (q *Queries) ListDueCallbackDeliveriesForEndpointForClaim(ctx context.Context, arg ListDueCallbackDeliveriesForEndpointForClaimParams) ([]CallbackDeliveryRow, error) {
	rows, err := q.db.Query(ctx, listDueCallbackDeliveriesForEndpointForClaim, arg.EndpointID, arg.ClaimLimit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	items := []CallbackDeliveryRow{}
	for rows.Next() {
		item, err := scanCallbackDeliveryRow(rows)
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

const listDueCallbackDeliveriesWithoutEndpointForClaim = `-- name: ListDueCallbackDeliveriesWithoutEndpointForClaim :many
SELECT d.id, d.tenant_id, d.endpoint_id, d.request_id, d.event, d.dedupe_key,
       d.payload, d.status, d.attempts, d.next_attempt_at, d.lease_until,
       d.last_error, d.last_status_code, d.created_at, d.delivered_at, d.dead_at,
       10000::int AS timeout_ms
FROM vela.callback_deliveries d
WHERE d.endpoint_id IS NULL
  AND d.status IN ('pending', 'delivering')
  AND d.next_attempt_at <= clock_timestamp()
  AND (d.lease_until IS NULL OR d.lease_until < clock_timestamp())
ORDER BY d.next_attempt_at, d.id
FOR UPDATE OF d SKIP LOCKED
LIMIT $1
`

type ListDueCallbackDeliveriesWithoutEndpointForClaimParams struct {
	ClaimLimit int32 `json:"claim_limit"`
}

func (q *Queries) ListDueCallbackDeliveriesWithoutEndpointForClaim(ctx context.Context, arg ListDueCallbackDeliveriesWithoutEndpointForClaimParams) ([]CallbackDeliveryRow, error) {
	rows, err := q.db.Query(ctx, listDueCallbackDeliveriesWithoutEndpointForClaim, arg.ClaimLimit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	items := []CallbackDeliveryRow{}
	for rows.Next() {
		item, err := scanCallbackDeliveryRow(rows)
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

const reclaimExpiredCallbackDelivery = `-- name: ReclaimExpiredCallbackDelivery :one
UPDATE vela.callback_deliveries
SET attempts = attempts + 1,
    last_error = 'timeout',
    status = CASE WHEN attempts + 1 >= $3 THEN 'dead' ELSE 'delivering' END,
    lease_until = CASE
        WHEN attempts + 1 >= $3 THEN NULL
        ELSE clock_timestamp() + make_interval(secs => ($2::double precision / 1000.0))
    END,
    dead_at = CASE
        WHEN attempts + 1 >= $3 THEN clock_timestamp()
        ELSE NULL
    END
WHERE id = $1 AND status = 'delivering'
RETURNING status, attempts, lease_until
`

type ReclaimExpiredCallbackDeliveryParams struct {
	ID          uuid.UUID `json:"id"`
	LeaseMillis int64     `json:"lease_millis"`
	MaxAttempts int32     `json:"max_attempts"`
}

type ReclaimExpiredCallbackDeliveryRow struct {
	Status     string             `json:"status"`
	Attempts   int32              `json:"attempts"`
	LeaseUntil pgtype.Timestamptz `json:"lease_until"`
}

func (q *Queries) ReclaimExpiredCallbackDelivery(ctx context.Context, arg ReclaimExpiredCallbackDeliveryParams) (ReclaimExpiredCallbackDeliveryRow, error) {
	row := q.db.QueryRow(ctx, reclaimExpiredCallbackDelivery, arg.ID, arg.LeaseMillis, arg.MaxAttempts)
	var i ReclaimExpiredCallbackDeliveryRow
	err := row.Scan(&i.Status, &i.Attempts, &i.LeaseUntil)
	return i, err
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

// --- Batch 5.2c delivery listing and dead-letter redrive queries ---

const callbackDeliverySummaryColumns = `id, endpoint_id, request_id, event, status, attempts,
       last_error, last_status_code, created_at, delivered_at, dead_at`

const listCallbackDeliveries = `-- name: ListCallbackDeliveries :many
SELECT ` + callbackDeliverySummaryColumns + `
FROM vela.callback_deliveries
WHERE tenant_id = $1
  AND ($2::text IS NULL OR status = $2::text)
  AND ($3::uuid IS NULL OR request_id = $3::uuid)
  AND ($4::uuid IS NULL OR endpoint_id = $4::uuid)
  AND ($5::text IS NULL OR event = $5::text)
  AND (created_at, id) < (
      COALESCE($6::timestamptz, 'infinity'::timestamptz),
      COALESCE($7::uuid, 'ffffffff-ffff-ffff-ffff-ffffffffffff'::uuid)
  )
ORDER BY created_at DESC, id DESC
LIMIT $8::int
`

type ListCallbackDeliveriesParams struct {
	TenantID        string             `json:"tenant_id"`
	Status          pgtype.Text        `json:"status"`
	RequestID       uuid.NullUUID      `json:"request_id"`
	EndpointID      uuid.NullUUID      `json:"endpoint_id"`
	Event           pgtype.Text        `json:"event"`
	CursorCreatedAt pgtype.Timestamptz `json:"cursor_created_at"`
	CursorID        uuid.NullUUID      `json:"cursor_id"`
	LimitCount      int32              `json:"limit_count"`
}

func scanCallbackDeliverySummary(row interface{ Scan(...any) error }) (VelaCallbackDelivery, error) {
	var i VelaCallbackDelivery
	err := row.Scan(
		&i.ID, &i.EndpointID, &i.RequestID, &i.Event, &i.Status, &i.Attempts,
		&i.LastError, &i.LastStatusCode, &i.CreatedAt, &i.DeliveredAt, &i.DeadAt,
	)
	return i, err
}

func (q *Queries) ListCallbackDeliveries(ctx context.Context, arg ListCallbackDeliveriesParams) ([]VelaCallbackDelivery, error) {
	rows, err := q.db.Query(ctx, listCallbackDeliveries,
		arg.TenantID, arg.Status, arg.RequestID, arg.EndpointID, arg.Event,
		arg.CursorCreatedAt, arg.CursorID, arg.LimitCount,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	items := []VelaCallbackDelivery{}
	for rows.Next() {
		item, err := scanCallbackDeliverySummary(rows)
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

const getCallbackDeliveryForRedrive = `-- name: GetCallbackDeliveryForRedrive :one
SELECT d.id, d.endpoint_id, d.request_id, d.event, d.status, d.attempts,
       d.last_error, d.last_status_code, d.created_at, d.delivered_at, d.dead_at,
       (e.id IS NOT NULL)::boolean AS endpoint_exists,
       COALESCE(e.enabled, false)::boolean AS endpoint_enabled
FROM vela.callback_deliveries d
LEFT JOIN vela.callback_endpoints e
  ON e.id = d.endpoint_id AND e.tenant_id = d.tenant_id
WHERE d.tenant_id = $1 AND d.id = $2
FOR UPDATE OF d
`

type GetCallbackDeliveryForRedriveParams struct {
	TenantID   string    `json:"tenant_id"`
	DeliveryID uuid.UUID `json:"delivery_id"`
}

type GetCallbackDeliveryForRedriveRow struct {
	VelaCallbackDelivery
	EndpointExists  bool `json:"endpoint_exists"`
	EndpointEnabled bool `json:"endpoint_enabled"`
}

func (q *Queries) GetCallbackDeliveryForRedrive(ctx context.Context, arg GetCallbackDeliveryForRedriveParams) (GetCallbackDeliveryForRedriveRow, error) {
	row := q.db.QueryRow(ctx, getCallbackDeliveryForRedrive, arg.TenantID, arg.DeliveryID)
	var i GetCallbackDeliveryForRedriveRow
	err := row.Scan(
		&i.ID, &i.EndpointID, &i.RequestID, &i.Event, &i.Status, &i.Attempts,
		&i.LastError, &i.LastStatusCode, &i.CreatedAt, &i.DeliveredAt, &i.DeadAt,
		&i.EndpointExists, &i.EndpointEnabled,
	)
	return i, err
}

const redriveCallbackDelivery = `-- name: RedriveCallbackDelivery :one
UPDATE vela.callback_deliveries
SET status = 'pending',
    attempts = 0,
    next_attempt_at = clock_timestamp(),
    lease_until = NULL,
    last_error = NULL,
    last_status_code = NULL,
    delivered_at = NULL,
    dead_at = NULL
WHERE tenant_id = $1
  AND id = $2
  AND status = 'dead'
RETURNING ` + callbackDeliverySummaryColumns + `
`

type RedriveCallbackDeliveryParams struct {
	TenantID   string    `json:"tenant_id"`
	DeliveryID uuid.UUID `json:"delivery_id"`
}

func (q *Queries) RedriveCallbackDelivery(ctx context.Context, arg RedriveCallbackDeliveryParams) (VelaCallbackDelivery, error) {
	row := q.db.QueryRow(ctx, redriveCallbackDelivery, arg.TenantID, arg.DeliveryID)
	return scanCallbackDeliverySummary(row)
}
