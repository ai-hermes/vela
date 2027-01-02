-- name: OpenEventWait :one
INSERT INTO vela.request_waits
    (tenant_id, agent_id, subject_type, request_uuid, submission_id, pending_id,
     kind, name, call_id, display, route, state, deadline_at)
SELECT $1, $2, 'submission_input', $3, $4, $5, 'event', $6, $7, $8, $9, 'open', $10
WHERE NOT EXISTS (SELECT FROM vela.request_waits
    WHERE request_uuid = $3 AND pending_id = $5 AND subject_type = 'submission_input' AND state = 'void')
ON CONFLICT (request_uuid, pending_id) WHERE subject_type = 'submission_input' AND state <> 'void' DO NOTHING
RETURNING id;

-- name: ListOpenWebhookEventWaitRequests :many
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
ORDER BY w.request_uuid;

-- name: ResolveWebhookEventWaits :many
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
RETURNING id, tenant_id, agent_id, request_uuid, submission_id, pending_id, kind, name, child_request_id;
