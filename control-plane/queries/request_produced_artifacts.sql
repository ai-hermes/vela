-- name: GetRequestProducedArtifacts :one
SELECT artifacts FROM vela.request_produced_artifacts
WHERE request_id = $1 AND tenant_id = $2;

-- name: SetRequestProducedArtifacts :exec
INSERT INTO vela.request_produced_artifacts (request_id, tenant_id, artifacts)
VALUES ($1, $2, $3)
ON CONFLICT (request_id) DO UPDATE SET artifacts = EXCLUDED.artifacts;
