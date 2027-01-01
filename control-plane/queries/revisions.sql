-- name: InsertConfigRevision :one
INSERT INTO vela.agent_config_revisions
    (tenant_id, agent_id, revision_id, digest, status, config, canonical_config, created_by)
VALUES ($1, $2, $3, $4, $5, convert_from($6::bytea, 'UTF8')::jsonb, $6::bytea, $7)
RETURNING id, tenant_id, agent_id, revision_id, digest, status, canonical_config AS config, created_by,
          created_at, updated_at, activated_at, rejected_reason, rejected_at, archived_at,
          materialized_at, materialized_skills, restored_from_revision_id;

-- name: InsertSubagentAlias :exec
INSERT INTO vela.agent_config_aliases
    (tenant_id, agent_id, revision_id, alias, target_agent_id)
VALUES ($1, $2, $3, $4, $5);

-- name: GetConfigRevision :one
SELECT id, tenant_id, agent_id, revision_id, digest, status, canonical_config AS config, created_by,
       created_at, updated_at, activated_at, rejected_reason, rejected_at, archived_at,
       materialized_at, materialized_skills, restored_from_revision_id
FROM vela.agent_config_revisions
WHERE tenant_id = $1 AND agent_id = $2 AND revision_id = $3;

-- name: GetConfigRevisionForUpdate :one
SELECT id, tenant_id, agent_id, revision_id, digest, status, canonical_config AS config, created_by,
       created_at, updated_at, activated_at, rejected_reason, rejected_at, archived_at,
       materialized_at, materialized_skills, restored_from_revision_id
FROM vela.agent_config_revisions
WHERE tenant_id = $1 AND agent_id = $2 AND revision_id = $3
FOR UPDATE;

-- name: GetActiveConfigRevision :one
SELECT id, tenant_id, agent_id, revision_id, digest, status, canonical_config AS config, created_by,
       created_at, updated_at, activated_at, rejected_reason, rejected_at, archived_at,
       materialized_at, materialized_skills, restored_from_revision_id
FROM vela.agent_config_revisions
WHERE tenant_id = $1 AND agent_id = $2 AND status = 'active';

-- name: ListConfigRevisions :many
SELECT id, tenant_id, agent_id, revision_id, digest, status, canonical_config AS config, created_by,
       created_at, updated_at, activated_at, rejected_reason, rejected_at, archived_at,
       materialized_at, materialized_skills, restored_from_revision_id
FROM vela.agent_config_revisions
WHERE tenant_id = $1 AND agent_id = $2
  AND ($3::timestamptz IS NULL OR (created_at, id) < ($3::timestamptz, $4::uuid))
ORDER BY created_at DESC, id DESC
LIMIT $5;

-- name: ListSubagentAliases :many
SELECT alias, target_agent_id
FROM vela.agent_config_aliases
WHERE tenant_id = $1 AND agent_id = $2 AND revision_id = $3
ORDER BY alias;

-- name: ListSubagentAliasesForRevisions :many
SELECT revision_id, alias, target_agent_id
FROM vela.agent_config_aliases
WHERE tenant_id = $1 AND agent_id = $2 AND revision_id = ANY($3::text[])
ORDER BY revision_id, alias;

-- name: CountTenantAgentsByIDs :one
SELECT count(*)::integer
FROM vela.agents
WHERE tenant_id = $1 AND id = ANY($2::uuid[]);

-- name: ArchiveActiveConfigRevision :execrows
UPDATE vela.agent_config_revisions
SET status = 'archived',
    archived_at = clock_timestamp(),
    updated_at = clock_timestamp()
WHERE tenant_id = $1 AND agent_id = $2 AND status = 'active';

-- name: ActivateConfigRevision :one
UPDATE vela.agent_config_revisions
SET status = 'active',
    activated_at = clock_timestamp(),
    updated_at = clock_timestamp(),
    materialized_at = CASE WHEN $4::bytea IS NOT NULL THEN clock_timestamp() ELSE materialized_at END,
    materialized_skills = COALESCE(convert_from($4::bytea, 'UTF8')::jsonb, materialized_skills)
WHERE tenant_id = $1 AND agent_id = $2 AND revision_id = $3
  AND status IN ('draft', 'pending_approval')
RETURNING id, tenant_id, agent_id, revision_id, digest, status, canonical_config AS config, created_by,
          created_at, updated_at, activated_at, rejected_reason, rejected_at, archived_at,
          materialized_at, materialized_skills, restored_from_revision_id;

-- name: RejectConfigRevision :one
UPDATE vela.agent_config_revisions
SET status = 'rejected',
    rejected_reason = $4,
    rejected_at = clock_timestamp(),
    updated_at = clock_timestamp()
WHERE tenant_id = $1 AND agent_id = $2 AND revision_id = $3
  AND status IN ('draft', 'pending_approval')
RETURNING id, tenant_id, agent_id, revision_id, digest, status, canonical_config AS config, created_by,
          created_at, updated_at, activated_at, rejected_reason, rejected_at, archived_at,
          materialized_at, materialized_skills, restored_from_revision_id;

-- name: ArchiveConfigRevision :one
UPDATE vela.agent_config_revisions
SET status = 'archived',
    archived_at = clock_timestamp(),
    updated_at = clock_timestamp()
WHERE tenant_id = $1 AND agent_id = $2 AND revision_id = $3
  AND status IN ('draft', 'pending_approval', 'active', 'rejected')
RETURNING id, tenant_id, agent_id, revision_id, digest, status, canonical_config AS config, created_by,
          created_at, updated_at, activated_at, rejected_reason, rejected_at, archived_at,
          materialized_at, materialized_skills, restored_from_revision_id;

-- name: ResolveActiveSubagentAlias :one
SELECT a.target_agent_id
FROM vela.agent_config_aliases a
JOIN vela.agent_config_revisions r
  ON r.tenant_id = a.tenant_id AND r.agent_id = a.agent_id AND r.revision_id = a.revision_id
WHERE r.tenant_id = $1 AND r.agent_id = $2 AND r.status = 'active' AND a.alias = $3;

-- name: HasActiveConfigRevision :one
SELECT EXISTS (
    SELECT 1 FROM vela.agent_config_revisions
    WHERE tenant_id = $1 AND agent_id = $2 AND status = 'active'
)::boolean;
