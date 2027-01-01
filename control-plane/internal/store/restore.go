package store

import (
	"context"
	"errors"
	"strings"

	"github.com/ai-hermes/vela/control-plane/internal/audit"
	"github.com/ai-hermes/vela/control-plane/internal/db"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

// RestoreConfigRevision returns the copy and whether this request created it.
func (s *Store) RestoreConfigRevision(ctx context.Context, tenant string, agent uuid.UUID, source, principal string, key uuid.UUID) (result domain.ConfigRevision, inserted bool, restoreErr error) {
	var zero domain.ConfigRevision
	if strings.TrimSpace(principal) == "" {
		return zero, false, domain.ErrApprovalPrincipal
	}
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return zero, false, err
	}
	const event = "config_revision.restore"
	var scoped bool
	defer func() {
		_ = tx.Rollback(ctx)
		if scoped && restoreErr != nil {
			s.RecordAdminAuditFailure(ctx, tenant, event, principal, map[string]any{"agentId": agent, "restoredFrom": source})
		}
	}()
	q := s.queries.WithTx(tx)
	if _, err := q.LockAgentForUpdate(ctx, db.LockAgentForUpdateParams{TenantID: tenant, ID: agent}); err != nil {
		return zero, false, err
	}
	src, err := q.GetConfigRevision(ctx, db.GetConfigRevisionParams{TenantID: tenant, AgentID: agent, RevisionID: source})
	if err != nil {
		return zero, false, err
	}
	scoped = true
	var id, from, creator string
	err = tx.QueryRow(ctx, `
		SELECT revision_id, restored_from_revision_id, created_by FROM vela.agent_config_revisions
		WHERE tenant_id=$1 AND agent_id=$2 AND restore_idempotency_key=$3`,
		tenant, agent, key).Scan(&id, &from, &creator)
	created := errors.Is(err, pgx.ErrNoRows)
	switch {
	case created:
		if src.Status != domain.ConfigRevisionStatusArchived || !src.ActivatedAt.Valid {
			return zero, false, domain.ErrRestoreSource
		}
		// No trusted exemption policy exists yet. Require a second admin.
		for {
			id = "rev_" + strings.ReplaceAll(uuid.NewString(), "-", "")
			tag, err := tx.Exec(ctx, `
				INSERT INTO vela.agent_config_revisions
					(tenant_id, agent_id, revision_id, digest, status, config, canonical_config,
					 created_by, restored_from_revision_id, restore_idempotency_key)
				SELECT tenant_id, agent_id, $4, digest, 'pending_approval', config, canonical_config,
				       $5, revision_id, $6
				FROM vela.agent_config_revisions
				WHERE tenant_id=$1 AND agent_id=$2 AND revision_id=$3
				ON CONFLICT (tenant_id, agent_id, revision_id) DO NOTHING`,
				tenant, agent, source, id, principal, key)
			if err != nil {
				return zero, false, err
			}
			if tag.RowsAffected() == 1 {
				break
			}
		}
		if _, err := tx.Exec(ctx, `
			INSERT INTO vela.agent_config_aliases (tenant_id, agent_id, revision_id, alias, target_agent_id)
			SELECT tenant_id, agent_id, $4, alias, target_agent_id FROM vela.agent_config_aliases
			WHERE tenant_id=$1 AND agent_id=$2 AND revision_id=$3`, tenant, agent, source, id); err != nil {
			return zero, false, err
		}
	case err != nil:
		return zero, false, err
	case from != source || creator != principal:
		return zero, false, domain.ErrRestoreConflict
	}
	row, err := q.GetConfigRevision(ctx, db.GetConfigRevisionParams{TenantID: tenant, AgentID: agent, RevisionID: id})
	if err != nil {
		return zero, false, err
	}
	revision, err := configRevisionFromDB(row)
	if err != nil {
		return zero, false, err
	}
	revision.Aliases, err = listAliasesWith(ctx, q, tenant, agent, id)
	if err != nil {
		return zero, false, err
	}
	if created && s.businessAudit {
		if err := s.enqueueAdminAudit(ctx, tx, tenant, event, audit.ResultSuccess, principal,
			map[string]any{"agentId": agent, "revisionId": id, "restoredFrom": source}); err != nil {
			return zero, false, err
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return zero, false, err
	}
	return revision, created, nil
}
