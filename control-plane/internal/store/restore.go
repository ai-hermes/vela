package store

import (
	"context"
	"encoding/json"
	"errors"
	"strings"

	"github.com/ai-hermes/vela/control-plane/internal/audit"
	"github.com/ai-hermes/vela/control-plane/internal/db"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

// RestoreConfigRevision returns the copy and whether this request created it.
func (s *Store) RestoreConfigRevision(ctx context.Context, tenant string, agent uuid.UUID, source, principal string, key uuid.UUID) (domain.ConfigRevision, bool, error) {
	var zero domain.ConfigRevision
	if strings.TrimSpace(principal) == "" {
		return zero, false, domain.ErrApprovalPrincipal
	}
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return zero, false, err
	}
	defer tx.Rollback(ctx)
	q := s.queries.WithTx(tx)
	if _, err := q.LockAgentForUpdate(ctx, db.LockAgentForUpdateParams{TenantID: tenant, ID: agent}); err != nil {
		return zero, false, err
	}
	src, err := q.GetConfigRevision(ctx, db.GetConfigRevisionParams{TenantID: tenant, AgentID: agent, RevisionID: source})
	if err != nil {
		return zero, false, err
	}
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
	if created {
		attrs, err := json.Marshal(map[string]string{
			"agentId": agent.String(), "revisionId": id, "restoredFrom": source,
		})
		if err != nil {
			return zero, false, err
		}
		if err := EnqueueAuditEvent(ctx, tx, "config_revision.restore:"+revision.ID.String(), AuditEvent{
			TenantID: &tenant, Event: "config_revision.restore", Result: audit.ResultSuccess, Actor: principal, Attrs: attrs,
		}); err != nil {
			return zero, false, err
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return zero, false, err
	}
	return revision, created, nil
}
