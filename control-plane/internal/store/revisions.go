package store

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"

	"github.com/ai-hermes/vela/control-plane/internal/audit"
	"github.com/ai-hermes/vela/control-plane/internal/db"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"
)

// CreateConfigRevision validates, canonicalizes and stores a new immutable
// revision snapshot (initial status draft or pending_approval) plus its
// normalized subagent alias rows.
func (s *Store) CreateConfigRevision(ctx context.Context, tenantID string, agentID uuid.UUID, revisionID string, rawConfig json.RawMessage, createdBy string, requireApproval bool) (domain.ConfigRevision, error) {
	if strings.TrimSpace(createdBy) == "" || len(createdBy) > 200 {
		return domain.ConfigRevision{}, fmt.Errorf("%w: createdBy is required", domain.ErrInvalidConfig)
	}
	if _, err := s.queries.GetAgent(ctx, db.GetAgentParams{TenantID: tenantID, ID: agentID}); err != nil {
		return domain.ConfigRevision{}, err
	}
	normalized, err := domain.NormalizeAgentConfig(rawConfig, agentID)
	if err != nil {
		return domain.ConfigRevision{}, err
	}
	if len(normalized.Aliases) > 0 {
		targetIDs := make([]uuid.UUID, 0, len(normalized.Aliases))
		seen := make(map[uuid.UUID]struct{}, len(normalized.Aliases))
		for _, targetID := range normalized.Aliases {
			if _, ok := seen[targetID]; ok {
				continue
			}
			seen[targetID] = struct{}{}
			targetIDs = append(targetIDs, targetID)
		}
		count, err := s.queries.CountTenantAgentsByIDs(ctx, db.CountTenantAgentsByIDsParams{
			TenantID: tenantID, AgentIDs: targetIDs,
		})
		if err != nil {
			return domain.ConfigRevision{}, err
		}
		if int(count) != len(targetIDs) {
			return domain.ConfigRevision{}, fmt.Errorf("%w: alias target agent does not exist in tenant", domain.ErrInvalidAlias)
		}
	}
	revisionID = strings.TrimSpace(revisionID)
	if revisionID == "" {
		revisionID = "rev_" + strings.ReplaceAll(uuid.NewString(), "-", "")
	}
	if !domain.ValidRevisionID(revisionID) {
		return domain.ConfigRevision{}, fmt.Errorf("%w: revisionId must match [A-Za-z0-9][A-Za-z0-9._-]{0,127} and must not be \"active\"", domain.ErrInvalidRevisionID)
	}
	status := domain.ConfigRevisionStatusDraft
	if requireApproval {
		status = domain.ConfigRevisionStatusPendingApproval
	}
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return domain.ConfigRevision{}, err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	q := s.queries.WithTx(tx)
	row, err := q.InsertConfigRevision(ctx, db.InsertConfigRevisionParams{
		TenantID: tenantID, AgentID: agentID, RevisionID: revisionID,
		Digest: normalized.Digest, Status: status, Config: normalized.Canonical, CreatedBy: createdBy,
	})
	if err != nil {
		return domain.ConfigRevision{}, configRevisionWriteError(err)
	}
	aliasNames := make([]string, 0, len(normalized.Aliases))
	for alias := range normalized.Aliases {
		aliasNames = append(aliasNames, alias)
	}
	sort.Strings(aliasNames)
	for _, alias := range aliasNames {
		if err := q.InsertSubagentAlias(ctx, db.InsertSubagentAliasParams{
			TenantID: tenantID, AgentID: agentID, RevisionID: revisionID,
			Alias: alias, TargetAgentID: normalized.Aliases[alias],
		}); err != nil {
			return domain.ConfigRevision{}, configRevisionWriteError(err)
		}
	}
	revision, err := configRevisionFromDB(row)
	if err != nil {
		return domain.ConfigRevision{}, err
	}
	if len(aliasNames) > 0 {
		revision.Aliases = aliasesFromMap(aliasNames, normalized.Aliases)
	}
	if err := tx.Commit(ctx); err != nil {
		return domain.ConfigRevision{}, err
	}
	return revision, nil
}

func aliasesFromMap(names []string, aliases map[string]uuid.UUID) []domain.SubagentAlias {
	result := make([]domain.SubagentAlias, 0, len(names))
	for _, alias := range names {
		result = append(result, domain.SubagentAlias{Alias: alias, TargetAgentID: aliases[alias]})
	}
	return result
}

func configRevisionWriteError(err error) error {
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		switch pgErr.Code {
		case "23505":
			return fmt.Errorf("%w: revisionId already exists", domain.ErrConfigConflict)
		case "23503":
			return fmt.Errorf("%w: referenced agent does not exist in tenant", domain.ErrInvalidAlias)
		case "23514", "22P02":
			return fmt.Errorf("%w: database rejected revision fields", domain.ErrInvalidConfig)
		}
	}
	return err
}

func (s *Store) GetConfigRevision(ctx context.Context, tenantID string, agentID uuid.UUID, revisionID string) (domain.ConfigRevision, error) {
	row, err := s.queries.GetConfigRevision(ctx, db.GetConfigRevisionParams{
		TenantID: tenantID, AgentID: agentID, RevisionID: revisionID,
	})
	if err != nil {
		return domain.ConfigRevision{}, err
	}
	revision, err := configRevisionFromDB(row)
	if err != nil {
		return domain.ConfigRevision{}, err
	}
	aliases, err := s.ListSubagentAliases(ctx, tenantID, agentID, revisionID)
	if err != nil {
		return domain.ConfigRevision{}, err
	}
	if len(aliases) > 0 {
		revision.Aliases = aliases
	}
	return revision, nil
}

func (s *Store) GetActiveConfigRevision(ctx context.Context, tenantID string, agentID uuid.UUID) (domain.ConfigRevision, error) {
	row, err := s.queries.GetActiveConfigRevision(ctx, db.GetActiveConfigRevisionParams{
		TenantID: tenantID, AgentID: agentID,
	})
	if err != nil {
		return domain.ConfigRevision{}, err
	}
	revision, err := configRevisionFromDB(row)
	if err != nil {
		return domain.ConfigRevision{}, err
	}
	aliases, err := s.ListSubagentAliases(ctx, tenantID, agentID, revision.RevisionID)
	if err != nil {
		return domain.ConfigRevision{}, err
	}
	if len(aliases) > 0 {
		revision.Aliases = aliases
	}
	return revision, nil
}

// ListConfigRevisions returns revisions ordered newest first with keyset
// pagination and loads aliases in one batched query.
func (s *Store) ListConfigRevisions(ctx context.Context, tenantID string, agentID uuid.UUID, filter domain.ConfigRevisionFilter, limit int) ([]domain.ConfigRevision, error) {
	if _, err := s.queries.GetAgent(ctx, db.GetAgentParams{TenantID: tenantID, ID: agentID}); err != nil {
		return nil, err
	}
	params := db.ListConfigRevisionsParams{
		TenantID: tenantID, AgentID: agentID, LimitCount: int32(limit),
	}
	if filter.CursorTime != nil {
		params.CursorCreatedAt = pgtype.Timestamptz{Time: *filter.CursorTime, Valid: true}
	}
	if filter.CursorID != nil {
		params.CursorID = uuid.NullUUID{UUID: *filter.CursorID, Valid: true}
	}
	rows, err := s.queries.ListConfigRevisions(ctx, params)
	if err != nil {
		return nil, err
	}
	revisions := make([]domain.ConfigRevision, 0, len(rows))
	if len(rows) == 0 {
		return revisions, nil
	}
	revisionIDs := make([]string, 0, len(rows))
	for _, row := range rows {
		revision, err := configRevisionFromDB(row)
		if err != nil {
			return nil, err
		}
		revisions = append(revisions, revision)
		revisionIDs = append(revisionIDs, revision.RevisionID)
	}
	aliasRows, err := s.queries.ListSubagentAliasesForRevisions(ctx, db.ListSubagentAliasesForRevisionsParams{
		TenantID: tenantID, AgentID: agentID, RevisionIds: revisionIDs,
	})
	if err != nil {
		return nil, err
	}
	byRevision := make(map[string][]domain.SubagentAlias, len(revisions))
	for _, row := range aliasRows {
		byRevision[row.RevisionID] = append(byRevision[row.RevisionID], domain.SubagentAlias{
			Alias: row.Alias, TargetAgentID: row.TargetAgentID,
		})
	}
	for i := range revisions {
		if aliases := byRevision[revisions[i].RevisionID]; len(aliases) > 0 {
			revisions[i].Aliases = aliases
		}
	}
	return revisions, nil
}

// ActivateConfigRevision atomically archives the current active revision (if
// any) and activates the target draft/pending_approval revision. Skills must
// already be materialized read-only when the config declares any. A
// pending_approval revision requires a non-empty approver principal distinct
// from created_by.
func (s *Store) ActivateConfigRevision(ctx context.Context, tenantID string, agentID uuid.UUID, revisionID, approver string, materialized *domain.ConfigMaterialization) (domain.ConfigRevision, error) {
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return domain.ConfigRevision{}, err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	q := s.queries.WithTx(tx)
	if _, err := q.LockAgentForUpdate(ctx, db.LockAgentForUpdateParams{TenantID: tenantID, ID: agentID}); err != nil {
		return domain.ConfigRevision{}, err
	}
	current, err := q.GetConfigRevisionForUpdate(ctx, db.GetConfigRevisionForUpdateParams{
		TenantID: tenantID, AgentID: agentID, RevisionID: revisionID,
	})
	if err != nil {
		return domain.ConfigRevision{}, err
	}
	if strings.TrimSpace(approver) == "" {
		return domain.ConfigRevision{}, domain.ErrApprovalPrincipal
	}
	if current.Status == domain.ConfigRevisionStatusPendingApproval && approver == current.CreatedBy {
		return domain.ConfigRevision{}, domain.ErrApprovalPrincipal
	}
	if current.Status != domain.ConfigRevisionStatusDraft && current.Status != domain.ConfigRevisionStatusPendingApproval {
		return domain.ConfigRevision{}, fmt.Errorf("%w: cannot activate revision in status %s", domain.ErrConfigTransition, current.Status)
	}
	config, err := domain.DecodeAgentConfig(current.Config)
	if err != nil {
		return domain.ConfigRevision{}, fmt.Errorf("stored config is invalid: %w", err)
	}
	afterBudget, err := parseRevisionRunBudget(config.RunBudget)
	if err != nil {
		return domain.ConfigRevision{}, fmt.Errorf("stored config is invalid: %w", err)
	}
	// No harness implements either run budget mode yet.
	if len(config.RunBudget) != 0 {
		return domain.ConfigRevision{}, fmt.Errorf("%w: harness does not support run budgets", domain.ErrInvalidConfig)
	}
	beforeBudget, err := activeRevisionBudget(ctx, q, tenantID, agentID)
	if err != nil {
		return domain.ConfigRevision{}, err
	}
	if len(config.Skills) > 0 && (materialized == nil || len(materialized.Skills) == 0) {
		return domain.ConfigRevision{}, domain.ErrSkillsNotMaterialized
	}
	if materialized != nil && materialized.ReadyBundle != nil {
		if err := lockReadyConfigBundle(ctx, tx, tenantID, current.Digest, *materialized.ReadyBundle); err != nil {
			return domain.ConfigRevision{}, err
		}
	}
	if _, err := q.ArchiveActiveConfigRevision(ctx, db.ArchiveActiveConfigRevisionParams{
		TenantID: tenantID, AgentID: agentID,
	}); err != nil {
		return domain.ConfigRevision{}, err
	}
	params := db.ActivateConfigRevisionParams{
		TenantID: tenantID, AgentID: agentID, RevisionID: revisionID,
	}
	if materialized != nil && len(materialized.Skills) > 0 {
		raw, err := json.Marshal(materialized.Skills)
		if err != nil {
			return domain.ConfigRevision{}, err
		}
		params.MaterializedSkills = raw
	}
	row, err := q.ActivateConfigRevision(ctx, params)
	if errors.Is(err, pgx.ErrNoRows) {
		return domain.ConfigRevision{}, fmt.Errorf("%w: revision changed concurrently", domain.ErrConfigTransition)
	}
	if err != nil {
		return domain.ConfigRevision{}, configRevisionWriteError(err)
	}
	revision, err := configRevisionFromDB(row)
	if err != nil {
		return domain.ConfigRevision{}, err
	}
	aliases, err := listAliasesWith(ctx, q, tenantID, agentID, revisionID)
	if err != nil {
		return domain.ConfigRevision{}, err
	}
	if len(aliases) > 0 {
		revision.Aliases = aliases
	}
	if s.businessAudit {
		const event = "config_revision.activate"
		var decisions []domain.SkillLicenseAuditDecision
		if materialized != nil {
			decisions = materialized.SkillLicenseDecisions
		}
		attrs := SkillLicenseAuditAttrs(agentID, domain.ConfigReference{RevisionID: revisionID, Digest: revision.Digest}, decisions)
		if err := s.enqueueAdminAuditWithSource(ctx, tx, event+":"+revision.ID.String(), tenantID, event, audit.ResultSuccess, approver, attrs); err != nil {
			return domain.ConfigRevision{}, err
		}
		if err := s.enqueueRunBudgetAudit(ctx, tx, tenantID, agentID, revisionID, approver, beforeBudget, afterBudget); err != nil {
			return domain.ConfigRevision{}, err
		}
	}
	if err := tx.Commit(ctx); err != nil {
		if s.businessAudit {
			s.reportBusinessAuditFailure("config_revision.activate")
		}
		return domain.ConfigRevision{}, err
	}
	return revision, nil
}

func (s *Store) RejectConfigRevision(ctx context.Context, tenantID string, agentID uuid.UUID, revisionID, reason string, principal ...string) (result domain.ConfigRevision, opErr error) {
	actor := ""
	if len(principal) > 0 {
		actor = principal[0]
	}
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return domain.ConfigRevision{}, err
	}
	scoped := false
	beforeStatus := ""
	defer func() {
		_ = tx.Rollback(ctx)
		if scoped && opErr != nil {
			s.RecordAdminAuditFailure(ctx, tenantID, auditEventConfigRevisionReject, actor,
				map[string]any{"agentId": agentID, "revisionId": revisionID, "beforeStatus": beforeStatus, "reason_length": len(reason)})
		}
	}()
	q := s.queries.WithTx(tx)
	if _, err := q.LockAgentForUpdate(ctx, db.LockAgentForUpdateParams{TenantID: tenantID, ID: agentID}); err != nil {
		return domain.ConfigRevision{}, err
	}
	current, err := q.GetConfigRevisionForUpdate(ctx, db.GetConfigRevisionForUpdateParams{
		TenantID: tenantID, AgentID: agentID, RevisionID: revisionID,
	})
	if err != nil {
		return domain.ConfigRevision{}, err
	}
	scoped = true
	beforeStatus = current.Status
	if len(reason) > domain.MaxRejectedReasonLength {
		return domain.ConfigRevision{}, fmt.Errorf("%w: rejected reason exceeds %d bytes", domain.ErrInvalidConfig, domain.MaxRejectedReasonLength)
	}
	if current.Status != domain.ConfigRevisionStatusDraft && current.Status != domain.ConfigRevisionStatusPendingApproval {
		return domain.ConfigRevision{}, fmt.Errorf("%w: cannot reject revision in status %s", domain.ErrConfigTransition, current.Status)
	}
	reasonParam := pgtype.Text{}
	if reason != "" {
		reasonParam = pgtype.Text{String: reason, Valid: true}
	}
	row, err := q.RejectConfigRevision(ctx, db.RejectConfigRevisionParams{
		TenantID: tenantID, AgentID: agentID, RevisionID: revisionID, RejectedReason: reasonParam,
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return domain.ConfigRevision{}, fmt.Errorf("%w: revision changed concurrently", domain.ErrConfigTransition)
	}
	if err != nil {
		return domain.ConfigRevision{}, configRevisionWriteError(err)
	}
	revision, err := configRevisionFromDB(row)
	if err != nil {
		return domain.ConfigRevision{}, err
	}
	aliases, err := listAliasesWith(ctx, q, tenantID, agentID, revisionID)
	if err != nil {
		return domain.ConfigRevision{}, err
	}
	if len(aliases) > 0 {
		revision.Aliases = aliases
	}
	if s.businessAudit {
		if err := s.enqueueAdminAudit(ctx, tx, tenantID, auditEventConfigRevisionReject, audit.ResultSuccess, actor,
			map[string]any{
				"agentId": agentID, "revisionId": revisionID,
				"beforeStatus": beforeStatus, "afterStatus": revision.Status,
				"reason_length": len(reason),
			}); err != nil {
			return domain.ConfigRevision{}, err
		}
	}
	if err := tx.Commit(ctx); err != nil {
		if s.businessAudit {
			s.reportBusinessAuditFailure(auditEventConfigRevisionReject)
		}
		return domain.ConfigRevision{}, err
	}
	return revision, nil
}

func (s *Store) ArchiveConfigRevision(ctx context.Context, tenantID string, agentID uuid.UUID, revisionID string, principal ...string) (result domain.ConfigRevision, opErr error) {
	actor := ""
	if len(principal) > 0 {
		actor = principal[0]
	}
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return domain.ConfigRevision{}, err
	}
	scoped := false
	beforeStatus := ""
	var beforeBudget *domain.RunBudget
	defer func() {
		_ = tx.Rollback(ctx)
		if !scoped || opErr == nil {
			return
		}
		s.RecordAdminAuditFailure(ctx, tenantID, auditEventConfigRevisionArchive, actor,
			map[string]any{"agentId": agentID, "revisionId": revisionID, "beforeStatus": beforeStatus})
		if beforeBudget != nil {
			s.RecordAdminAuditFailure(ctx, tenantID, auditEventAgentRunBudgetUpdate, actor,
				map[string]any{"agentId": agentID, "revisionId": revisionID, "beforeRunBudget": beforeBudget})
		}
	}()
	q := s.queries.WithTx(tx)
	if _, err := q.LockAgentForUpdate(ctx, db.LockAgentForUpdateParams{TenantID: tenantID, ID: agentID}); err != nil {
		return domain.ConfigRevision{}, err
	}
	current, err := q.GetConfigRevisionForUpdate(ctx, db.GetConfigRevisionForUpdateParams{
		TenantID: tenantID, AgentID: agentID, RevisionID: revisionID,
	})
	if err != nil {
		return domain.ConfigRevision{}, err
	}
	scoped = true
	beforeStatus = current.Status
	if current.Status == domain.ConfigRevisionStatusArchived {
		return domain.ConfigRevision{}, fmt.Errorf("%w: revision is already archived", domain.ErrConfigTransition)
	}
	if current.Status == domain.ConfigRevisionStatusActive {
		beforeBudget, err = configRunBudget(current.Config)
		if err != nil {
			return domain.ConfigRevision{}, fmt.Errorf("stored config is invalid: %w", err)
		}
	}
	row, err := q.ArchiveConfigRevision(ctx, db.ArchiveConfigRevisionParams{
		TenantID: tenantID, AgentID: agentID, RevisionID: revisionID,
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return domain.ConfigRevision{}, fmt.Errorf("%w: revision changed concurrently", domain.ErrConfigTransition)
	}
	if err != nil {
		return domain.ConfigRevision{}, configRevisionWriteError(err)
	}
	revision, err := configRevisionFromDB(row)
	if err != nil {
		return domain.ConfigRevision{}, err
	}
	aliases, err := listAliasesWith(ctx, q, tenantID, agentID, revisionID)
	if err != nil {
		return domain.ConfigRevision{}, err
	}
	if len(aliases) > 0 {
		revision.Aliases = aliases
	}
	if s.businessAudit {
		if err := s.enqueueAdminAudit(ctx, tx, tenantID, auditEventConfigRevisionArchive, audit.ResultSuccess, actor,
			map[string]any{
				"agentId": agentID, "revisionId": revisionID,
				"beforeStatus": beforeStatus, "afterStatus": revision.Status,
			}); err != nil {
			return domain.ConfigRevision{}, err
		}
		if err := s.enqueueRunBudgetAudit(ctx, tx, tenantID, agentID, revisionID, actor, beforeBudget, nil); err != nil {
			return domain.ConfigRevision{}, err
		}
	}
	if err := tx.Commit(ctx); err != nil {
		if s.businessAudit {
			s.reportBusinessAuditFailure(auditEventConfigRevisionArchive)
		}
		return domain.ConfigRevision{}, err
	}
	return revision, nil
}

func (s *Store) ListSubagentAliases(ctx context.Context, tenantID string, agentID uuid.UUID, revisionID string) ([]domain.SubagentAlias, error) {
	return listAliasesWith(ctx, s.queries, tenantID, agentID, revisionID)
}

func listAliasesWith(ctx context.Context, q *db.Queries, tenantID string, agentID uuid.UUID, revisionID string) ([]domain.SubagentAlias, error) {
	rows, err := q.ListSubagentAliases(ctx, db.ListSubagentAliasesParams{
		TenantID: tenantID, AgentID: agentID, RevisionID: revisionID,
	})
	if err != nil {
		return nil, err
	}
	aliases := make([]domain.SubagentAlias, 0, len(rows))
	for _, row := range rows {
		aliases = append(aliases, domain.SubagentAlias{Alias: row.Alias, TargetAgentID: row.TargetAgentID})
	}
	return aliases, nil
}

// ResolveSubagentAlias resolves an alias against the agent's active config
// revision only. It distinguishes "no active revision" from "unknown alias".
func (s *Store) ResolveSubagentAlias(ctx context.Context, tenantID string, agentID uuid.UUID, alias string) (uuid.UUID, error) {
	return resolveSubagentAliasWith(ctx, s.queries, tenantID, agentID, alias)
}

func resolveSubagentAliasWith(ctx context.Context, q *db.Queries, tenantID string, agentID uuid.UUID, alias string) (uuid.UUID, error) {
	if !domain.ValidAliasName(alias) {
		return uuid.Nil, fmt.Errorf("%w: alias is invalid", domain.ErrInvalidAlias)
	}
	target, err := q.ResolveActiveSubagentAlias(ctx, db.ResolveActiveSubagentAliasParams{
		TenantID: tenantID, AgentID: agentID, Alias: alias,
	})
	if err == nil {
		return target, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return uuid.Nil, err
	}
	hasActive, activeErr := q.HasActiveConfigRevision(ctx, db.HasActiveConfigRevisionParams{
		TenantID: tenantID, AgentID: agentID,
	})
	if activeErr != nil {
		return uuid.Nil, activeErr
	}
	if !hasActive {
		return uuid.Nil, domain.ErrNoActiveConfigRevision
	}
	return uuid.Nil, fmt.Errorf("%w: %s", domain.ErrAliasNotFound, alias)
}

func configRevisionFromDB(row db.VelaAgentConfigRevision) (domain.ConfigRevision, error) {
	if len(row.Config) == 0 {
		return domain.ConfigRevision{}, errors.New("stored config revision has empty config")
	}
	revision := domain.ConfigRevision{
		ID: row.ID, TenantID: row.TenantID, AgentID: row.AgentID,
		RevisionID: row.RevisionID, Digest: row.Digest, Status: row.Status,
		RestoredFrom: row.RestoredFrom.String,
		Config:       append(json.RawMessage(nil), row.Config...), CreatedBy: row.CreatedBy,
	}
	if row.CreatedAt.Valid {
		revision.CreatedAt = row.CreatedAt.Time
	}
	if row.UpdatedAt.Valid {
		revision.UpdatedAt = row.UpdatedAt.Time
	}
	if row.ActivatedAt.Valid {
		value := row.ActivatedAt.Time
		revision.ActivatedAt = &value
	}
	if row.RejectedReason.Valid {
		value := row.RejectedReason.String
		revision.RejectedReason = &value
	}
	if row.RejectedAt.Valid {
		value := row.RejectedAt.Time
		revision.RejectedAt = &value
	}
	if row.ArchivedAt.Valid {
		value := row.ArchivedAt.Time
		revision.ArchivedAt = &value
	}
	if row.MaterializedAt.Valid {
		value := row.MaterializedAt.Time
		revision.MaterializedAt = &value
	}
	trimmed := bytes.TrimSpace(row.MaterializedSkills)
	if len(trimmed) > 0 && !bytes.Equal(trimmed, []byte("null")) {
		var skills []domain.MaterializedSkill
		if err := json.Unmarshal(trimmed, &skills); err != nil {
			return domain.ConfigRevision{}, fmt.Errorf("decode stored materialized skills: %w", err)
		}
		revision.MaterializedSkills = skills
	}
	return revision, nil
}
