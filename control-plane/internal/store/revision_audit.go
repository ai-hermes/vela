package store

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"

	"github.com/ai-hermes/vela/control-plane/internal/audit"
	"github.com/ai-hermes/vela/control-plane/internal/db"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

const (
	auditEventConfigRevisionReject  = "config_revision.reject"
	auditEventConfigRevisionArchive = "config_revision.archive"
	auditEventAgentRunBudgetUpdate  = "agent.run_budget.update"
)

func parseRevisionRunBudget(raw json.RawMessage) (*domain.RunBudget, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return nil, nil
	}
	budget, err := domain.ParseRevisionRunBudget(trimmed)
	if err != nil {
		return nil, err
	}
	if budget.RunBudgetLimits == (domain.RunBudgetLimits{}) {
		return nil, nil
	}
	return &budget, nil
}

func configRunBudget(raw json.RawMessage) (*domain.RunBudget, error) {
	var config struct {
		RunBudget json.RawMessage `json:"runBudget"`
	}
	if err := json.Unmarshal(raw, &config); err != nil {
		return nil, err
	}
	return parseRevisionRunBudget(config.RunBudget)
}

func activeRevisionBudget(ctx context.Context, q *db.Queries, tenantID string, agentID uuid.UUID) (*domain.RunBudget, error) {
	row, err := q.GetActiveConfigRevision(ctx, db.GetActiveConfigRevisionParams{TenantID: tenantID, AgentID: agentID})
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return configRunBudget(row.Config)
}

func runBudgetFieldNames(budget *domain.RunBudget) []string {
	fields := make([]string, 0, 4)
	if budget.MaxTokens != 0 {
		fields = append(fields, "maxTokens")
	}
	if budget.MaxCostNanoUSD != 0 {
		fields = append(fields, "maxCostNanoUsd")
	}
	return append(fields, "minOutputTokens", "onExhausted")
}

func runBudgetChange(before, after *domain.RunBudget) (string, []string, bool) {
	switch {
	case before == nil && after == nil:
		return "", nil, false
	case before == nil:
		return "enabled", runBudgetFieldNames(after), true
	case after == nil:
		return "disabled", runBudgetFieldNames(before), true
	case *before == *after:
		return "", nil, false
	}
	fields := make([]string, 0, 4)
	if before.MaxTokens != after.MaxTokens {
		fields = append(fields, "maxTokens")
	}
	if before.MaxCostNanoUSD != after.MaxCostNanoUSD {
		fields = append(fields, "maxCostNanoUsd")
	}
	if before.MinOutputTokens != after.MinOutputTokens {
		fields = append(fields, "minOutputTokens")
	}
	if before.OnExhausted != after.OnExhausted {
		fields = append(fields, "onExhausted")
	}
	return "changed", fields, true
}

func (s *Store) enqueueRunBudgetAudit(ctx context.Context, tx pgx.Tx, tenantID string, agentID uuid.UUID, revisionID, principal string, before, after *domain.RunBudget) error {
	if !s.businessAudit {
		return nil
	}
	changeType, fields, changed := runBudgetChange(before, after)
	if !changed {
		return nil
	}
	return s.enqueueAdminAudit(ctx, tx, tenantID, auditEventAgentRunBudgetUpdate, audit.ResultSuccess, principal,
		map[string]any{
			"agentId": agentID, "revisionId": revisionID,
			"beforeRunBudget": before, "afterRunBudget": after,
			"changeType": changeType, "changedFields": fields,
		})
}

// RecordRunBudgetFailure records an attributable failed switch only when the
// attempted change would have changed the Agent's effective run budget.
func (s *Store) RecordRunBudgetFailure(ctx context.Context, tenantID string, agentID uuid.UUID, revisionID, principal string, targetConfig json.RawMessage) {
	if !s.businessAudit {
		return
	}
	after, err := configRunBudget(targetConfig)
	if err != nil {
		return
	}
	var before *domain.RunBudget
	row, err := s.queries.GetActiveConfigRevision(ctx, db.GetActiveConfigRevisionParams{TenantID: tenantID, AgentID: agentID})
	switch {
	case err == nil:
		if before, err = configRunBudget(row.Config); err != nil {
			return
		}
	case !errors.Is(err, pgx.ErrNoRows):
		return
	}
	if _, _, changed := runBudgetChange(before, after); !changed {
		return
	}
	s.RecordAdminAuditFailure(ctx, tenantID, auditEventAgentRunBudgetUpdate, principal,
		map[string]any{"agentId": agentID, "revisionId": revisionID, "beforeRunBudget": before})
}
