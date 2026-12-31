package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/ai-hermes/vela/control-plane/internal/db"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

type requestRunBudget struct {
	domain.RunBudget
	Ceiling domain.RunBudgetLimits `json:"ceiling"`
}

// GetRequestRunBudgetMode reads the pinned exhaustion mode for dispatch.
// An empty mode indicates that the request has no budget snapshot.
func (s *Store) GetRequestRunBudgetMode(ctx context.Context, requestID uuid.UUID) (string, error) {
	var mode string
	err := s.pool.QueryRow(ctx, `SELECT COALESCE(NULLIF(budget->>'onExhausted', ''), 'fail')
FROM vela.request_run_budgets WHERE request_id=$1`, requestID).Scan(&mode)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", nil
	}
	return mode, err
}

func resolveRequestRunBudget(ctx context.Context, conn db.DBTX, tenantID string, agentID uuid.UUID,
	override domain.RunBudgetOverride) (uuid.UUID, *requestRunBudget, error) {
	var revisionID uuid.UUID
	var raw json.RawMessage
	err := conn.QueryRow(ctx, `SELECT id, config->'runBudget' FROM vela.agent_config_revisions
WHERE tenant_id = $1 AND agent_id = $2 AND status = 'active'`, tenantID, agentID).Scan(&revisionID, &raw)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return uuid.Nil, nil, fmt.Errorf("read active revision for run budget: %w", err)
	}
	budget, err := domain.ParseRevisionRunBudget(raw)
	if err != nil {
		return uuid.Nil, nil, fmt.Errorf("stored revision has an invalid run budget: %v", err)
	}
	ceiling := budget.RunBudgetLimits
	budget.RunBudgetLimits, err = override.Apply(ceiling)
	if err != nil || len(raw) == 0 {
		return uuid.Nil, nil, err
	}
	return revisionID, &requestRunBudget{RunBudget: budget, Ceiling: ceiling}, nil
}

// ValidateRunBudgetOverride prechecks an explicit override before provisioning.
// Admission repeats the check with the Agent locked against revision changes.
func (s *Store) ValidateRunBudgetOverride(ctx context.Context, tenantID string, agentID uuid.UUID, override domain.RunBudgetOverride) error {
	_, _, err := resolveRequestRunBudget(ctx, s.pool, tenantID, agentID, override)
	return err
}

func insertRequestRunBudget(ctx context.Context, tx pgx.Tx, requestID, revisionID uuid.UUID,
	budget *requestRunBudget, override domain.RunBudgetOverride) error {
	if budget == nil {
		return nil
	}
	raw, err := json.Marshal(budget)
	if err != nil {
		return fmt.Errorf("encode pinned run budget: %w", err)
	}
	if _, err := tx.Exec(ctx, `INSERT INTO vela.request_run_budgets (request_id, config_revision_id, override_digest, budget)
VALUES ($1, $2, $3, $4)`, requestID, revisionID, override.Digest(), raw); err != nil {
		return fmt.Errorf("insert pinned run budget: %w", err)
	}
	rows, err := tx.Exec(ctx, `
INSERT INTO vela.request_pricing_pins (request_id, version, digest)
SELECT $1, v.version, v.digest
FROM vela.pricing_current c JOIN vela.pricing_versions v USING (version)
WHERE c.singleton`, requestID)
	if err != nil {
		return fmt.Errorf("pin current request pricing: %w", err)
	}
	if rows.RowsAffected() != 1 {
		return errors.New("cannot pin request pricing: current version missing")
	}
	return nil
}
