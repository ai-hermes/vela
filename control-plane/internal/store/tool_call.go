package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/ai-hermes/vela/control-plane/internal/audit"
	"github.com/ai-hermes/vela/control-plane/internal/db"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/ai-hermes/vela/control-plane/internal/policy"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

// ToolCallEvaluations binds the encrypted hook lookup to the deployment's key
// ring. An outbound evaluator carries its lease generation, while a callback
// uses generation zero and can only write to an awaiting-callback action.
type ToolCallEvaluations struct {
	Store    *Store
	Keys     *policy.KeyRing
	ClaimGen int64
}

var _ policy.ToolCallEvaluationStore = ToolCallEvaluations{}

func (s *Store) ListToolCallCandidates(ctx context.Context, limit int) ([]domain.ToolCallCandidate, error) {
	rows, err := s.pool.Query(ctx, `
SELECT w.request_uuid, w.pending_id
FROM vela.request_waits w
JOIN vela.agent_requests r ON r.id = w.request_uuid
LEFT JOIN vela.tool_call_evaluations e ON e.wait_id = w.id
WHERE w.subject_type = 'submission_input' AND w.kind = 'approval' AND w.state = 'open'
  AND w.deadline_at > clock_timestamp() AND r.status = 'admitted' AND r.cancel_requested_at IS NULL
  AND r.actor_submission_id = w.submission_id
  AND (e.wait_id IS NULL OR (e.decision IS NULL AND e.policy_wait_id IS NULL AND e.claim_until <= clock_timestamp()))
ORDER BY w.created_at, w.id
LIMIT $1`, limit)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (domain.ToolCallCandidate, error) {
		var candidate domain.ToolCallCandidate
		err := row.Scan(&candidate.RequestID, &candidate.PendingID)
		return candidate, err
	})
}

func (s *Store) ClaimToolCall(ctx context.Context, candidate domain.ToolCallCandidate) (policy.ToolCallEvaluation, json.RawMessage, int64, error) {
	var evaluation policy.ToolCallEvaluation
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return evaluation, nil, 0, err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	q := s.queries.WithTx(tx)
	locked, err := q.GetRequestForWaitUpdate(ctx, candidate.RequestID)
	if err != nil {
		return evaluation, nil, 0, err
	}
	if locked.Status != "admitted" || locked.CancelRequestedAt.Valid || !locked.ActorSubmissionID.Valid {
		return evaluation, nil, 0, pgx.ErrNoRows
	}
	row, err := q.GetSubmissionWaitByPending(ctx, db.GetSubmissionWaitByPendingParams{
		TenantID: locked.TenantID, RequestUUID: candidate.RequestID, PendingID: nullableText(candidate.PendingID),
	})
	if err != nil {
		return evaluation, nil, 0, err
	}
	if row.Kind != "approval" || row.State != "open" || row.SubmissionID.Int64 != locked.ActorSubmissionID.Int64 {
		return evaluation, nil, 0, pgx.ErrNoRows
	}
	now, err := q.SelectDBClock(ctx)
	if err != nil {
		return evaluation, nil, 0, err
	}
	if !row.DeadlineAt.Time.After(now) {
		return evaluation, nil, 0, pgx.ErrNoRows
	}
	var pin policy.ToolCallPin
	err = tx.QueryRow(ctx, `
SELECT p.hook_id, p.generation, p.match_all, p.selectors,
       COALESCE((r.config->'approvalConfig'->'tools') ? $2, false)
FROM vela.request_tool_call_pins p
LEFT JOIN vela.request_config_pins c ON c.request_id = p.request_id
LEFT JOIN vela.agent_config_revisions r ON r.id = c.config_revision_id
WHERE p.request_id = $1`, candidate.RequestID, row.Name.String).Scan(
		&pin.HookID, &pin.Generation, &pin.Instruction.MatchAll, &pin.Instruction.Selectors,
		&evaluation.ManualApprovalRequired)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return evaluation, nil, 0, fmt.Errorf("load approval wait pin: %w", err)
	}
	if pin.HookID == uuid.Nil || !pin.Instruction.Matches(row.Name.String) {
		// A runtime should only emit an approval wait for a pinned match.
		// Fail closed on an unexpected wait without contacting any hook.
		if err := queueToolCallDecision(ctx, tx, q, row, policy.ToolCallDecision{Decision: "deny", Reason: "policy_unavailable"}); err != nil {
			return evaluation, nil, 0, err
		}
		evidence := domain.PolicyAudit{ActionID: row.ID.String(), Phase: domain.PolicyAuditEvaluation,
			Decision: "deny", Result: audit.ResultFailure, ReasonCode: "policy_unavailable"}
		if err := s.enqueuePolicyAudit(ctx, tx, row.TenantID, candidate.RequestID, &evidence, ""); err != nil {
			return evaluation, nil, 0, err
		}
		return evaluation, nil, 0, tx.Commit(ctx)
	}
	var gen int64
	err = tx.QueryRow(ctx, `
INSERT INTO vela.tool_call_evaluations AS e (wait_id, claim_gen, claim_until)
VALUES ($1, 1, clock_timestamp() + interval '45 seconds')
ON CONFLICT (wait_id) DO UPDATE
SET claim_gen = e.claim_gen + 1, claim_until = excluded.claim_until
WHERE e.decision IS NULL AND e.policy_wait_id IS NULL AND e.claim_until <= clock_timestamp()
RETURNING claim_gen`, row.ID).Scan(&gen)
	if err != nil {
		return evaluation, nil, 0, err
	}
	var pending domain.PendingInput
	if err := json.Unmarshal(row.Display, &pending); err != nil {
		return evaluation, nil, 0, fmt.Errorf("decode approval wait display: %w", err)
	}
	evaluation.Key = policy.ToolCallDecisionKey{RequestID: candidate.RequestID, WaitID: row.ID, HookID: pin.HookID, Generation: pin.Generation}
	evaluation.TenantID, evaluation.AgentID = row.TenantID, row.AgentID
	evaluation.SubmissionID, evaluation.Target = row.SubmissionID.Int64, row.PendingID.String
	evaluation.CallID, evaluation.CanonicalName = row.CallID.String, row.Name.String
	return evaluation, pending.Arguments, gen, tx.Commit(ctx)
}

func (s *Store) LookupToolCallCallback(ctx context.Context, id uuid.UUID) (policy.ToolCallEvaluation, uuid.UUID, error) {
	e := policy.ToolCallEvaluation{Key: policy.ToolCallDecisionKey{WaitID: id}}
	var policyWaitID uuid.UUID
	err := s.pool.QueryRow(ctx, `
SELECT w.request_uuid, w.tenant_id, w.agent_id, p.hook_id, p.generation, e.policy_wait_id
FROM vela.tool_call_evaluations e
JOIN vela.request_waits w ON w.id = e.wait_id
JOIN vela.request_tool_call_pins p ON p.request_id = w.request_uuid
WHERE e.wait_id = $1 AND e.policy_wait_id IS NOT NULL`, id).Scan(
		&e.Key.RequestID, &e.TenantID, &e.AgentID, &e.Key.HookID, &e.Key.Generation, &policyWaitID)
	return e, policyWaitID, err
}

func (s ToolCallEvaluations) TransactToolCall(ctx context.Context, tenantID string, key policy.ToolCallDecisionKey,
	update func(*policy.ToolCallHook, []byte, *policy.ToolCallDecision) (*policy.ToolCallDecision, error),
) error {
	tx, err := s.Store.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	q := s.Store.queries.WithTx(tx)
	request, err := q.GetRequestForWaitUpdate(ctx, key.RequestID)
	if err != nil {
		return err
	}
	wait, err := q.GetWait(ctx, key.WaitID)
	if err != nil {
		return err
	}
	if request.TenantID != tenantID || wait.TenantID != tenantID || wait.RequestUUID.UUID != key.RequestID ||
		wait.SubjectType != "submission_input" || wait.Kind != "approval" {
		return pgx.ErrNoRows
	}
	var saved policy.ToolCallDecision
	var gen int64
	var policyWait uuid.NullUUID
	var leaseValid bool
	err = tx.QueryRow(ctx, `
SELECT COALESCE(e.decision, ''), e.reason, e.claim_gen, e.policy_wait_id,
       COALESCE(e.claim_until > clock_timestamp(), false)
FROM vela.tool_call_evaluations e
JOIN vela.request_tool_call_pins p ON p.request_id = $2
WHERE e.wait_id = $1 AND p.hook_id = $3 AND p.generation = $4`,
		key.WaitID, key.RequestID, key.HookID, key.Generation).
		Scan(&saved.Decision, &saved.Reason, &gen, &policyWait, &leaseValid)
	if err != nil {
		return err
	}
	if s.ClaimGen == 0 && !policyWait.Valid {
		return pgx.ErrNoRows
	}
	live := wait.State == "open" && request.Status == "admitted" && !request.CancelRequestedAt.Valid &&
		request.ActorSubmissionID.Valid && request.ActorSubmissionID.Int64 == wait.SubmissionID.Int64
	var previous *policy.ToolCallDecision
	if saved.Decision != "" {
		previous = &saved
	} else if s.ClaimGen != 0 && (!live || s.ClaimGen != gen || !leaseValid) {
		return policy.ErrToolCallDecisionConflict
	}
	hook, secret, err := s.toolCallHook(ctx, tx, q, tenantID, key)
	if err != nil {
		return err
	}
	next, err := update(hook, secret, previous)
	if err != nil {
		return err
	}
	if (s.ClaimGen == 0 && (!live || previous != nil)) || (previous != nil && next != nil) {
		return policy.ErrToolCallDecisionConflict
	}
	if next == nil {
		return nil
	}
	switch next.Decision {
	case "pending":
		if err := openToolCallPolicyWait(ctx, tx, wait); err != nil {
			return err
		}
	case "allow", "deny":
		if err := queueToolCallDecision(ctx, tx, q, wait, *next); err != nil {
			return err
		}
	default:
		return fmt.Errorf("invalid tool.call receipt decision")
	}
	evidence := domain.PolicyAudit{ActionID: key.WaitID.String(), Phase: domain.PolicyAuditEvaluation,
		Decision: next.Decision, Result: audit.ResultSuccess, ReasonCode: next.Reason}
	switch {
	case s.ClaimGen == 0:
		evidence.Phase = domain.PolicyAuditCallback
	case next.Reason == policy.ToolCallInvalidResponse || next.Reason == "policy_unavailable" || next.Reason == "policy_timeout":
		evidence.Result = audit.ResultFailure
	case next.Decision == "deny":
		evidence.Result = audit.ResultDenied
	}
	if next.Decision == "deny" && evidence.ReasonCode == "" {
		evidence.ReasonCode = "policy_denied"
	}
	if err := s.Store.enqueuePolicyAudit(ctx, tx, wait.TenantID, key.RequestID, &evidence, ""); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

func (s ToolCallEvaluations) toolCallHook(ctx context.Context, tx pgx.Tx, q *db.Queries, tenant string, key policy.ToolCallDecisionKey) (*policy.ToolCallHook, []byte, error) {
	// Keep generation and signing material stable through the receipt write.
	var id uuid.UUID
	err := tx.QueryRow(ctx, `
SELECT id FROM vela.policy_hooks WHERE tenant_id = $1 AND id = $2 FOR SHARE`, tenant, key.HookID).Scan(&id)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil, nil
	}
	if err != nil {
		return nil, nil, err
	}
	row, err := q.GetPolicyHook(ctx, db.GetPolicyHookParams{TenantID: tenant, ID: id})
	if err != nil {
		return nil, nil, err
	}
	hook := &policy.ToolCallHook{PolicyHook: policyHookFromDB(row), ToolFilter: row.ToolFilter, Generation: row.Generation}
	var secret []byte
	if s.Keys != nil && hook.Generation == key.Generation {
		secret, _ = s.Keys.Decrypt(hook.SecretCiphertext, hook.SecretKeyVersion)
	}
	return hook, secret, nil
}

func openToolCallPolicyWait(ctx context.Context, tx pgx.Tx, wait db.VelaRequestWait) error {
	tag, err := tx.Exec(ctx, `
WITH pending AS (
    INSERT INTO vela.request_waits
        (tenant_id, agent_id, subject_type, request_uuid, submission_id, subject_ref, kind, state, deadline_at)
    SELECT tenant_id, agent_id, 'policy_decision', request_uuid, submission_id, id::text, 'tool.call', 'open', deadline_at
    FROM vela.request_waits WHERE id = $1 AND deadline_at > clock_timestamp()
    RETURNING id
)
UPDATE vela.tool_call_evaluations SET policy_wait_id = pending.id, claim_until = NULL
FROM pending WHERE wait_id = $1`, wait.ID)
	if err == nil && tag.RowsAffected() == 0 {
		return policy.ErrToolCallDecisionConflict
	}
	return err
}

func queueToolCallDecision(ctx context.Context, tx pgx.Tx, q *db.Queries, wait db.VelaRequestWait, next policy.ToolCallDecision) error {
	kind, payload := "approve", []byte(`{}`)
	if next.Decision == "deny" {
		kind = "reject"
		reason := next.Reason
		if reason == "" {
			reason = "policy_denied"
		}
		payload, _ = json.Marshal(map[string]string{"reason": reason})
	}
	tag, err := tx.Exec(ctx, `
UPDATE vela.request_waits
SET state = 'resolved', resolution_kind = $2, resolution_source = 'policy', resolution = $3,
    resolved_at = clock_timestamp(), updated_at = clock_timestamp(), next_attempt_at = clock_timestamp()
WHERE id = $1 AND state = 'open' AND deadline_at > clock_timestamp()`, wait.ID, kind, payload)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return policy.ErrToolCallDecisionConflict
	}
	if err := saveToolCallReceipt(ctx, tx, wait.ID, next.Decision, next.Reason, "policy"); err != nil {
		return err
	}
	return touchRequestForWait(ctx, q, wait.ID)
}

func saveToolCallReceipt(ctx context.Context, tx pgx.Tx, id uuid.UUID, decision, reason, source string) error {
	_, err := tx.Exec(ctx, `
WITH receipt AS (
    INSERT INTO vela.tool_call_evaluations (wait_id, decision, reason)
    VALUES ($1, $2, $3)
    ON CONFLICT (wait_id) DO UPDATE SET decision = excluded.decision, reason = excluded.reason, claim_until = NULL
    WHERE vela.tool_call_evaluations.decision IS NULL
    RETURNING policy_wait_id
)
UPDATE vela.request_waits SET state = 'accepted', resolution_kind = $2, resolution_source = $4,
    resolved_at = clock_timestamp(), accepted_at = clock_timestamp(), cleared_at = clock_timestamp(), updated_at = clock_timestamp()
FROM receipt WHERE id = receipt.policy_wait_id AND state = 'open'`, id, decision, reason, source)
	return err
}
