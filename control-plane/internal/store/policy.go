package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/audit"
	"github.com/ai-hermes/vela/control-plane/internal/db"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/ai-hermes/vela/control-plane/internal/policy"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
)

func policyHookFromDB(row db.VelaPolicyHook) domain.PolicyHook {
	hook := domain.PolicyHook{
		ID: row.ID, TenantID: row.TenantID, URL: row.URL, Enabled: row.Enabled,
		Events: append([]string(nil), row.Events...), ToolFilter: row.ToolFilter,
		Generation: row.Generation, TimeoutMS: int(row.TimeoutMs),
		HasSecret:        len(row.SecretCiphertext) > 0,
		SecretCiphertext: append([]byte(nil), row.SecretCiphertext...),
		SecretKeyVersion: int(row.SecretKeyVersion),
	}
	if row.AgentID.Valid {
		value := row.AgentID.UUID
		hook.AgentID = &value
	}
	if row.CreatedAt.Valid {
		hook.CreatedAt = row.CreatedAt.Time
	}
	if row.UpdatedAt.Valid {
		hook.UpdatedAt = row.UpdatedAt.Time
	}
	return hook
}

func (s *Store) CreatePolicyHook(ctx context.Context, hook domain.PolicyHook) (domain.PolicyHook, error) {
	params := db.InsertPolicyHookParams{
		ID: hook.ID, TenantID: hook.TenantID, URL: hook.URL, Enabled: hook.Enabled,
		Events: hook.Events, ToolFilter: hook.ToolFilter, TimeoutMs: int32(hook.TimeoutMS),
		SecretCiphertext: hook.SecretCiphertext, SecretKeyVersion: int32(hook.SecretKeyVersion),
	}
	if hook.AgentID != nil {
		params.AgentID = uuid.NullUUID{UUID: *hook.AgentID, Valid: true}
	}
	row, err := s.queries.InsertPolicyHook(ctx, params)
	if err != nil {
		return domain.PolicyHook{}, registryError(err)
	}
	return policyHookFromDB(row), nil
}

func (s *Store) ListPolicyHooks(ctx context.Context, tenantID string) ([]domain.PolicyHook, error) {
	rows, err := s.queries.ListPolicyHooks(ctx, tenantID)
	if err != nil {
		return nil, fmt.Errorf("list policy hooks: %w", err)
	}
	hooks := make([]domain.PolicyHook, 0, len(rows))
	for _, row := range rows {
		hooks = append(hooks, policyHookFromDB(row))
	}
	return hooks, nil
}

func (s *Store) GetPolicyHook(ctx context.Context, tenantID string, id uuid.UUID) (domain.PolicyHook, error) {
	row, err := s.queries.GetPolicyHook(ctx, db.GetPolicyHookParams{TenantID: tenantID, ID: id})
	if err != nil {
		return domain.PolicyHook{}, err
	}
	return policyHookFromDB(row), nil
}

func (s *Store) UpdatePolicyHook(ctx context.Context, hook domain.PolicyHook) (domain.PolicyHook, error) {
	params := db.UpdatePolicyHookParams{
		TenantID: hook.TenantID, ID: hook.ID, URL: hook.URL, Enabled: hook.Enabled,
		Events: hook.Events, ToolFilter: hook.ToolFilter, TimeoutMs: int32(hook.TimeoutMS),
		SecretCiphertext: hook.SecretCiphertext, SecretKeyVersion: int32(hook.SecretKeyVersion),
	}
	if hook.AgentID != nil {
		params.AgentID = uuid.NullUUID{UUID: *hook.AgentID, Valid: true}
	}
	row, err := s.queries.UpdatePolicyHook(ctx, params)
	if err != nil {
		return domain.PolicyHook{}, registryError(err)
	}
	return policyHookFromDB(row), nil
}

func (s *Store) DeletePolicyHook(ctx context.Context, tenantID string, id uuid.UUID) error {
	rows, err := s.queries.DeletePolicyHook(ctx, db.DeletePolicyHookParams{TenantID: tenantID, ID: id})
	if err != nil {
		return fmt.Errorf("delete policy hook: %w", err)
	}
	if rows == 0 {
		return pgx.ErrNoRows
	}
	return nil
}

// ResolvePolicyHook returns the most specific enabled hook matching the event:
// an agent-specific hook first, then the tenant default (agent_id IS NULL).
func (s *Store) ResolvePolicyHook(ctx context.Context, tenantID string, agentID uuid.UUID, event string) (domain.PolicyHook, error) {
	row, err := s.queries.ResolvePolicyHook(ctx, db.ResolvePolicyHookParams{
		TenantID: tenantID, AgentID: agentID, Event: event,
	})
	if err != nil {
		return domain.PolicyHook{}, err
	}
	return policyHookFromDB(row), nil
}

// GetRequestToolCallPin returns the admission-pinned tool.call instruction, or
// nil for requests admitted without a tool.call subscription (D7 A).
func (s *Store) GetRequestToolCallPin(ctx context.Context, requestID uuid.UUID) (*domain.ToolCallRequestPin, error) {
	var pin domain.ToolCallRequestPin
	err := s.pool.QueryRow(ctx, `
SELECT hook_id, generation, match_all, selectors
FROM vela.request_tool_call_pins
WHERE request_id = $1`, requestID).Scan(&pin.HookID, &pin.Generation, &pin.MatchAll, &pin.Selectors)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read tool.call pin for request %s: %w", requestID, err)
	}
	return &pin, nil
}

// pinRequestToolCallTx freezes the tool.call gate instruction for a request at
// admission (D7 A). It selects the most specific enabled tool.call subscription
// and stores the pinned hook id, generation and selectors with the request,
// alongside the config pin. No eligible subscription yields no pin row, so
// dispatch proceeds unchanged.
func pinRequestToolCallTx(ctx context.Context, tx pgx.Tx, q *db.Queries, requestID uuid.UUID, tenantID string, agentID uuid.UUID) error {
	row, err := q.ResolvePolicyHook(ctx, db.ResolvePolicyHookParams{
		TenantID: tenantID,
		AgentID:  agentID,
		Event:    policy.ToolCallEvent,
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("resolve tool.call hook: %w", err)
	}
	pin, err := policy.BuildToolCallPin(tenantID, agentID, []policy.ToolCallHook{{
		PolicyHook: policyHookFromDB(row), ToolFilter: row.ToolFilter, Generation: row.Generation,
	}})
	if err != nil {
		return fmt.Errorf("build tool.call pin: %w", err)
	}
	if pin == nil {
		return nil
	}
	if _, err := tx.Exec(ctx, `
INSERT INTO vela.request_tool_call_pins (request_id, hook_id, generation, match_all, selectors)
VALUES ($1, $2, $3, $4, COALESCE($5::text[], '{}'))`, requestID, pin.HookID, pin.Generation, pin.Instruction.MatchAll, pin.Instruction.Selectors); err != nil {
		return fmt.Errorf("pin tool.call instruction for request %s: %w", requestID, err)
	}
	return nil
}

func policyWaitPayloadFromRaw(raw []byte) (domain.PolicyWaitPayload, error) {
	var payload domain.PolicyWaitPayload
	if len(raw) == 0 {
		return payload, errors.New("policy decision wait has no stored payload")
	}
	if err := json.Unmarshal(raw, &payload); err != nil {
		return payload, fmt.Errorf("decode policy decision wait payload: %w", err)
	}
	if payload.Action.ID == "" || payload.Action.Kind == "" {
		return payload, errors.New("policy decision wait payload is incomplete")
	}
	return payload, nil
}

func policyActionInputID(action domain.PolicyAction, targetWaitID uuid.UUID) (uuid.UUID, error) {
	if action.HasTarget {
		if targetWaitID == uuid.Nil {
			return uuid.Nil, errors.New("policy action target wait is missing")
		}
		return targetWaitID, nil
	}
	parsed, err := uuid.Parse(action.ID)
	if err != nil {
		return uuid.Nil, errors.New("policy action id is not a uuid")
	}
	return parsed, nil
}

func (s *Store) policyInputIDForAction(ctx context.Context, q *db.Queries, tenantID string, requestUUID uuid.UUID, action domain.PolicyAction) (uuid.UUID, error) {
	if !action.HasTarget {
		return policyActionInputID(action, uuid.Nil)
	}
	row, err := q.LookupSubmissionWaitByPending(ctx, db.GetSubmissionWaitByPendingParams{
		TenantID: tenantID, RequestUUID: requestUUID,
		PendingID: pgtype.Text{String: action.Target, Valid: true},
	})
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return uuid.Nil, nil
		}
		return uuid.Nil, err
	}
	return row.ID, nil
}

// CreatePolicyDecision creates a policy_decision wait that blocks the input
// action. It validates the request/target state and stores the pending action
// in the wait resolution (cleared on settle per I4). An existing active wait
// or receipt for the same idempotency key replays without re-evaluating policy
// hooks.
func (s *Store) CreatePolicyDecision(ctx context.Context, params domain.PolicyDecisionCreateParams) (domain.PolicyDecisionPending, error) {
	if params.Action.ID == "" || params.Action.Kind == "" || params.Action.IdempotencyKey == "" {
		return domain.PolicyDecisionPending{}, errors.New("policy decision action is incomplete")
	}
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return domain.PolicyDecisionPending{}, fmt.Errorf("begin policy decision transaction: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	q := s.queries.WithTx(tx)
	request, err := q.GetRequestForWaitUpdate(ctx, params.RequestUUID)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return domain.PolicyDecisionPending{}, pgx.ErrNoRows
		}
		return domain.PolicyDecisionPending{}, fmt.Errorf("lock request for policy decision: %w", err)
	}
	if request.TenantID != params.TenantID {
		return domain.PolicyDecisionPending{}, pgx.ErrNoRows
	}
	if existing, err := q.GetInputReceiptByKey(ctx, db.GetInputReceiptByKeyParams{
		RequestUUID: params.RequestUUID, IdempotencyKey: params.Action.IdempotencyKey,
	}); err == nil {
		if existing.RequestHash != params.Action.RequestHash {
			return domain.PolicyDecisionPending{}, domain.ErrIdempotencyConflict
		}
		inputID, _ := policyActionInputID(params.Action, uuid.Nil)
		return domain.PolicyDecisionPending{Replay: true, Action: params.Action, InputID: inputID}, nil
	} else if !errors.Is(err, pgx.ErrNoRows) {
		return domain.PolicyDecisionPending{}, fmt.Errorf("lookup tenant input receipt: %w", err)
	}
	if existingWait, err := q.FindPolicyWaitByInputKey(ctx, db.FindPolicyWaitByInputKeyParams{
		RequestUUID: params.RequestUUID, IdempotencyKey: params.Action.IdempotencyKey,
	}); err == nil {
		wait := waitFromDB(existingWait)
		payload, payloadErr := policyWaitPayloadFromRaw(existingWait.Resolution)
		if payloadErr != nil {
			return domain.PolicyDecisionPending{}, payloadErr
		}
		if payload.Action.RequestHash != params.Action.RequestHash {
			return domain.PolicyDecisionPending{}, domain.ErrIdempotencyConflict
		}
		inputID, inputErr := s.policyInputIDForAction(ctx, q, params.TenantID, params.RequestUUID, payload.Action)
		if inputErr != nil {
			return domain.PolicyDecisionPending{}, inputErr
		}
		return domain.PolicyDecisionPending{
			Wait: wait, Action: payload.Action, Replay: true, WaitID: wait.ID,
			InputID: inputID, State: wait.State, Decision: payload.Decision, DeadlineAt: wait.DeadlineAt,
		}, nil
	} else if !errors.Is(err, pgx.ErrNoRows) {
		return domain.PolicyDecisionPending{}, fmt.Errorf("lookup active policy decision: %w", err)
	}
	var targetWaitID uuid.UUID
	if params.Action.HasTarget {
		if request.Status != "admitted" {
			return domain.PolicyDecisionPending{}, domain.ErrInputAlreadyResolved
		}
		waitRow, err := q.GetSubmissionWaitByPending(ctx, db.GetSubmissionWaitByPendingParams{
			TenantID: params.TenantID, RequestUUID: params.RequestUUID,
			PendingID: pgtype.Text{String: params.Action.Target, Valid: true},
		})
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return domain.PolicyDecisionPending{}, domain.ErrWaitTargetNotFound
			}
			return domain.PolicyDecisionPending{}, fmt.Errorf("load target wait: %w", err)
		}
		if waitRow.State != "open" {
			return domain.PolicyDecisionPending{}, domain.ErrInputAlreadyResolved
		}
		if err := domain.ValidateWaitInput(waitRow.Kind, params.Action.Kind, params.Action.Payload); err != nil {
			return domain.PolicyDecisionPending{}, err
		}
		targetWaitID = waitRow.ID
	} else {
		switch request.Status {
		case "admitted", "queued":
		case "completed", "failed":
			return domain.PolicyDecisionPending{}, domain.ErrInputRequestTerminal
		default:
			return domain.PolicyDecisionPending{}, domain.ErrInputRequestNotAdmitted
		}
	}
	inputID, err := policyActionInputID(params.Action, targetWaitID)
	if err != nil {
		return domain.PolicyDecisionPending{}, err
	}
	deadline := params.DeadlineAt
	if deadline.IsZero() {
		deadline = time.Now().UTC().Add(waitTTL("policy"))
	}
	payload := domain.PolicyWaitPayload{
		Action: params.Action,
		Policy: domain.PolicyWaitMeta{
			Event:  params.Action.Event,
			HookID: params.Action.HookID,
		},
	}
	resolution, err := json.Marshal(payload)
	if err != nil {
		return domain.PolicyDecisionPending{}, fmt.Errorf("marshal policy wait resolution: %w", err)
	}
	displayMap := map[string]any{
		"policyDecisionId": params.Action.ID,
		"inputId":          inputID.String(),
		"event":            params.Action.Event,
		"kind":             params.Action.Kind,
		"summary":          "awaiting policy decision",
		"deadlineAt":       deadline.UTC().Format(time.RFC3339Nano),
	}
	if params.Action.HasTarget {
		displayMap["target"] = params.Action.Target
	}
	if params.Action.HookID != nil {
		displayMap["hookId"] = params.Action.HookID.String()
	}
	display, err := json.Marshal(displayMap)
	if err != nil {
		return domain.PolicyDecisionPending{}, fmt.Errorf("marshal policy wait display: %w", err)
	}
	routeMap := map[string]any{
		"event": params.Action.Event, "actionId": params.Action.ID, "kind": params.Action.Kind,
	}
	if params.Action.HookID != nil {
		routeMap["hookId"] = params.Action.HookID.String()
	}
	route, err := json.Marshal(routeMap)
	if err != nil {
		return domain.PolicyDecisionPending{}, fmt.Errorf("marshal policy wait route: %w", err)
	}
	waitParams := db.InsertPolicyWaitParams{
		TenantID: params.TenantID, AgentID: params.AgentID, RequestUUID: params.RequestUUID,
		SubjectRef: pgtype.Text{String: params.Action.ID, Valid: true},
		Name:       nullableText("policy"),
		Display:    display, Route: route,
		DeadlineAt: pgtype.Timestamptz{Time: deadline, Valid: true},
		Resolution: resolution,
	}
	if request.ActorSubmissionID.Valid {
		waitParams.SubmissionID = pgtype.Int8{Int64: request.ActorSubmissionID.Int64, Valid: true}
	}
	row, err := q.InsertPolicyWait(ctx, waitParams)
	if err != nil {
		return domain.PolicyDecisionPending{}, fmt.Errorf("insert policy decision wait: %w", err)
	}
	if _, err := q.TouchRequestUpdatedAt(ctx, params.RequestUUID); err != nil {
		return domain.PolicyDecisionPending{}, fmt.Errorf("touch request after policy wait: %w", err)
	}
	if err := s.enqueuePolicyAudit(ctx, tx, params.TenantID, params.RequestUUID, params.PolicyAudit, ""); err != nil {
		return domain.PolicyDecisionPending{}, err
	}
	if err := tx.Commit(ctx); err != nil {
		return domain.PolicyDecisionPending{}, fmt.Errorf("commit policy decision wait: %w", err)
	}
	wait := waitFromDB(row)
	return domain.PolicyDecisionPending{
		Wait: wait, Action: params.Action, WaitID: wait.ID, InputID: inputID,
		State: wait.State, DeadlineAt: deadline,
	}, nil
}

// FindPolicyDecisionByInputKey returns the active policy_decision wait (open,
// resolved, or delivering) for a request and input idempotency key. This also
// covers the window after a callback resolved the decision but before the
// continuation receipt exists, so retries never re-run hooks or create a
// duplicate pending wait.
func (s *Store) FindPolicyDecisionByInputKey(ctx context.Context, tenantID string, requestUUID uuid.UUID, idempotencyKey string) (domain.PolicyDecisionPending, bool, error) {
	row, err := s.queries.FindPolicyWaitByInputKey(ctx, db.FindPolicyWaitByInputKeyParams{
		RequestUUID: requestUUID, IdempotencyKey: idempotencyKey,
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return domain.PolicyDecisionPending{}, false, nil
	}
	if err != nil {
		return domain.PolicyDecisionPending{}, false, fmt.Errorf("find policy decision: %w", err)
	}
	if row.TenantID != tenantID {
		return domain.PolicyDecisionPending{}, false, nil
	}
	payload, err := policyWaitPayloadFromRaw(row.Resolution)
	if err != nil {
		return domain.PolicyDecisionPending{}, false, err
	}
	wait := waitFromDB(row)
	inputID, err := s.policyInputIDForAction(ctx, s.queries, tenantID, requestUUID, payload.Action)
	if err != nil {
		return domain.PolicyDecisionPending{}, false, err
	}
	return domain.PolicyDecisionPending{
		Wait: wait, Action: payload.Action, Replay: true, WaitID: wait.ID,
		InputID: inputID, State: wait.State, Decision: payload.Decision, DeadlineAt: wait.DeadlineAt,
	}, true, nil
}

// LookupPolicyDecisionForCallback loads the policy wait and stored action for
// callback authentication. When the wait was already cleaned the display
// snapshot still carries the hook id needed to authenticate the callback.
func (s *Store) LookupPolicyDecisionForCallback(ctx context.Context, actionID string) (domain.RequestWait, domain.PolicyAction, error) {
	row, err := s.queries.LookupPolicyDecisionForCallback(ctx, actionID)
	if err != nil {
		return domain.RequestWait{}, domain.PolicyAction{}, err
	}
	wait := waitFromDB(row)
	payload, payloadErr := policyWaitPayloadFromRaw(row.Resolution)
	if payloadErr == nil {
		return wait, payload.Action, nil
	}
	var display struct {
		HookID string `json:"hookId"`
		Kind   string `json:"kind"`
		Target string `json:"target"`
	}
	if len(row.Display) == 0 || json.Unmarshal(row.Display, &display) != nil || display.HookID == "" {
		return wait, domain.PolicyAction{}, payloadErr
	}
	hookID, parseErr := uuid.Parse(display.HookID)
	if parseErr != nil {
		return wait, domain.PolicyAction{}, payloadErr
	}
	action := domain.PolicyAction{
		ID: actionID, Event: "request.input", HookID: &hookID,
		Kind: display.Kind, Target: display.Target,
	}
	return wait, action, nil
}

// ResolvePolicyDecision resolves an open policy_decision wait first-writer-wins
// with tenant/hook ownership checks and merges the decision into the stored
// action payload.
func (s *Store) ResolvePolicyDecision(ctx context.Context, params domain.PolicyDecisionResolveParams) (domain.RequestWait, bool, error) {
	if params.ActionID == "" {
		return domain.RequestWait{}, false, errors.New("policy action id is required")
	}
	if params.TenantID == "" || params.HookID == uuid.Nil {
		return domain.RequestWait{}, false, errors.New("policy decision tenant and hook are required")
	}
	if params.Decision != "allow" && params.Decision != "deny" {
		return domain.RequestWait{}, false, errors.New("invalid policy decision")
	}
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return domain.RequestWait{}, false, fmt.Errorf("begin resolve policy decision transaction: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	q := s.queries.WithTx(tx)
	lookup, err := q.LookupPolicyDecisionForCallback(ctx, params.ActionID)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return domain.RequestWait{}, false, pgx.ErrNoRows
		}
		return domain.RequestWait{}, false, fmt.Errorf("lookup policy decision wait: %w", err)
	}
	if lookup.TenantID != params.TenantID {
		return domain.RequestWait{}, false, pgx.ErrNoRows
	}
	if lookup.RequestUUID.Valid {
		if _, err := q.GetRequestForWaitUpdate(ctx, lookup.RequestUUID.UUID); err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return domain.RequestWait{}, false, pgx.ErrNoRows
			}
			return domain.RequestWait{}, false, fmt.Errorf("lock request for policy decision: %w", err)
		}
	}
	waitRow, err := q.GetPolicyWaitByActionForUpdate(ctx, db.GetPolicyWaitByActionForUpdateParams{
		TenantID: params.TenantID, SubjectRef: params.ActionID,
	})
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return domain.RequestWait{}, false, pgx.ErrNoRows
		}
		return domain.RequestWait{}, false, fmt.Errorf("lock policy decision wait: %w", err)
	}
	// Completed waits may have cleared their resolution payload.
	if waitRow.State != "open" {
		return domain.RequestWait{}, false, nil
	}
	payload, err := policyWaitPayloadFromRaw(waitRow.Resolution)
	if err != nil {
		return domain.RequestWait{}, false, err
	}
	if payload.Action.HookID == nil || *payload.Action.HookID != params.HookID {
		return domain.RequestWait{}, false, pgx.ErrNoRows
	}
	payload.Decision = &domain.PolicyDecision{
		Decision: params.Decision, Reason: params.Reason,
		Source: "callback", ResolvedBy: params.ResolvedBy,
	}
	merged, err := json.Marshal(payload)
	if err != nil {
		return domain.RequestWait{}, false, fmt.Errorf("marshal resolved policy decision: %w", err)
	}
	rows, err := q.ResolveWait(ctx, db.ResolveWaitParams{
		ID: waitRow.ID, RequestUUID: waitRow.RequestUUID.UUID,
		ResolutionKind: params.Decision, ResolutionSource: "policy",
		Resolution: merged, ResolvedBy: nullableText(params.ResolvedBy),
	})
	if err != nil {
		return domain.RequestWait{}, false, fmt.Errorf("resolve policy decision wait: %w", err)
	}
	if rows == 0 {
		return domain.RequestWait{}, false, nil
	}
	if waitRow.RequestUUID.Valid {
		if _, err := q.TouchRequestUpdatedAt(ctx, waitRow.RequestUUID.UUID); err != nil {
			return domain.RequestWait{}, false, fmt.Errorf("touch request after policy decision: %w", err)
		}
	}
	updated, err := q.GetWait(ctx, waitRow.ID)
	if err != nil {
		return domain.RequestWait{}, false, fmt.Errorf("load resolved policy decision wait: %w", err)
	}
	evidence := domain.PolicyAudit{ActionID: params.ActionID, Phase: domain.PolicyAuditCallback,
		Decision: params.Decision, Result: audit.ResultSuccess, Reason: params.Reason}
	if err := s.enqueuePolicyAudit(ctx, tx, waitRow.TenantID, waitRow.RequestUUID.UUID, &evidence, ""); err != nil {
		return domain.RequestWait{}, false, err
	}
	if err := tx.Commit(ctx); err != nil {
		return domain.RequestWait{}, false, fmt.Errorf("commit resolve policy decision: %w", err)
	}
	return waitFromDB(updated), true, nil
}

// ClaimWaitByID claims one resolved wait for immediate processing using the
// same claim_gen fence as the background wait deliverer.
func (s *Store) ClaimWaitByID(ctx context.Context, id uuid.UUID, owner string, lease time.Duration) (domain.WaitClaim, error) {
	micros, err := leaseMicros(lease)
	if err != nil {
		return domain.WaitClaim{}, err
	}
	if owner == "" {
		owner = "api-input"
	}
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return domain.WaitClaim{}, fmt.Errorf("begin claim wait transaction: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	q := s.queries.WithTx(tx)
	locked, err := lockWaitRequestColumn(ctx, q, id)
	if err != nil {
		return domain.WaitClaim{}, fmt.Errorf("lock request for claim wait %s: %w", id, err)
	}
	if !locked {
		return domain.WaitClaim{}, pgx.ErrNoRows
	}
	row, err := q.ClaimWaitByID(ctx, id, owner, micros)
	if err != nil {
		return domain.WaitClaim{}, err
	}
	if err := tx.Commit(ctx); err != nil {
		return domain.WaitClaim{}, fmt.Errorf("commit claim wait %s: %w", id, err)
	}
	wait := waitFromDB(row)
	return domain.WaitClaim{Wait: wait, ClaimGen: row.ClaimGen}, nil
}

// RecordRejectedInputReceipt records a permanent rejected receipt for a policy
// decision so later retries of the same idempotency key replay the same status
// and message without re-evaluating policy.
func (s *Store) RecordRejectedInputReceipt(ctx context.Context, tenantID string, agentID, requestUUID uuid.UUID, action domain.PolicyAction, status int, message string, evidence *domain.PolicyAudit) error {
	if status <= 0 {
		status = http.StatusForbidden
	}
	payload := action.Payload
	if len(payload) == 0 {
		payload = json.RawMessage(`{}`)
	}
	params := db.InsertRejectedInputReceiptParams{
		ID: uuid.New(), TenantID: tenantID, AgentID: agentID,
		RequestUUID: requestUUID, IdempotencyKey: action.IdempotencyKey,
		RequestHash: action.RequestHash, Kind: action.Kind, Payload: payload,
		RejectionStatus: int32(status),
		LastError:       nullableText(truncateProtectedText(message, 1000)),
	}
	insert := func(q *db.Queries) error {
		if _, err := q.InsertRejectedInputReceipt(ctx, params); err != nil {
			return fmt.Errorf("insert rejected policy input receipt: %w", err)
		}
		return nil
	}
	if !s.businessAudit || evidence == nil {
		return insert(s.queries)
	}
	return pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		if err := insert(s.queries.WithTx(tx)); err != nil {
			return err
		}
		return s.enqueuePolicyAudit(ctx, tx, tenantID, requestUUID, evidence, "")
	})
}

// RecordPolicyRejectedReceipt records the permanent rejected receipt for a
// pending policy action that was denied/timed out.
func (s *Store) RecordPolicyRejectedReceipt(ctx context.Context, wait domain.RequestWait, action domain.PolicyAction, status int, message string, evidence *domain.PolicyAudit) error {
	if wait.RequestUUID == nil {
		return errors.New("policy decision wait has no request")
	}
	return s.RecordRejectedInputReceipt(ctx, wait.TenantID, wait.AgentID, *wait.RequestUUID, action, status, message, evidence)
}

// VoidPolicyDecisionDelivery is the policy-specific permanent failure path: it
// rejects only the intercepted input with a rejected receipt (503 for
// continuation failures), voids and cleans the policy_decision wait, and never
// records cancel intent on the user request (waits design §5.5).
func (s *Store) VoidPolicyDecisionDelivery(ctx context.Context, id uuid.UUID, claimGen int64, status int, lastError string) (bool, error) {
	if status <= 0 {
		status = http.StatusServiceUnavailable
	}
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return false, fmt.Errorf("begin void policy decision transaction: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	q := s.queries.WithTx(tx)
	locked, err := lockWaitRequestColumn(ctx, q, id)
	if err != nil {
		return false, fmt.Errorf("lock request for void policy decision %s: %w", id, err)
	}
	if !locked {
		return false, nil
	}
	waitRow, err := q.GetWait(ctx, id)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return false, nil
		}
		return false, fmt.Errorf("load policy decision wait %s: %w", id, err)
	}
	if waitRow.SubjectType != "policy_decision" || waitRow.State != "delivering" || waitRow.ClaimGen != claimGen {
		return false, nil
	}
	if waitRow.RequestUUID.Valid && len(waitRow.Resolution) > 0 {
		if payload, parseErr := policyWaitPayloadFromRaw(waitRow.Resolution); parseErr == nil {
			action := payload.Action
			_, receiptErr := q.InsertRejectedInputReceipt(ctx, db.InsertRejectedInputReceiptParams{
				ID: uuid.New(), TenantID: waitRow.TenantID, AgentID: waitRow.AgentID,
				RequestUUID: waitRow.RequestUUID.UUID, IdempotencyKey: action.IdempotencyKey,
				RequestHash: action.RequestHash, Kind: action.Kind, Payload: action.Payload,
				RejectionStatus: int32(status),
				LastError:       nullableText(truncateProtectedText(lastError, 1000)),
			})
			if receiptErr != nil {
				return false, fmt.Errorf("insert rejected policy input receipt: %w", receiptErr)
			}
			if payload.Decision != nil && payload.Decision.Decision == "allow" {
				evidence := domain.PolicyAudit{ActionID: action.ID, Phase: domain.PolicyAuditContinuation,
					Decision: "allow", Result: audit.ResultFailure, ReasonCode: "apply_failed"}
				if err := s.enqueuePolicyAudit(ctx, tx, waitRow.TenantID, waitRow.RequestUUID.UUID, &evidence, ""); err != nil {
					return false, err
				}
			}
		}
	}
	requestUUID, err := q.VoidWaitDelivery(ctx, db.VoidWaitDeliveryParams{
		ID: id, ClaimGen: claimGen,
		LastError: nullableText(truncateProtectedText(lastError, 1000)),
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("void policy decision delivery %s: %w", id, err)
	}
	if requestUUID.Valid {
		if _, err := q.TouchRequestUpdatedAt(ctx, requestUUID.UUID); err != nil {
			return false, fmt.Errorf("touch request after policy decision failure: %w", err)
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return false, fmt.Errorf("commit void policy decision delivery: %w", err)
	}
	return true, nil
}
