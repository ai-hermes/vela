package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/db"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"
)

const subagentRequestIDSuffixAttempts = 5

type subagentDispatcher struct {
	ctx      context.Context
	tx       pgx.Tx
	q        *db.Queries
	tenantID string
	waitID   uuid.UUID
	pending  domain.PendingInput
	now      time.Time
	limits   domain.SubagentLimits
	parent   db.GetSubagentParentContextRow
}

// dispatchSubagentWaitTx performs the subagent_call dispatch steps inside the
// wait-open transaction (waits design §5.2). Every validation failure resolves
// the just-opened wait as an error so the runtime tool returns an error result
// and the parent run continues; no child request is created in those cases.
func dispatchSubagentWaitTx(ctx context.Context, tx pgx.Tx, q *db.Queries, tenantID string,
	parentID, waitID uuid.UUID, pending domain.PendingInput, now time.Time,
	limits domain.SubagentLimits) (domain.SubagentDispatched, *domain.SubagentRejection, error) {
	parent, err := q.GetSubagentParentContext(ctx, db.GetSubagentParentContextParams{
		ID: parentID, TenantID: tenantID,
	})
	if err != nil {
		return domain.SubagentDispatched{}, nil, fmt.Errorf("load subagent parent context %s: %w", parentID, err)
	}
	d := &subagentDispatcher{
		ctx: ctx, tx: tx, q: q, tenantID: tenantID, waitID: waitID,
		pending: pending, now: now, limits: limits, parent: parent,
	}
	args, err := domain.ParseCallAgentArguments(pending.Arguments)
	if err != nil {
		return d.reject(domain.SubagentCodeForbidden, "invalid call_agent arguments")
	}
	targetAgentID, err := d.resolveAlias(args.Agent)
	if err != nil {
		if errors.Is(err, domain.ErrNoActiveConfigRevision) || errors.Is(err, domain.ErrAliasNotFound) ||
			errors.Is(err, domain.ErrInvalidAlias) {
			return d.reject(domain.SubagentCodeForbidden, "subagent alias is not allowed")
		}
		return domain.SubagentDispatched{}, nil, fmt.Errorf("resolve subagent alias for wait %s: %w", waitID, err)
	}
	rootID, budgetTokens, deadline, rejected, err := d.checkCallTree(targetAgentID)
	if err != nil || rejected != nil {
		return domain.SubagentDispatched{}, rejected, err
	}
	bindingID, harnessID, rejected, err := d.resolveTargetBinding(targetAgentID)
	if err != nil || rejected != nil {
		return domain.SubagentDispatched{}, rejected, err
	}
	return d.insertChild(args, targetAgentID, bindingID, harnessID, rootID, budgetTokens, deadline)
}

func (d *subagentDispatcher) reject(code domain.SubagentCode, message string) (domain.SubagentDispatched, *domain.SubagentRejection, error) {
	if err := resolveSubagentWaitError(d.ctx, d.q, d.parent.ID, d.waitID, string(code), message); err != nil {
		return domain.SubagentDispatched{}, nil, err
	}
	return domain.SubagentDispatched{}, &domain.SubagentRejection{
		WaitID: d.waitID, PendingID: d.pending.ID, Kind: d.pending.Kind, Name: d.pending.Name,
		Code: code, Message: message, Resolved: true,
	}, nil
}

func (d *subagentDispatcher) resolveAlias(alias string) (uuid.UUID, error) {
	return resolveSubagentAliasWith(d.ctx, d.q, d.parent.TenantID, d.parent.AgentID, alias)
}

func (d *subagentDispatcher) checkCallTree(targetAgentID uuid.UUID) (uuid.UUID, int64, time.Time, *domain.SubagentRejection, error) {
	inAncestors, err := d.q.SubagentTargetInAncestors(d.ctx, db.SubagentTargetInAncestorsParams{
		RequestID: d.parent.ID, TargetAgentID: targetAgentID, TenantID: d.parent.TenantID,
	})
	if err != nil {
		return uuid.Nil, 0, time.Time{}, nil, fmt.Errorf("check subagent call cycle for wait %s: %w", d.waitID, err)
	}
	if inAncestors {
		_, rejection, rejErr := d.reject(domain.SubagentCodeCycle, "subagent call cycle detected")
		return uuid.Nil, 0, time.Time{}, rejection, rejErr
	}
	if int(d.parent.CallDepth)+1 > d.limits.MaxDepth {
		_, rejection, rejErr := d.reject(domain.SubagentCodeDepthExceeded, "subagent call depth exceeded")
		return uuid.Nil, 0, time.Time{}, rejection, rejErr
	}
	rootID := d.parent.ID
	if d.parent.RootRequestID.Valid {
		rootID = d.parent.RootRequestID.UUID
	}
	// Lock the call-tree budget before fanout/call counts so concurrent
	// dispatches in the same tree serialize on one advisory lock.
	if err := d.q.LockSubagentBudget(d.ctx, d.parent.TenantID, rootID.String()); err != nil {
		return uuid.Nil, 0, time.Time{}, nil, fmt.Errorf("lock subagent call tree budget for root %s: %w", rootID, err)
	}
	activeChildren, err := d.q.CountActiveSubagentChildren(d.ctx, db.CountActiveSubagentChildrenParams{
		TenantID: d.parent.TenantID, ParentRequestID: d.parent.ID,
	})
	if err != nil {
		return uuid.Nil, 0, time.Time{}, nil, fmt.Errorf("count active subagent children for parent %s: %w", d.parent.ID, err)
	}
	if int(activeChildren) >= d.limits.MaxFanout {
		_, rejection, rejErr := d.reject(domain.SubagentCodeBudgetExceeded, "subagent fanout limit exceeded")
		return uuid.Nil, 0, time.Time{}, rejection, rejErr
	}
	budgetTokens, deadline := d.remainingBudget()
	if !deadline.IsZero() && d.now.After(deadline) {
		_, rejection, rejErr := d.reject(domain.SubagentCodeBudgetExceeded, "subagent call tree deadline exceeded")
		return uuid.Nil, 0, time.Time{}, rejection, rejErr
	}
	if budgetTokens <= 0 {
		_, rejection, rejErr := d.reject(domain.SubagentCodeBudgetExceeded, "subagent token budget exhausted")
		return uuid.Nil, 0, time.Time{}, rejection, rejErr
	}
	treeChildren, err := d.q.CountSubagentTreeChildren(d.ctx, db.CountSubagentTreeChildrenParams{
		TenantID: d.parent.TenantID, RootRequestID: rootID,
	})
	if err != nil {
		return uuid.Nil, 0, time.Time{}, nil, fmt.Errorf("count subagent call tree children for root %s: %w", rootID, err)
	}
	if int(treeChildren) >= d.limits.MaxCalls {
		_, rejection, rejErr := d.reject(domain.SubagentCodeBudgetExceeded, "subagent call budget exceeded")
		return uuid.Nil, 0, time.Time{}, rejection, rejErr
	}
	return rootID, budgetTokens, deadline, nil, nil
}

// remainingBudget inherits the parent's remaining token budget and absolute
// deadline. Legacy rows with NULL budget columns fall back to the configured
// defaults anchored at the root request creation time.
func (d *subagentDispatcher) remainingBudget() (int64, time.Time) {
	remainingTokens := d.limits.MaxTokens
	if d.parent.BudgetTokens.Valid {
		remainingTokens = d.parent.BudgetTokens.Int64
	}
	var deadline time.Time
	if d.parent.BudgetDeadlineAt.Valid {
		deadline = d.parent.BudgetDeadlineAt.Time
	} else if d.parent.RootCreatedAt.Valid {
		deadline = d.parent.RootCreatedAt.Time.Add(d.limits.MaxDuration)
	}
	return remainingTokens, deadline
}

func (d *subagentDispatcher) resolveTargetBinding(targetAgentID uuid.UUID) (uuid.UUID, string, *domain.SubagentRejection, error) {
	targetAgent, err := d.q.GetAgent(d.ctx, db.GetAgentParams{TenantID: d.parent.TenantID, ID: targetAgentID})
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			_, rejection, rejErr := d.reject(domain.SubagentCodeForbidden, "target agent is unavailable")
			return uuid.Nil, "", rejection, rejErr
		}
		return uuid.Nil, "", nil, fmt.Errorf("load subagent target agent %s: %w", targetAgentID, err)
	}
	if !targetAgent.Enabled {
		_, rejection, rejErr := d.reject(domain.SubagentCodeForbidden, "target agent is disabled")
		return uuid.Nil, "", rejection, rejErr
	}
	if targetAgent.IsolationPolicy == "dedicated" {
		return d.resolveDedicatedBinding(targetAgentID)
	}
	bindingRow, bindingErr := d.q.GetAgentBinding(d.ctx, db.GetAgentBindingParams{
		TenantID: d.parent.TenantID, AgentID: targetAgentID,
	})
	if bindingErr != nil {
		if errors.Is(bindingErr, pgx.ErrNoRows) {
			_, rejection, rejErr := d.reject(domain.SubagentCodeForbidden, "target agent binding is unavailable")
			return uuid.Nil, "", rejection, rejErr
		}
		return uuid.Nil, "", nil, fmt.Errorf("load subagent target binding for agent %s: %w", targetAgentID, bindingErr)
	}
	if bindingRow.TenantID != d.parent.TenantID || bindingRow.AgentID != targetAgentID {
		_, rejection, rejErr := d.reject(domain.SubagentCodeForbidden, "target agent binding is unavailable")
		return uuid.Nil, "", rejection, rejErr
	}
	return bindingRow.ID, bindingRow.HarnessID, nil, nil
}

func (d *subagentDispatcher) resolveDedicatedBinding(targetAgentID uuid.UUID) (uuid.UUID, string, *domain.SubagentRejection, error) {
	activeBinding, bindingErr := d.q.GetActiveAggregateBindingID(d.ctx, db.GetActiveAggregateBindingIDParams{
		TenantID: d.parent.TenantID, AgentID: targetAgentID, AggregateID: d.parent.AggregateID,
	})
	if bindingErr != nil {
		if errors.Is(bindingErr, pgx.ErrNoRows) {
			_, rejection, rejErr := d.reject(domain.SubagentCodeForbidden, "target agent aggregate is not provisioned")
			return uuid.Nil, "", rejection, rejErr
		}
		return uuid.Nil, "", nil, fmt.Errorf("load subagent aggregate binding for agent %s aggregate %s: %w",
			targetAgentID, d.parent.AggregateID, bindingErr)
	}
	if !activeBinding.Valid {
		_, rejection, rejErr := d.reject(domain.SubagentCodeForbidden, "target agent aggregate is not provisioned")
		return uuid.Nil, "", rejection, rejErr
	}
	bindingRow, err := d.q.GetBinding(d.ctx, activeBinding.UUID)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			_, rejection, rejErr := d.reject(domain.SubagentCodeForbidden, "target agent aggregate is not provisioned")
			return uuid.Nil, "", rejection, rejErr
		}
		return uuid.Nil, "", nil, fmt.Errorf("load subagent aggregate binding row %s: %w", activeBinding.UUID, err)
	}
	if bindingRow.TenantID != d.parent.TenantID || bindingRow.AgentID != targetAgentID ||
		!bindingRow.AggregateID.Valid || bindingRow.AggregateID.String != d.parent.AggregateID {
		_, rejection, rejErr := d.reject(domain.SubagentCodeForbidden, "target agent aggregate binding is stale")
		return uuid.Nil, "", rejection, rejErr
	}
	return bindingRow.ID, bindingRow.HarnessID, nil, nil
}

func (d *subagentDispatcher) insertChild(args domain.CallAgentArguments, targetAgentID, bindingID uuid.UUID,
	harnessID string, rootID uuid.UUID, budgetTokens int64, deadline time.Time) (domain.SubagentDispatched, *domain.SubagentRejection, error) {
	prompt := domain.SubagentChildPrompt(args.Prompt, args.ArtifactsJSON)
	promptHash := domain.HashPrompt(prompt)
	var artifacts []byte
	if len(args.ArtifactsJSON) > 0 {
		artifacts = append([]byte(nil), args.ArtifactsJSON...)
	}
	childID := uuid.New()
	baseRequestID := "sub:" + d.waitID.String()
	requestID := baseRequestID
	created := false
	for attempt := 0; attempt < subagentRequestIDSuffixAttempts; attempt++ {
		if attempt > 0 {
			suffix := strings.ReplaceAll(uuid.NewString(), "-", "")[:8]
			requestID = baseRequestID + ":" + suffix
		}
		// A request_id collision (Q10) aborts the current transaction unless
		// guarded by a savepoint, so retry inside a subtransaction.
		if _, err := d.tx.Exec(d.ctx, "SAVEPOINT subagent_request_insert"); err != nil {
			return domain.SubagentDispatched{}, nil, fmt.Errorf("create subagent insert savepoint for wait %s: %w", d.waitID, err)
		}
		rows, insertErr := d.q.InsertSubagentRequest(d.ctx, db.InsertSubagentRequestParams{
			ID: childID, TenantID: d.parent.TenantID, HarnessID: harnessID,
			RequestID: requestID, AggregateID: d.parent.AggregateID,
			Prompt: prompt, PromptHash: promptHash,
			AgentID: targetAgentID, BindingID: bindingID,
			ParentRequestID: d.parent.ID, RootRequestID: rootID, ParentWaitID: d.waitID,
			BudgetTokens:     budgetTokens,
			BudgetDeadlineAt: pgtype.Timestamptz{Time: deadline, Valid: !deadline.IsZero()},
			Artifacts:        artifacts,
		})
		if insertErr != nil {
			if _, rollbackErr := d.tx.Exec(d.ctx, "ROLLBACK TO SAVEPOINT subagent_request_insert"); rollbackErr != nil {
				return domain.SubagentDispatched{}, nil, fmt.Errorf("rollback subagent insert savepoint for wait %s: %w", d.waitID, rollbackErr)
			}
			if _, releaseErr := d.tx.Exec(d.ctx, "RELEASE SAVEPOINT subagent_request_insert"); releaseErr != nil {
				return domain.SubagentDispatched{}, nil, fmt.Errorf("release subagent insert savepoint for wait %s: %w", d.waitID, releaseErr)
			}
			if isRequestIDCollision(insertErr) {
				continue
			}
			return domain.SubagentDispatched{}, nil, fmt.Errorf("insert subagent request for wait %s: %w", d.waitID, insertErr)
		}
		if _, releaseErr := d.tx.Exec(d.ctx, "RELEASE SAVEPOINT subagent_request_insert"); releaseErr != nil {
			return domain.SubagentDispatched{}, nil, fmt.Errorf("release subagent insert savepoint for wait %s: %w", d.waitID, releaseErr)
		}
		if rows == 1 {
			created = true
			break
		}
		return d.reuseExistingChild(targetAgentID, rootID)
	}
	if !created {
		return domain.SubagentDispatched{}, nil, fmt.Errorf("subagent request_id collision retries exhausted for wait %s parent %s", d.waitID, d.parent.ID)
	}
	eventPayload, err := json.Marshal(domain.QueuedEvent{
		RequestDBID: childID, TenantID: d.parent.TenantID, HarnessID: harnessID,
		RequestID: requestID, Prompt: prompt, PromptHash: promptHash,
	})
	if err != nil {
		return domain.SubagentDispatched{}, nil, fmt.Errorf("marshal subagent queued event for wait %s: %w", d.waitID, err)
	}
	if err := d.q.InsertOutbox(d.ctx, db.InsertOutboxParams{
		AggregateID: childID, EventType: domain.RequestQueuedEvent, Payload: eventPayload,
	}); err != nil {
		return domain.SubagentDispatched{}, nil, fmt.Errorf("insert subagent outbox for child %s: %w", childID, err)
	}
	if updated, err := d.q.SetWaitChildRequest(d.ctx, db.SetWaitChildRequestParams{
		ID: d.waitID, ChildRequestID: uuid.NullUUID{UUID: childID, Valid: true},
	}); err != nil {
		return domain.SubagentDispatched{}, nil, fmt.Errorf("set wait child request for wait %s: %w", d.waitID, err)
	} else if updated != 1 {
		return domain.SubagentDispatched{}, nil, fmt.Errorf("subagent wait %s already has a child request", d.waitID)
	}
	return domain.SubagentDispatched{
		WaitID: d.waitID, PendingID: d.pending.ID, ChildRequestID: childID,
		ChildRequestKey: requestID, TargetAgentID: targetAgentID,
	}, nil, nil
}

// reuseExistingChild handles ON CONFLICT (parent_wait_id) DO NOTHING: read the
// existing child and verify its full lineage before reusing it. Any mismatch
// fails the observation transaction so the reconciler retries instead of
// silently reusing another tenant/parent/tree's child.
func (d *subagentDispatcher) reuseExistingChild(targetAgentID, rootID uuid.UUID) (domain.SubagentDispatched, *domain.SubagentRejection, error) {
	existing, err := d.q.GetSubagentChildByParentWait(d.ctx, db.GetSubagentChildByParentWaitParams{
		ParentWaitID: d.waitID, TenantID: d.parent.TenantID,
	})
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return domain.SubagentDispatched{}, nil, fmt.Errorf("existing subagent child not found for wait %s tenant %s", d.waitID, d.parent.TenantID)
		}
		return domain.SubagentDispatched{}, nil, fmt.Errorf("load existing subagent child for wait %s: %w", d.waitID, err)
	}
	expectedPath := append([]uuid.UUID(nil), d.parent.CallPath.Elements...)
	expectedPath = append(expectedPath, d.parent.AgentID)
	if existing.TenantID != d.parent.TenantID || existing.AgentID != targetAgentID ||
		!existing.ParentRequestID.Valid || existing.ParentRequestID.UUID != d.parent.ID ||
		!existing.RootRequestID.Valid || existing.RootRequestID.UUID != rootID ||
		!existing.ParentWaitID.Valid || existing.ParentWaitID.UUID != d.waitID ||
		existing.CallDepth != d.parent.CallDepth+1 || existing.Origin != "subagent" ||
		!sameCallPath(existing.CallPath, expectedPath) {
		return domain.SubagentDispatched{}, nil, fmt.Errorf(
			"existing subagent child lineage mismatch for wait %s parent %s: got tenant=%s agent=%s depth=%d path=%v origin=%s",
			d.waitID, d.parent.ID, existing.TenantID, existing.AgentID, existing.CallDepth, existing.CallPath.Elements, existing.Origin)
	}
	if _, err := d.q.SetWaitChildRequest(d.ctx, db.SetWaitChildRequestParams{
		ID: d.waitID, ChildRequestID: uuid.NullUUID{UUID: existing.ID, Valid: true},
	}); err != nil {
		return domain.SubagentDispatched{}, nil, fmt.Errorf("set wait child request for existing child %s: %w", existing.ID, err)
	}
	return domain.SubagentDispatched{
		WaitID: d.waitID, PendingID: d.pending.ID, ChildRequestID: existing.ID,
		ChildRequestKey: existing.RequestID, TargetAgentID: targetAgentID,
	}, nil, nil
}

func sameCallPath(actual pgtype.Array[uuid.UUID], expected []uuid.UUID) bool {
	if len(actual.Elements) != len(expected) {
		return false
	}
	for i := range expected {
		if actual.Elements[i] != expected[i] {
			return false
		}
	}
	return true
}

func resolveSubagentWaitError(ctx context.Context, q *db.Queries, requestUUID, waitID uuid.UUID, code, message string) error {
	payload, err := json.Marshal(map[string]string{"code": code, "message": message})
	if err != nil {
		return fmt.Errorf("marshal subagent error resolution for wait %s: %w", waitID, err)
	}
	rows, err := q.ResolveWait(ctx, db.ResolveWaitParams{
		ID: waitID, RequestUUID: requestUUID,
		ResolutionKind: "error", ResolutionSource: "runtime", Resolution: payload,
	})
	if err != nil {
		return fmt.Errorf("resolve rejected subagent wait %s: %w", waitID, err)
	}
	if rows != 1 {
		return fmt.Errorf("rejected subagent wait %s could not be resolved (rows=%d)", waitID, rows)
	}
	return nil
}

func isRequestIDCollision(err error) bool {
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) || pgErr.Code != "23505" {
		return false
	}
	if pgErr.ConstraintName == "requests_agent_key" {
		return true
	}
	// Handles servers/tests that omit the constraint name but include the
	// Postgres unique-violation detail for the tenant/agent/request_id key.
	return pgErr.ConstraintName == "" && strings.Contains(pgErr.Detail, "Key (tenant_id, agent_id, request_id)=")
}
