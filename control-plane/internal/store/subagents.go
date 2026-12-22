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
)

const subagentRequestIDSuffixAttempts = 5

// dispatchSubagentWaitTx performs the subagent_call dispatch steps inside the
// wait-open transaction (waits design §5.2). Every validation failure resolves
// the just-opened wait as an error so the runtime tool returns an error result
// and the parent run continues; no child request is created in those cases.
func dispatchSubagentWaitTx(ctx context.Context, tx pgx.Tx, q *db.Queries, tenantID string, parentID, waitID uuid.UUID,
	pending domain.PendingInput, now time.Time) (domain.SubagentDispatched, *domain.SubagentRejection, error) {
	parent, err := q.GetSubagentParentContext(ctx, db.GetSubagentParentContextParams{
		ID: parentID, TenantID: tenantID,
	})
	if err != nil {
		return domain.SubagentDispatched{}, nil, fmt.Errorf("load subagent parent context: %w", err)
	}
	reject := func(code, message string) (domain.SubagentDispatched, *domain.SubagentRejection, error) {
		if resolveErr := resolveSubagentWaitError(ctx, q, parent.ID, waitID, code, message); resolveErr != nil {
			return domain.SubagentDispatched{}, nil, resolveErr
		}
		return domain.SubagentDispatched{}, &domain.SubagentRejection{
			WaitID: waitID, PendingID: pending.ID, Kind: pending.Kind, Name: pending.Name,
			Code: code, Message: message,
		}, nil
	}
	// 1. Validate the fixed call_agent argument shape.
	args, err := domain.ParseCallAgentArguments(pending.Arguments)
	if err != nil {
		return reject("invalid_arguments", "invalid call_agent arguments")
	}
	limits, err := domain.SubagentLimitsFromEnv()
	if err != nil {
		return domain.SubagentDispatched{}, nil, fmt.Errorf("load subagent limits: %w", err)
	}
	// 2. Resolve the alias against the caller's active revision alias table only.
	targetAgentID, err := resolveSubagentAliasWith(ctx, q, parent.TenantID, parent.AgentID, args.Agent)
	if err != nil {
		if errors.Is(err, domain.ErrNoActiveConfigRevision) || errors.Is(err, domain.ErrAliasNotFound) ||
			errors.Is(err, domain.ErrInvalidAlias) {
			return reject("forbidden", "subagent alias is not allowed")
		}
		return domain.SubagentDispatched{}, nil, fmt.Errorf("resolve subagent alias: %w", err)
	}
	// 3. Cycle, depth, fanout, and call-tree budget checks.
	inAncestors, err := q.SubagentTargetInAncestors(ctx, db.SubagentTargetInAncestorsParams{
		RequestID: parent.ID, TargetAgentID: targetAgentID, TenantID: parent.TenantID,
	})
	if err != nil {
		return domain.SubagentDispatched{}, nil, fmt.Errorf("check subagent call cycle: %w", err)
	}
	if inAncestors {
		return reject("cycle", "subagent call cycle detected")
	}
	if int(parent.CallDepth)+1 > limits.MaxDepth {
		return reject("depth_exceeded", "subagent call depth exceeded")
	}
	activeChildren, err := q.CountActiveSubagentChildren(ctx, db.CountActiveSubagentChildrenParams{
		TenantID: parent.TenantID, ParentRequestID: parent.ID,
	})
	if err != nil {
		return domain.SubagentDispatched{}, nil, fmt.Errorf("count active subagent children: %w", err)
	}
	if int(activeChildren) >= limits.MaxFanout {
		return reject("budget_exceeded", "subagent fanout limit exceeded")
	}
	rootID := parent.ID
	if parent.RootRequestID.Valid {
		rootID = parent.RootRequestID.UUID
	}
	if err := q.LockSubagentBudget(ctx, parent.TenantID, rootID.String()); err != nil {
		return domain.SubagentDispatched{}, nil, fmt.Errorf("lock subagent call tree budget: %w", err)
	}
	if parent.RootCreatedAt.Valid && now.After(parent.RootCreatedAt.Time.Add(limits.MaxDuration)) {
		return reject("budget_exceeded", "subagent call tree deadline exceeded")
	}
	treeChildren, err := q.CountSubagentTreeChildren(ctx, db.CountSubagentTreeChildrenParams{
		TenantID: parent.TenantID, RootRequestID: rootID,
	})
	if err != nil {
		return domain.SubagentDispatched{}, nil, fmt.Errorf("count subagent call tree children: %w", err)
	}
	if int(treeChildren) >= limits.MaxCalls {
		return reject("budget_exceeded", "subagent call budget exceeded")
	}
	// 4. Resolve the target Agent and its pinned binding in the same tenant.
	targetAgent, err := q.GetAgent(ctx, db.GetAgentParams{TenantID: parent.TenantID, ID: targetAgentID})
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return reject("forbidden", "target agent is unavailable")
		}
		return domain.SubagentDispatched{}, nil, fmt.Errorf("load subagent target agent: %w", err)
	}
	if !targetAgent.Enabled {
		return reject("forbidden", "target agent is disabled")
	}
	var bindingID uuid.UUID
	var harnessID string
	if targetAgent.IsolationPolicy == "dedicated" {
		activeBinding, bindingErr := q.GetActiveAggregateBindingID(ctx, db.GetActiveAggregateBindingIDParams{
			TenantID: parent.TenantID, AgentID: targetAgentID, AggregateID: parent.AggregateID,
		})
		if errors.Is(bindingErr, pgx.ErrNoRows) || !activeBinding.Valid {
			return reject("unavailable", "target agent aggregate is not provisioned")
		}
		if bindingErr != nil {
			return domain.SubagentDispatched{}, nil, fmt.Errorf("load subagent aggregate binding: %w", bindingErr)
		}
		bindingRow, bindingErr := q.GetBinding(ctx, activeBinding.UUID)
		if bindingErr != nil {
			if errors.Is(bindingErr, pgx.ErrNoRows) {
				return reject("unavailable", "target agent aggregate is not provisioned")
			}
			return domain.SubagentDispatched{}, nil, fmt.Errorf("load subagent aggregate binding row: %w", bindingErr)
		}
		if bindingRow.TenantID != parent.TenantID || bindingRow.AgentID != targetAgentID ||
			!bindingRow.AggregateID.Valid || bindingRow.AggregateID.String != parent.AggregateID {
			return reject("unavailable", "target agent aggregate binding is stale")
		}
		bindingID, harnessID = bindingRow.ID, bindingRow.HarnessID
	} else {
		bindingRow, bindingErr := q.GetAgentBinding(ctx, db.GetAgentBindingParams{
			TenantID: parent.TenantID, AgentID: targetAgentID,
		})
		if bindingErr != nil {
			if errors.Is(bindingErr, pgx.ErrNoRows) {
				return reject("unavailable", "target agent binding is unavailable")
			}
			return domain.SubagentDispatched{}, nil, fmt.Errorf("load subagent target binding: %w", bindingErr)
		}
		if bindingRow.TenantID != parent.TenantID || bindingRow.AgentID != targetAgentID {
			return reject("unavailable", "target agent binding is unavailable")
		}
		bindingID, harnessID = bindingRow.ID, bindingRow.HarnessID
	}
	// 5. Insert the child request (identity = parent_wait_id) with a
	// tenant-namespace "sub:" request id and random-suffix retry on collision.
	prompt := args.Prompt
	promptHash := domain.HashPrompt(prompt)
	childID := uuid.New()
	baseRequestID := "sub:" + waitID.String()
	requestID := baseRequestID
	created := false
	for attempt := 0; attempt < subagentRequestIDSuffixAttempts; attempt++ {
		if attempt > 0 {
			suffix := strings.ReplaceAll(uuid.NewString(), "-", "")[:8]
			requestID = baseRequestID + ":" + suffix
		}
		// A request_id collision (Q10) aborts the current transaction unless
		// guarded by a savepoint, so retry inside a subtransaction.
		if _, err := tx.Exec(ctx, "SAVEPOINT subagent_request_insert"); err != nil {
			return domain.SubagentDispatched{}, nil, fmt.Errorf("create subagent insert savepoint: %w", err)
		}
		rows, insertErr := q.InsertSubagentRequest(ctx, db.InsertSubagentRequestParams{
			ID: childID, TenantID: parent.TenantID, HarnessID: harnessID,
			RequestID: requestID, AggregateID: parent.AggregateID,
			Prompt: prompt, PromptHash: promptHash,
			AgentID: targetAgentID, BindingID: bindingID,
			ParentRequestID: parent.ID, RootRequestID: rootID, ParentWaitID: waitID,
		})
		if insertErr != nil {
			if _, rollbackErr := tx.Exec(ctx, "ROLLBACK TO SAVEPOINT subagent_request_insert"); rollbackErr != nil {
				return domain.SubagentDispatched{}, nil, fmt.Errorf("rollback subagent insert savepoint: %w", rollbackErr)
			}
			if _, releaseErr := tx.Exec(ctx, "RELEASE SAVEPOINT subagent_request_insert"); releaseErr != nil {
				return domain.SubagentDispatched{}, nil, fmt.Errorf("release subagent insert savepoint: %w", releaseErr)
			}
			if isRequestIDCollision(insertErr) {
				continue
			}
			return domain.SubagentDispatched{}, nil, fmt.Errorf("insert subagent request: %w", insertErr)
		}
		if _, releaseErr := tx.Exec(ctx, "RELEASE SAVEPOINT subagent_request_insert"); releaseErr != nil {
			return domain.SubagentDispatched{}, nil, fmt.Errorf("release subagent insert savepoint: %w", releaseErr)
		}
		if rows == 1 {
			created = true
			break
		}
		// ON CONFLICT (parent_wait_id) DO NOTHING: an earlier dispatch already
		// created the child for this wait. Read it back and verify lineage.
		existing, getErr := q.GetSubagentChildByParentWait(ctx, waitID)
		if getErr != nil {
			return domain.SubagentDispatched{}, nil, fmt.Errorf("load existing subagent child: %w", getErr)
		}
		if existing.TenantID != parent.TenantID || existing.AgentID != targetAgentID ||
			!existing.ParentRequestID.Valid || existing.ParentRequestID.UUID != parent.ID ||
			!existing.RootRequestID.Valid || existing.RootRequestID.UUID != rootID {
			return domain.SubagentDispatched{}, nil, errors.New("existing subagent child lineage mismatch")
		}
		if _, err := q.SetWaitChildRequest(ctx, db.SetWaitChildRequestParams{
			ID: waitID, ChildRequestID: uuid.NullUUID{UUID: existing.ID, Valid: true},
		}); err != nil {
			return domain.SubagentDispatched{}, nil, fmt.Errorf("set wait child request: %w", err)
		}
		return domain.SubagentDispatched{
			WaitID: waitID, PendingID: pending.ID, ChildRequestID: existing.ID,
			ChildRequestKey: existing.RequestID, TargetAgentID: targetAgentID,
		}, nil, nil
	}
	if !created {
		return domain.SubagentDispatched{}, nil, errors.New("subagent request_id collision retries exhausted")
	}
	// 6. Outbox event in the same transaction -> existing Relay/Dispatcher path.
	eventPayload, err := json.Marshal(domain.QueuedEvent{
		RequestDBID: childID, TenantID: parent.TenantID, HarnessID: harnessID,
		RequestID: requestID, Prompt: prompt, PromptHash: promptHash,
	})
	if err != nil {
		return domain.SubagentDispatched{}, nil, fmt.Errorf("marshal subagent queued event: %w", err)
	}
	if err := q.InsertOutbox(ctx, db.InsertOutboxParams{
		AggregateID: childID, EventType: domain.RequestQueuedEvent, Payload: eventPayload,
	}); err != nil {
		return domain.SubagentDispatched{}, nil, fmt.Errorf("insert subagent outbox: %w", err)
	}
	if updated, err := q.SetWaitChildRequest(ctx, db.SetWaitChildRequestParams{
		ID: waitID, ChildRequestID: uuid.NullUUID{UUID: childID, Valid: true},
	}); err != nil {
		return domain.SubagentDispatched{}, nil, fmt.Errorf("set wait child request: %w", err)
	} else if updated != 1 {
		return domain.SubagentDispatched{}, nil, errors.New("subagent wait already has a child request")
	}
	return domain.SubagentDispatched{
		WaitID: waitID, PendingID: pending.ID, ChildRequestID: childID,
		ChildRequestKey: requestID, TargetAgentID: targetAgentID,
	}, nil, nil
}

func resolveSubagentWaitError(ctx context.Context, q *db.Queries, requestUUID, waitID uuid.UUID, code, message string) error {
	payload, err := json.Marshal(map[string]string{"code": code, "message": message})
	if err != nil {
		return fmt.Errorf("marshal subagent error resolution: %w", err)
	}
	rows, err := q.ResolveWait(ctx, db.ResolveWaitParams{
		ID: waitID, RequestUUID: requestUUID,
		ResolutionKind: "error", ResolutionSource: "runtime", Resolution: payload,
	})
	if err != nil {
		return fmt.Errorf("resolve rejected subagent wait: %w", err)
	}
	if rows != 1 {
		return errors.New("rejected subagent wait could not be resolved")
	}
	return nil
}

func isRequestIDCollision(err error) bool {
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) || pgErr.Code != "23505" {
		return false
	}
	return pgErr.ConstraintName == "requests_agent_key" || pgErr.ConstraintName == ""
}
