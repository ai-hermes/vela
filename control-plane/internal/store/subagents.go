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
	"github.com/ai-hermes/vela/control-plane/internal/metrics"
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
	// modelCapabilities holds runtime capabilities probed before the
	// observation transaction opened, keyed by target binding id. Missing
	// entries mean undeclared/unsupported and resolve to the runtime default.
	modelCapabilities map[uuid.UUID]bool
}

// dispatchSubagentWaitTx performs the subagent_call dispatch steps inside the
// wait-open transaction (waits design §5.2). Validation failures that have a
// protocol error code resolve the just-opened wait as an error so the runtime
// tool returns an error result and the parent run continues; no child request
// is created in those cases. Target unavailability (deleted/disabled Agent,
// missing binding, unprovisioned dedicated aggregate) returns
// domain.ErrSubagentTargetUnavailable without resolving the wait: the caller
// commits the wait open so its deadline applies and retries dispatch on later
// observations. Target resolution runs before budget reservation so failed
// attempts cannot leak reservations.
func dispatchSubagentWaitTx(ctx context.Context, tx pgx.Tx, q *db.Queries, tenantID string,
	parentRequestID, waitID uuid.UUID, pending domain.PendingInput, now time.Time,
	limits domain.SubagentLimits, quotaDefaults domain.TenantQuotaLimits, quotaLocked bool,
	modelCapabilities map[uuid.UUID]bool) (domain.SubagentDispatched, *domain.SubagentRejection, error) {
	parent, err := q.GetSubagentParentContext(ctx, db.GetSubagentParentContextParams{
		ID: parentRequestID, TenantID: tenantID,
	})
	if err != nil {
		return domain.SubagentDispatched{}, nil, fmt.Errorf("load subagent parent context %s: %w", parentRequestID, err)
	}
	d := &subagentDispatcher{
		ctx: ctx, tx: tx, q: q, tenantID: tenantID, waitID: waitID,
		pending: pending, now: now, limits: limits, parent: parent,
		modelCapabilities: modelCapabilities,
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
	rootID, rejected, err := d.checkCallTree(targetAgentID)
	if err != nil || rejected != nil {
		return domain.SubagentDispatched{}, rejected, err
	}
	// Resolve the target binding before reserving tree budget: unavailable
	// targets are retried by later observations and must not leak a
	// reservation while the wait stays open without a child.
	bindingID, harnessID, err := d.resolveTargetBinding(targetAgentID)
	if err != nil {
		return domain.SubagentDispatched{}, nil, err
	}
	// Check quota after shared/dedicated target resolution and before taking
	// the call-tree root lock or reserving any budget. Unlike an unavailable
	// target, this rejection is final for the current wait.
	if quotaLocked {
		rejection, err := checkTenantQuotaTx(ctx, q, tenantID, quotaDefaults)
		if err != nil {
			return domain.SubagentDispatched{}, nil, err
		}
		if rejection != nil {
			metrics.IncTenantQuotaRejection(rejection.Quota, "subagent")
			return d.reject(domain.SubagentCodeQuotaExceeded, rejection.Error())
		}
	}
	budgetTokens, deadline, rejected, err := d.reserveTreeBudget(rootID)
	if err != nil || rejected != nil {
		return domain.SubagentDispatched{}, rejected, err
	}
	return d.insertChild(args, targetAgentID, bindingID, harnessID, rootID, budgetTokens, deadline)
}

func (d *subagentDispatcher) reject(code domain.SubagentCode, message string) (domain.SubagentDispatched, *domain.SubagentRejection, error) {
	if err := resolveSubagentWaitError(d.ctx, d.q, d.parent.ID, d.waitID, code, message); err != nil {
		return domain.SubagentDispatched{}, nil, err
	}
	return domain.SubagentDispatched{}, &domain.SubagentRejection{
		WaitID: d.waitID, PendingID: d.pending.ID, Kind: d.pending.Kind,
		Code: code,
	}, nil
}

func (d *subagentDispatcher) resolveAlias(alias string) (uuid.UUID, error) {
	return resolveSubagentAliasWith(d.ctx, d.q, d.parent.TenantID, d.parent.AgentID, alias)
}

func (d *subagentDispatcher) checkCallTree(targetAgentID uuid.UUID) (uuid.UUID, *domain.SubagentRejection, error) {
	inAncestors, err := d.q.SubagentTargetInAncestors(d.ctx, db.SubagentTargetInAncestorsParams{
		RequestID: d.parent.ID, TargetAgentID: targetAgentID, TenantID: d.parent.TenantID,
	})
	if err != nil {
		return uuid.Nil, nil, fmt.Errorf("check subagent call cycle for wait %s: %w", d.waitID, err)
	}
	if inAncestors {
		_, rejection, rejErr := d.reject(domain.SubagentCodeCycle, "subagent call cycle detected")
		return uuid.Nil, rejection, rejErr
	}
	if int(d.parent.CallDepth)+1 > d.limits.MaxDepth {
		_, rejection, rejErr := d.reject(domain.SubagentCodeDepthExceeded, "subagent call depth exceeded")
		return uuid.Nil, rejection, rejErr
	}
	rootID := d.parent.ID
	if d.parent.RootRequestID.Valid {
		rootID = d.parent.RootRequestID.UUID
	}
	return rootID, nil, nil
}

// ensureSubagentTreeLocked locks the root request row and returns the shared
// call-tree ledger, creating it lazily for legacy/manual roots. The root row
// lock serializes all dispatches and settlements in the tree and follows the
// existing descendant->ancestor lock ordering. Legacy roots with NULL budget
// columns fall back to the configured defaults anchored at the root's DB
// created_at, using the DB clock consistently.
func ensureSubagentTreeLocked(ctx context.Context, q *db.Queries, tenantID string, rootID uuid.UUID,
	limits domain.SubagentLimits) (db.GetSubagentTreeForUpdateRow, error) {
	root, err := q.LockSubagentRoot(ctx, db.LockSubagentRootParams{ID: rootID, TenantID: tenantID})
	if err != nil {
		return db.GetSubagentTreeForUpdateRow{}, fmt.Errorf("lock subagent root %s: %w", rootID, err)
	}
	limitTokens := limits.MaxTokens
	if root.BudgetTokens.Valid {
		limitTokens = root.BudgetTokens.Int64
	}
	deadline := time.Time{}
	if root.BudgetDeadlineAt.Valid {
		deadline = root.BudgetDeadlineAt.Time
	} else if root.CreatedAt.Valid {
		deadline = root.CreatedAt.Time.Add(limits.MaxDuration)
	}
	// Protect a fair share for the root's own usage among the root and its
	// maximum concurrent children. The share is released at root settlement;
	// children can never reserve it away.
	rootReservation := limitTokens / int64(limits.MaxFanout+1)
	if rootReservation < 0 {
		rootReservation = 0
	}
	if _, err := q.EnsureSubagentTree(ctx, db.EnsureSubagentTreeParams{
		RootRequestID: rootID, TenantID: tenantID, LimitTokens: limitTokens,
		RootReserved: rootReservation,
		DeadlineAt:   pgtype.Timestamptz{Time: deadline, Valid: !deadline.IsZero()},
	}); err != nil {
		return db.GetSubagentTreeForUpdateRow{}, fmt.Errorf("ensure subagent tree %s: %w", rootID, err)
	}
	tree, err := q.GetSubagentTreeForUpdate(ctx, db.GetSubagentTreeForUpdateParams{
		RootRequestID: rootID, TenantID: tenantID,
	})
	if err != nil {
		return db.GetSubagentTreeForUpdateRow{}, fmt.Errorf("load subagent tree %s: %w", rootID, err)
	}
	return tree, nil
}

func (d *subagentDispatcher) reserveTreeBudget(rootID uuid.UUID) (int64, time.Time, *domain.SubagentRejection, error) {
	tree, err := ensureSubagentTreeLocked(d.ctx, d.q, d.parent.TenantID, rootID, d.limits)
	if err != nil {
		return 0, time.Time{}, nil, err
	}
	activeChildren, err := d.q.CountActiveSubagentChildren(d.ctx, db.CountActiveSubagentChildrenParams{
		TenantID: d.parent.TenantID, ParentRequestID: d.parent.ID,
	})
	if err != nil {
		return 0, time.Time{}, nil, fmt.Errorf("count active subagent children for parent %s: %w", d.parent.ID, err)
	}
	if int(activeChildren) >= d.limits.MaxFanout {
		_, rejection, rejErr := d.reject(domain.SubagentCodeBudgetExceeded, "subagent fanout limit exceeded")
		return 0, time.Time{}, rejection, rejErr
	}
	dbNow, err := d.q.SelectDBClock(d.ctx)
	if err != nil {
		return 0, time.Time{}, nil, fmt.Errorf("read DB clock for subagent budget wait %s: %w", d.waitID, err)
	}
	if tree.DeadlineAt.Valid && dbNow.After(tree.DeadlineAt.Time) {
		_, rejection, rejErr := d.reject(domain.SubagentCodeBudgetExceeded, "subagent call tree deadline exceeded")
		return 0, time.Time{}, rejection, rejErr
	}
	remaining := tree.LimitTokens - tree.UsedTokens - tree.ReservedTokens
	if remaining <= 0 {
		_, rejection, rejErr := d.reject(domain.SubagentCodeBudgetExceeded, "subagent token budget exhausted")
		return 0, time.Time{}, rejection, rejErr
	}
	treeChildren, err := d.q.CountSubagentTreeChildren(d.ctx, db.CountSubagentTreeChildrenParams{
		TenantID: d.parent.TenantID, RootRequestID: rootID,
	})
	if err != nil {
		return 0, time.Time{}, nil, fmt.Errorf("count subagent call tree children for root %s: %w", rootID, err)
	}
	if int(treeChildren) >= d.limits.MaxCalls {
		_, rejection, rejErr := d.reject(domain.SubagentCodeBudgetExceeded, "subagent call budget exceeded")
		return 0, time.Time{}, rejection, rejErr
	}
	// Reserve a fair share of the remaining tree budget under the root lock.
	// Every reservation is <= remaining, so reserved+used can never exceed the
	// tree limit through concurrent sibling allocations; unused reservation is
	// refunded on settlement and actual reported usage is charged instead.
	slots := d.limits.MaxFanout - int(activeChildren)
	if slots < 1 {
		slots = 1
	}
	reservation := remaining / int64(slots)
	if reservation <= 0 {
		reservation = 1
	}
	if reservation > remaining {
		reservation = remaining
	}
	reserved, err := d.q.ReserveSubagentTreeBudget(d.ctx, db.ReserveSubagentTreeBudgetParams{
		RootRequestID: rootID, Reservation: reservation, TenantID: d.parent.TenantID,
	})
	if err != nil {
		return 0, time.Time{}, nil, fmt.Errorf("reserve subagent tree budget for root %s: %w", rootID, err)
	}
	return reservation, reserved.DeadlineAt.Time, nil, nil
}

func (d *subagentDispatcher) resolveTargetBinding(targetAgentID uuid.UUID) (uuid.UUID, string, error) {
	targetAgent, err := d.q.GetAgentForKeyShare(d.ctx, db.GetAgentForKeyShareParams{TenantID: d.parent.TenantID, ID: targetAgentID})
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return uuid.Nil, "", fmt.Errorf("%w: target agent %s was deleted", domain.ErrSubagentTargetUnavailable, targetAgentID)
		}
		return uuid.Nil, "", fmt.Errorf("subagent target agent %s is unavailable: %w", targetAgentID, err)
	}
	if !targetAgent.Enabled {
		return uuid.Nil, "", fmt.Errorf("%w: target agent %s is disabled", domain.ErrSubagentTargetUnavailable, targetAgentID)
	}
	if targetAgent.IsolationPolicy == "dedicated" {
		return d.resolveDedicatedBinding(targetAgentID)
	}
	bindingRow, bindingErr := d.q.GetAgentBinding(d.ctx, db.GetAgentBindingParams{
		TenantID: d.parent.TenantID, AgentID: targetAgentID,
	})
	if bindingErr != nil {
		if errors.Is(bindingErr, pgx.ErrNoRows) {
			return uuid.Nil, "", fmt.Errorf("%w: target agent %s binding is missing", domain.ErrSubagentTargetUnavailable, targetAgentID)
		}
		return uuid.Nil, "", fmt.Errorf("subagent target agent %s binding is unavailable: %w", targetAgentID, bindingErr)
	}
	if bindingRow.TenantID != d.parent.TenantID || bindingRow.AgentID != targetAgentID {
		return uuid.Nil, "", fmt.Errorf("%w: target agent %s binding does not match tenant/agent", domain.ErrSubagentTargetUnavailable, targetAgentID)
	}
	return bindingRow.ID, bindingRow.HarnessID, nil
}

func (d *subagentDispatcher) resolveDedicatedBinding(targetAgentID uuid.UUID) (uuid.UUID, string, error) {
	activeBinding, bindingErr := d.q.GetActiveAggregateBindingID(d.ctx, db.GetActiveAggregateBindingIDParams{
		TenantID: d.parent.TenantID, AgentID: targetAgentID, AggregateID: d.parent.AggregateID,
	})
	if bindingErr != nil {
		if errors.Is(bindingErr, pgx.ErrNoRows) {
			return uuid.Nil, "", fmt.Errorf("%w: target agent %s aggregate %s is not provisioned",
				domain.ErrSubagentTargetUnavailable, targetAgentID, d.parent.AggregateID)
		}
		return uuid.Nil, "", fmt.Errorf("load subagent aggregate binding for agent %s aggregate %s: %w",
			targetAgentID, d.parent.AggregateID, bindingErr)
	}
	if !activeBinding.Valid {
		return uuid.Nil, "", fmt.Errorf("%w: target agent %s aggregate %s is not provisioned",
			domain.ErrSubagentTargetUnavailable, targetAgentID, d.parent.AggregateID)
	}
	bindingRow, err := d.q.GetBinding(d.ctx, activeBinding.UUID)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return uuid.Nil, "", fmt.Errorf("%w: target agent %s aggregate binding is missing", domain.ErrSubagentTargetUnavailable, targetAgentID)
		}
		return uuid.Nil, "", fmt.Errorf("load subagent aggregate binding row %s: %w", activeBinding.UUID, err)
	}
	if bindingRow.TenantID != d.parent.TenantID || bindingRow.AgentID != targetAgentID ||
		!bindingRow.AggregateID.Valid || bindingRow.AggregateID.String != d.parent.AggregateID {
		return uuid.Nil, "", fmt.Errorf("%w: target agent %s aggregate binding is stale", domain.ErrSubagentTargetUnavailable, targetAgentID)
	}
	return bindingRow.ID, bindingRow.HarnessID, nil
}

func (d *subagentDispatcher) insertChild(args domain.CallAgentArguments, targetAgentID, bindingID uuid.UUID,
	harnessID string, rootID uuid.UUID, budgetTokens int64, deadline time.Time) (domain.SubagentDispatched, *domain.SubagentRejection, error) {
	prompt := args.Prompt
	promptHash := domain.HashPrompt(prompt)
	var artifacts []byte
	if len(args.Artifacts) > 0 {
		artifacts = append([]byte(nil), args.ArtifactsJSON...)
	}
	// Resolve the child's own default model from its active revision (pinned to
	// this child request in the same transaction) and the child runtime's known
	// modelSelection capability. call_agent never inherits the parent model,
	// and an unsupported or undeclared runtime keeps the runtime default (nil)
	// instead of silently binding a model the runtime cannot honor.
	var childModel *domain.ModelRef
	revision, revisionErr := d.q.GetActiveConfigRevision(d.ctx, db.GetActiveConfigRevisionParams{
		TenantID: d.parent.TenantID, AgentID: targetAgentID,
	})
	if revisionErr == nil {
		if d.modelCapabilities[bindingID] {
			childModel = domain.ModelParamsFromConfig(revision.Config).DefaultModel
		}
	} else if !errors.Is(revisionErr, pgx.ErrNoRows) {
		return domain.SubagentDispatched{}, nil, fmt.Errorf("load child agent active revision for wait %s: %w", d.waitID, revisionErr)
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
			BudgetTokens:     pgtype.Int8{Int64: budgetTokens, Valid: true},
			BudgetDeadlineAt: pgtype.Timestamptz{Time: deadline, Valid: !deadline.IsZero()},
			Artifacts:        artifacts,
			Model:            encodeRequestModel(childModel),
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
		// ON CONFLICT (parent_wait_id) DO NOTHING: the wait was just created in
		// this transaction, so an existing child for this parent_wait_id is an
		// anomalous/lineage-mismatched row. Fail the observation (rollback for
		// retry) instead of reusing another request's child.
		existing, lookupErr := d.q.GetSubagentChildByParentWait(d.ctx, db.GetSubagentChildByParentWaitParams{
			ParentWaitID: d.waitID, TenantID: d.parent.TenantID,
		})
		if lookupErr != nil {
			return domain.SubagentDispatched{}, nil, fmt.Errorf("load existing subagent child for wait %s: %w", d.waitID, lookupErr)
		}
		return domain.SubagentDispatched{}, nil, &domain.SubagentLineageError{
			WaitID: d.waitID, PendingID: d.pending.ID, ParentRequestID: d.parent.ID,
			TenantID: d.parent.TenantID, ExistingChildID: existing.ID,
		}
	}
	if !created {
		return domain.SubagentDispatched{}, nil, fmt.Errorf("subagent request_id collision retries exhausted for wait %s parent %s", d.waitID, d.parent.ID)
	}
	if err := pinRequestConfigTx(d.ctx, d.tx, childID); err != nil {
		return domain.SubagentDispatched{}, nil, err
	}
	if _, err := d.tx.Exec(d.ctx, `
INSERT INTO vela.request_pricing_pins (request_id, version, digest)
SELECT $1, version, digest FROM vela.request_pricing_pins WHERE request_id = $2`, childID, rootID); err != nil {
		return domain.SubagentDispatched{}, nil, fmt.Errorf("copy root pricing pin for child %s: %w", childID, err)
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

// resolveSubagentModelCapabilities probes the target runtime capabilities for
// the subagent_call pendings in one observation. It runs before the
// observation transaction opens because Capabilities is runtime network I/O and
// must never execute while a transaction (or its row locks) is held. Results
// are keyed by target binding id; targets that cannot be resolved or whose
// probe fails are omitted, which the transaction path treats as an undeclared
// capability (runtime default model). The transaction re-resolves and validates
// aliases, targets and budgets authoritatively.
func (s *Store) resolveSubagentModelCapabilities(ctx context.Context, observation domain.RequestObservation) map[uuid.UUID]bool {
	probe := s.modelSelectionCapability()
	if probe == nil {
		return nil
	}
	hasSubagentCall := false
	for _, pending := range observation.PendingInputs {
		if pending.Kind == "subagent_call" && pending.ID != "" {
			hasSubagentCall = true
			break
		}
	}
	if !hasSubagentCall {
		return nil
	}
	q := s.queries
	row, err := q.GetRequestByID(ctx, observation.RequestID)
	if err != nil {
		return nil
	}
	preview := row.VelaAgentRequest
	if preview.RuntimeObservedAt.Valid && !observation.IssuedAt.After(preview.RuntimeObservedAt.Time) {
		return nil
	}
	if preview.Status != "admitted" || !preview.ActorSubmissionID.Valid ||
		preview.ActorSubmissionID.Int64 != observation.SubmissionID || preview.CancelRequestedAt.Valid {
		return nil
	}
	now, err := q.SelectDBClock(ctx)
	if err != nil {
		return nil
	}
	possible, err := subagentDispatchPossible(ctx, q, preview.TenantID, observation.RequestID, observation.PendingInputs, now)
	if err != nil || !possible {
		return nil
	}
	parent, err := q.GetSubagentParentContext(ctx, db.GetSubagentParentContextParams{
		ID: observation.RequestID, TenantID: preview.TenantID,
	})
	if err != nil {
		return nil
	}
	d := &subagentDispatcher{ctx: ctx, q: q, tenantID: preview.TenantID, parent: parent}
	capabilities := make(map[uuid.UUID]bool)
	for _, pending := range observation.PendingInputs {
		if pending.Kind != "subagent_call" || pending.ID == "" {
			continue
		}
		args, err := domain.ParseCallAgentArguments(pending.Arguments)
		if err != nil {
			continue
		}
		targetAgentID, err := d.resolveAlias(args.Agent)
		if err != nil {
			continue
		}
		bindingID, harnessID, err := d.resolveTargetBinding(targetAgentID)
		if err != nil {
			continue
		}
		if _, seen := capabilities[bindingID]; seen {
			continue
		}
		// Children without a revision default never bind a model, so skip
		// the runtime capability probe entirely.
		revision, revisionErr := q.GetActiveConfigRevision(ctx, db.GetActiveConfigRevisionParams{
			TenantID: preview.TenantID, AgentID: targetAgentID,
		})
		if revisionErr != nil || domain.ModelParamsFromConfig(revision.Config).DefaultModel == nil {
			continue
		}
		supported, probeErr := probe(ctx, domain.Request{
			TenantID: preview.TenantID, AgentID: targetAgentID,
			BindingID: bindingID, HarnessID: harnessID,
		})
		if probeErr != nil {
			// Unavailable, unprobed or malformed capabilities count as
			// undeclared: the child uses the runtime default model.
			supported = false
		}
		capabilities[bindingID] = supported
	}
	return capabilities
}

func resolveSubagentWaitError(ctx context.Context, q *db.Queries, requestUUID, waitID uuid.UUID, code domain.SubagentCode, message string) error {
	payload, err := json.Marshal(map[string]string{"code": string(code), "message": message})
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

// isRequestIDCollision identifies the tenant/agent/request_id unique
// constraint only by its Postgres constraint name (never by locale-dependent
// error detail text).
func isRequestIDCollision(err error) bool {
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) || pgErr.Code != "23505" {
		return false
	}
	return pgErr.ConstraintName == "requests_agent_key"
}
