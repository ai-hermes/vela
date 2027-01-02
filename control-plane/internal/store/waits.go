package store

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/callback"
	"github.com/ai-hermes/vela/control-plane/internal/db"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/ai-hermes/vela/control-plane/internal/metrics"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
)

const (
	defaultWaitTTL      = 168 * time.Hour
	maxWaitDisplayBytes = 16 << 10
)

// subagentDispatchPossible mirrors the wait conditions under which the
// observation loop can attempt child dispatch. It deliberately uses the
// nonlocking wait lookup so routine observations do not acquire tenant quota
// locks. The caller rechecks under the request row lock and retries if a
// concurrent observation made a wait dispatchable after this pre-read.
func subagentDispatchPossible(ctx context.Context, q *db.Queries, tenantID string, requestID uuid.UUID,
	pendingInputs []domain.PendingInput, now time.Time) (bool, error) {
	seen := make(map[string]struct{}, len(pendingInputs))
	for _, pending := range pendingInputs {
		if pending.Kind != "subagent_call" || pending.ID == "" {
			continue
		}
		if _, duplicate := seen[pending.ID]; duplicate {
			continue
		}
		seen[pending.ID] = struct{}{}
		wait, err := q.LookupSubmissionWaitByPending(ctx, db.GetSubmissionWaitByPendingParams{
			TenantID: tenantID, RequestUUID: requestID, PendingID: nullableText(pending.ID),
		})
		if errors.Is(err, pgx.ErrNoRows) {
			return true, nil
		}
		if err != nil {
			return false, fmt.Errorf("pre-read subagent wait %s: %w", pending.ID, err)
		}
		if wait.State == "open" && !wait.ChildRequestID.Valid &&
			(!wait.DeadlineAt.Valid || wait.DeadlineAt.Time.After(now)) {
			return true, nil
		}
	}
	return false, nil
}

// ObserveRequest applies one GET /submissions/:id observation. IssuedAt is
// the DB clock time captured when the reconciler loaded its candidate batch;
// only observations newer than runtime_observed_at are applied (I4). Missing
// pending ids may only void/clear waits created before IssuedAt, so a newer
// observation's wait cannot be removed by an older empty observation.
func (s *Store) ObserveRequest(ctx context.Context, observation domain.RequestObservation) (domain.ObservationResult, error) {
	for {
		result, err := s.observeRequestOnce(ctx, observation)
		if errors.Is(err, errRetryObservationForQuotaLock) {
			// A concurrent observation changed a wait from non-dispatchable
			// to dispatchable after the nonlocking pre-read. Restart so quota
			// is acquired before this transaction locks the request row.
			continue
		}
		return result, err
	}
}

var errRetryObservationForQuotaLock = errors.New("retry observation to acquire tenant quota before request lock")

func (s *Store) observeRequestOnce(ctx context.Context, observation domain.RequestObservation) (domain.ObservationResult, error) {
	if observation.IssuedAt.IsZero() {
		return domain.ObservationResult{}, errors.New("observation issued_at is required")
	}
	// Probe subagent target runtime capabilities before the transaction opens:
	// /capabilities is runtime network I/O and must never run inside a
	// transaction. The probe result only narrows which child model is stored;
	// the transaction below re-resolves aliases, targets and budgets.
	modelCapabilities := s.resolveSubagentModelCapabilities(ctx, observation)
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return domain.ObservationResult{}, fmt.Errorf("begin observation transaction: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	q := s.queries.WithTx(tx)
	hasSubagentCall := false
	for _, pending := range observation.PendingInputs {
		if pending.Kind == "subagent_call" {
			hasSubagentCall = true
			break
		}
	}
	quotaLocked, quotaReady := false, false
	var now time.Time
	if hasSubagentCall {
		// Resolve the immutable tenant and check for actual dispatch work
		// without locking rows. Observations with existing children, resolved
		// waits, or stale state must not serialize tenant submissions.
		row, err := q.GetRequestByID(ctx, observation.RequestID)
		if errors.Is(err, pgx.ErrNoRows) {
			return domain.ObservationResult{}, nil
		}
		if err != nil {
			return domain.ObservationResult{}, fmt.Errorf("load request tenant for observation: %w", err)
		}
		preview := row.VelaAgentRequest
		if preview.RuntimeObservedAt.Valid && !observation.IssuedAt.After(preview.RuntimeObservedAt.Time) {
			return domain.ObservationResult{}, nil
		}
		if preview.Status == "admitted" && preview.ActorSubmissionID.Valid &&
			preview.ActorSubmissionID.Int64 == observation.SubmissionID && !preview.CancelRequestedAt.Valid {
			now, err = q.SelectDBClock(ctx)
			if err != nil {
				return domain.ObservationResult{}, fmt.Errorf("read DB clock for observation pre-read: %w", err)
			}
			dispatchPossible, err := subagentDispatchPossible(ctx, q, preview.TenantID, observation.RequestID, observation.PendingInputs, now)
			if err != nil {
				return domain.ObservationResult{}, err
			}
			if dispatchPossible {
				if err := lockEmergencyAdmission(ctx, tx, preview.TenantID); err != nil {
					return domain.ObservationResult{}, err
				}
				covered, err := emergencyCancellationPending(ctx, tx, preview.TenantID, preview.CreatedAt.Time)
				if err != nil || covered {
					return domain.ObservationResult{}, err
				}
				quotaReady = true
				// Observations that may dispatch still use the authoritative
				// quota -> request -> tree order, including live usage charges.
				quotaLocked, err = lockTenantQuotaTx(ctx, tx, q, preview.TenantID, s.quotaDefaults)
				if err != nil {
					return domain.ObservationResult{}, err
				}
			}
		}
	}
	request, err := q.GetRequestForWaitUpdate(ctx, observation.RequestID)
	if errors.Is(err, pgx.ErrNoRows) {
		return domain.ObservationResult{}, nil
	}
	if err != nil {
		return domain.ObservationResult{}, fmt.Errorf("lock request for observation: %w", err)
	}
	if request.Status != "admitted" || !request.ActorSubmissionID.Valid ||
		request.ActorSubmissionID.Int64 != observation.SubmissionID || request.CancelRequestedAt.Valid {
		return domain.ObservationResult{}, nil
	}
	if request.RuntimeObservedAt.Valid && !observation.IssuedAt.After(request.RuntimeObservedAt.Time) {
		return domain.ObservationResult{}, nil
	}
	if now.IsZero() {
		now, err = q.SelectDBClock(ctx)
		if err != nil {
			return domain.ObservationResult{}, fmt.Errorf("read DB clock for observation: %w", err)
		}
	}
	if hasSubagentCall && !quotaReady {
		dispatchPossible, err := subagentDispatchPossible(ctx, q, request.TenantID, observation.RequestID, observation.PendingInputs, now)
		if err != nil {
			return domain.ObservationResult{}, err
		}
		if dispatchPossible {
			// The pre-read raced with another observation. Returning rolls back
			// the request row lock before the outer retry acquires quota.
			return domain.ObservationResult{}, errRetryObservationForQuotaLock
		}
	}
	var quotaCharged int64
	// Tenant quota accounting charges every request's own cumulative usage[]
	// (root or child). The call-tree budget below is an independent ledger.
	if observation.UsageTokens > 0 {
		quotaCharged, err = s.chargeTenantQuotaUsageTx(ctx, q, observation.RequestID, observation.UsageTokens, now)
		if err != nil {
			return domain.ObservationResult{}, err
		}
	}
	// Charge root-visible live usage promptly (v2 §7.1) before admitting any
	// new subagent calls in this observation.
	if observation.UsageTokens > 0 && !request.RootRequestID.Valid && !request.ParentWaitID.Valid {
		if err := s.chargeObservedRootUsage(ctx, q, request, observation.UsageTokens, s.subagentLimits); err != nil {
			return domain.ObservationResult{}, err
		}
	}
	// Cache the observed state before dispatching children. In particular, an
	// interrupted parent no longer occupies a tenant concurrency slot when its
	// subagent call is admitted. The write is invisible outside this transaction
	// and does not bump updated_at; wait changes below still do so when needed.
	runtimeState := normalizeRuntimeState(observation.RuntimeState)
	runtimeStateParam := pgtype.Text{}
	if runtimeState != "" {
		runtimeStateParam = pgtype.Text{String: runtimeState, Valid: true}
	}
	if runtimeState != request.RuntimeState.String {
		if _, err := q.UpdateRequestObservation(ctx, db.UpdateRequestObservationParams{
			ID: observation.RequestID, RuntimeState: runtimeStateParam,
			IssuedAt: pgtype.Timestamptz{Time: observation.IssuedAt, Valid: true}, Touch: false,
		}); err != nil {
			return domain.ObservationResult{}, fmt.Errorf("record request runtime state: %w", err)
		}
	}
	pendingIDs := make([]string, 0, len(observation.PendingInputs))
	seen := make(map[string]struct{}, len(observation.PendingInputs))
	opened := make([]domain.OpenedWait, 0)
	unsupported := make([]domain.OpenedWait, 0)
	dispatched := make([]domain.SubagentDispatched, 0)
	rejected := make([]domain.SubagentRejection, 0)
	callbackWaits := make([]pendingCallbackWait, 0)
	var inserted int64
	for _, pending := range observation.PendingInputs {
		if pending.ID == "" {
			continue
		}
		if _, duplicate := seen[pending.ID]; duplicate {
			continue
		}
		seen[pending.ID] = struct{}{}
		pendingIDs = append(pendingIDs, pending.ID)
		kind := pending.Kind
		if kind == "" {
			kind = "custom"
		}
		display, marshalErr := marshalWaitDisplay(pending)
		if marshalErr != nil {
			return domain.ObservationResult{}, marshalErr
		}
		if kind == "event" {
			plan, planErr := prepareEventWait(pending, now)
			if planErr != nil {
				return domain.ObservationResult{}, planErr
			}
			waitID, insertErr := q.OpenEventWait(ctx, db.OpenEventWaitParams{
				TenantID: request.TenantID, AgentID: request.AgentID, RequestUUID: observation.RequestID,
				SubmissionID: observation.SubmissionID, PendingID: pending.ID,
				Name:       nullableText(pending.Name),
				CallID:     nullableText(pending.CallID),
				Display:    display,
				Route:      plan.route,
				DeadlineAt: pgtype.Timestamptz{Time: plan.deadline, Valid: true},
			})
			if errors.Is(insertErr, pgx.ErrNoRows) {
				continue
			}
			if insertErr != nil {
				return domain.ObservationResult{}, fmt.Errorf("open event wait: %w", insertErr)
			}
			inserted++
			openedWait := domain.OpenedWait{
				ID: waitID, PendingID: pending.ID, Kind: kind, Name: pending.Name,
			}
			opened = append(opened, openedWait)
			if !plan.supported {
				rows, resolveErr := q.ResolveWait(ctx, db.ResolveWaitParams{
					ID: waitID, RequestUUID: observation.RequestID,
					ResolutionKind: "error", ResolutionSource: "runtime", Resolution: plan.resolution,
				})
				if resolveErr != nil {
					return domain.ObservationResult{}, fmt.Errorf("resolve unsupported event wait: %w", resolveErr)
				}
				if rows == 1 {
					unsupported = append(unsupported, openedWait)
				}
			}
			continue
		}
		if kind == "subagent_call" {
			// Wait ids are DB-generated UUIDs; (request_uuid, pending_id)
			// uniqueness makes repeated observations idempotent and the child
			// identity stays parent_wait_id.
			waitID, insertErr := q.OpenSubagentWait(ctx, db.OpenSubagentWaitParams{
				TenantID: request.TenantID, AgentID: request.AgentID, RequestUUID: observation.RequestID,
				SubmissionID: observation.SubmissionID, PendingID: pending.ID, Kind: kind,
				Name:       nullableText(pending.Name),
				CallID:     nullableText(pending.CallID),
				Display:    display,
				DeadlineAt: pgtype.Timestamptz{Time: waitDeadline(pending, now), Valid: true},
			})
			switch {
			case insertErr == nil:
				inserted++
				opened = append(opened, domain.OpenedWait{
					ID: waitID, PendingID: pending.ID, Kind: kind, Name: pending.Name,
				})
			case errors.Is(insertErr, pgx.ErrNoRows):
				// Existing wait: only retry dispatch when it is still open
				// without a child (e.g. a previous target-unavailable
				// attempt). Resolved/void waits and waits with a child are
				// left untouched (idempotent).
				existing, lookupErr := q.GetSubmissionWaitByPending(ctx, db.GetSubmissionWaitByPendingParams{
					TenantID: request.TenantID, RequestUUID: observation.RequestID,
					PendingID: nullableText(pending.ID),
				})
				if errors.Is(lookupErr, pgx.ErrNoRows) {
					continue
				}
				if lookupErr != nil {
					return domain.ObservationResult{}, fmt.Errorf("load existing subagent wait %s: %w", pending.ID, lookupErr)
				}
				if existing.State != "open" || existing.ChildRequestID.Valid {
					continue
				}
				if existing.DeadlineAt.Valid && !existing.DeadlineAt.Time.After(now) {
					// Let the timeout scanner resolve the expired wait.
					continue
				}
				waitID = existing.ID
			default:
				return domain.ObservationResult{}, fmt.Errorf("open subagent wait: %w", insertErr)
			}
			// Dispatch in the same transaction as wait creation (waits design
			// §5.2): invalid/failed checks resolve the wait as error, otherwise
			// a child request + outbox event are created and wait stays open.
			// Target unavailability leaves the wait open for a later retry.
			dispatch, rejection, dispatchErr := dispatchSubagentWaitTx(
				ctx, tx, q, request.TenantID, observation.RequestID, waitID, pending, now, s.subagentLimits,
				s.quotaDefaults, quotaLocked, modelCapabilities)
			if dispatchErr != nil {
				if errors.Is(dispatchErr, domain.ErrSubagentTargetUnavailable) {
					continue
				}
				return domain.ObservationResult{}, dispatchErr
			}
			if rejection != nil {
				rejected = append(rejected, *rejection)
			}
			if dispatch.ChildRequestID != uuid.Nil {
				dispatched = append(dispatched, dispatch)
			}
			continue
		}
		deadlineAt := waitDeadline(pending, now)
		waitID, insertErr := q.OpenSubmissionWait(ctx, db.OpenSubmissionWaitParams{
			TenantID: request.TenantID, AgentID: request.AgentID, RequestUUID: observation.RequestID,
			SubmissionID: observation.SubmissionID, PendingID: pending.ID, Kind: kind,
			Name:       nullableText(pending.Name),
			CallID:     nullableText(pending.CallID),
			Display:    display,
			DeadlineAt: pgtype.Timestamptz{Time: deadlineAt, Valid: true},
		})
		if errors.Is(insertErr, pgx.ErrNoRows) {
			continue
		}
		if insertErr != nil {
			return domain.ObservationResult{}, fmt.Errorf("open submission wait: %w", insertErr)
		}
		inserted++
		opened = append(opened, domain.OpenedWait{
			ID: waitID, PendingID: pending.ID, Kind: kind, Name: pending.Name,
		})
		if isCallbackWaitKind(kind) {
			callbackWaits = append(callbackWaits, pendingCallbackWait{
				waitID: waitID,
				pending: callback.PendingInputPayload{
					ID: pending.ID, Kind: kind, Name: pending.Name,
					Summary: pending.Summary, DeadlineAt: deadlineAt,
				},
			})
		}
	}
	issuedAt := pgtype.Timestamptz{Time: observation.IssuedAt, Valid: true}
	voided, err := q.VoidMissingSubmissionWaits(ctx, db.VoidMissingSubmissionWaitsParams{
		RequestUUID: observation.RequestID, PendingIDs: pendingIDs, IssuedAt: issuedAt,
	})
	if err != nil {
		return domain.ObservationResult{}, fmt.Errorf("void missing submission waits: %w", err)
	}
	if voided > 0 {
		if _, err := tx.Exec(ctx, `
UPDATE vela.request_waits p SET state = 'void', resolution_source = 'runtime',
    updated_at = clock_timestamp(), cleared_at = clock_timestamp()
FROM vela.tool_call_evaluations e JOIN vela.request_waits w ON w.id = e.wait_id
WHERE w.request_uuid = $1 AND w.state = 'void' AND p.id = e.policy_wait_id AND p.state = 'open'`,
			observation.RequestID); err != nil {
			return domain.ObservationResult{}, fmt.Errorf("void missing tool.call policy waits: %w", err)
		}
	}
	cleared, err := q.ClearMissingSubmissionWaits(ctx, db.ClearMissingSubmissionWaitsParams{
		RequestUUID: observation.RequestID, PendingIDs: pendingIDs, IssuedAt: issuedAt,
	})
	if err != nil {
		return domain.ObservationResult{}, fmt.Errorf("clear missing submission waits: %w", err)
	}
	waitChanged := inserted > 0 || voided > 0 || cleared > 0 ||
		len(dispatched) > 0 || len(rejected) > 0
	result := domain.ObservationResult{
		Applied: true, Opened: opened, Unsupported: unsupported,
		Dispatched: dispatched, Rejected: rejected,
	}
	if _, err := q.UpdateRequestObservation(ctx, db.UpdateRequestObservationParams{
		ID: observation.RequestID, RuntimeState: runtimeStateParam,
		IssuedAt: issuedAt, Touch: waitChanged,
	}); err != nil {
		return domain.ObservationResult{}, fmt.Errorf("record request observation: %w", err)
	}
	if len(callbackWaits) > 0 {
		requestRow, lookupErr := q.GetRequestByID(ctx, observation.RequestID)
		if lookupErr != nil {
			return domain.ObservationResult{}, fmt.Errorf("load request for callback outbox: %w", lookupErr)
		}
		for i := range callbackWaits {
			item := callbackWaits[i]
			dedupeKey := fmt.Sprintf("%s:%s:%s", callback.EventWaiting,
				observation.RequestID.String(), item.waitID.String())
			if insertErr := insertCallbackDeliveryTx(ctx, q, requestRow,
				callback.EventWaiting, dedupeKey, requestRow.VelaAgentRequest.UpdatedAt.Time, true, &item.pending, nil); insertErr != nil {
				return domain.ObservationResult{}, insertErr
			}
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return domain.ObservationResult{}, fmt.Errorf("commit observation: %w", err)
	}
	metrics.AddTenantTokensUsed(quotaCharged)
	return result, nil
}

// AcceptWait performs the guarded delivering -> accepted transition for a
// delivered runtime input. In the same transaction it clears the request's
// cached runtime_state and advances runtime_observed_at to the current DB
// clock so observations issued before acceptance cannot make the request look
// idle.
func (s *Store) AcceptWait(ctx context.Context, id uuid.UUID, claimGen int64) (bool, error) {
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return false, fmt.Errorf("begin accept wait transaction: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	q := s.queries.WithTx(tx)
	waitRow, err := q.GetWait(ctx, id)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("load wait for accept %s: %w", id, err)
	}
	locked, err := lockWaitRequestColumn(ctx, q, id)
	if err != nil {
		return false, fmt.Errorf("lock request for accept wait %s: %w", id, err)
	}
	if !locked {
		return false, nil
	}
	requestUUID, err := q.AcceptWait(ctx, db.AcceptWaitParams{ID: id, ClaimGen: claimGen})
	accepted := true
	if errors.Is(err, pgx.ErrNoRows) {
		accepted = false
		err = nil
	}
	if err != nil {
		return false, fmt.Errorf("accept wait: %w", err)
	}
	// The runtime accepted this input. Even when the wait fence is stale
	// (another path already advanced the wait), the associated receipt must
	// converge to accepted instead of remaining delivering.
	if _, err := q.AcceptWaitReceipt(ctx, id); err != nil {
		return false, fmt.Errorf("accept tenant input receipt for wait %s: %w", id, err)
	}
	if accepted && waitRow.SubjectType == "policy_decision" {
		// Policy decision waits are internal control-plane waits, not runtime
		// input: do not clear the request's runtime observation state, and
		// clear the stored action/decision immediately (I4).
		if _, err := q.CleanupWait(ctx, id); err != nil {
			return false, fmt.Errorf("cleanup policy wait %s: %w", id, err)
		}
	}
	if accepted && requestUUID.Valid && waitRow.SubjectType != "policy_decision" {
		if _, err := q.MarkRequestAccepted(ctx, requestUUID.UUID); err != nil {
			return false, fmt.Errorf("mark request accepted for wait %s: %w", id, err)
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return false, fmt.Errorf("commit accept wait: %w", err)
	}
	return accepted, nil
}

// lockWaitRequestColumn locks a wait's owning request row (if any) before the
// wait row is written, matching ObserveRequest/SettleRequest lock ordering.
func lockWaitRequestColumn(ctx context.Context, q *db.Queries, waitID uuid.UUID) (bool, error) {
	wait, err := q.GetWait(ctx, waitID)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if !wait.RequestUUID.Valid {
		return true, nil
	}
	if _, err := q.GetRequestForWaitUpdate(ctx, wait.RequestUUID.UUID); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return false, nil
		}
		return false, err
	}
	return true, nil
}

func (s *Store) unavailableHarvest() json.RawMessage {
	s.harvestMu.RLock()
	steps := append([]string(nil), s.harvestSteps...)
	s.harvestMu.RUnlock()
	result := make(map[string]string, len(steps))
	for _, step := range steps {
		result[step] = "unavailable"
	}
	harvest, err := json.Marshal(result)
	if err != nil {
		// map[string]string with string keys cannot fail to marshal.
		return json.RawMessage(`{}`)
	}
	return harvest
}

// SettleRequest is the single terminal transition for queued and admitted
// requests (I6): it settles the request, voids and cleans its waits, resolves
// the parent wait (if any), and records cancel intent on non-terminal child
// requests.
func (s *Store) SettleRequest(ctx context.Context, input domain.SettleRequestInput) error {
	var quotaCharged int64
	err := retryOnDeadlock(ctx, func() error {
		quotaCharged = 0
		tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
		if err != nil {
			return fmt.Errorf("begin settle transaction: %w", err)
		}
		defer func() { _ = tx.Rollback(ctx) }()
		q := s.queries.WithTx(tx)
		locked, err := q.LockHarvestClaim(ctx, input.ID)
		if errors.Is(err, pgx.ErrNoRows) {
			return fmt.Errorf("settle request %s: request not found", input.ID)
		}
		if err != nil {
			return fmt.Errorf("lock harvest for request %s: %w", input.ID, err)
		}
		if locked.HarvestState.Valid && locked.HarvestState.String == "pending" {
			return domain.ErrHarvestPending
		}
		if input.OnlyUnadmitted {
			var unknown bool
			err := tx.QueryRow(ctx, `SELECT r.status = 'queued' AND (r.dedicated_dispatch_started OR EXISTS (
    SELECT FROM vela.dispatch_claims c WHERE c.request_id = r.id))
FROM vela.agent_requests r WHERE r.id = $1 FOR UPDATE`, input.ID).Scan(&unknown)
			if err != nil {
				return fmt.Errorf("check dispatch outcome for request %s: %w", input.ID, err)
			}
			if unknown {
				return ErrDispatchOutcomeUnknown
			}
		}
		quotaCharged, err = s.settleRequestTx(ctx, q, input, nil, false)
		if err != nil {
			return err
		}
		if err := tx.Commit(ctx); err != nil {
			return fmt.Errorf("commit settle request %s: %w", input.ID, err)
		}
		return nil
	})
	if err != nil {
		return err
	}
	metrics.AddTenantTokensUsed(quotaCharged)
	return nil
}

// settleRequestTx performs the single terminal transition and returns the
// tenant quota tokens charged in this transaction. A nil harvest means the
// terminal path could not run harvest, so every configured step is stored as
// unavailable while harvest bookkeeping is closed. The caller must publish
// the quota delta only after the transaction commits.
func (s *Store) settleRequestTx(ctx context.Context, q *db.Queries, input domain.SettleRequestInput, harvest json.RawMessage, harvestTimedOut bool) (int64, error) {
	if input.Status != "completed" && input.Status != "failed" {
		return 0, fmt.Errorf("invalid settle status %q", input.Status)
	}
	if harvest == nil {
		harvest = s.unavailableHarvest()
	}
	request, err := q.GetRequestForWaitUpdate(ctx, input.ID)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, fmt.Errorf("settle request %s: request not found", input.ID)
	}
	if err != nil {
		return 0, fmt.Errorf("lock request %s for settle: %w", input.ID, err)
	}
	if input.OnlyQueued && (request.Status != "queued" || request.CancelRequestedAt.Valid) {
		return 0, nil
	}
	if request.Status != "queued" && request.Status != "admitted" {
		return 0, fmt.Errorf("request %s cannot settle from status %s", input.ID, request.Status)
	}
	if input.Status == "completed" && request.Status != "admitted" {
		return 0, fmt.Errorf("request %s cannot complete from status %s", input.ID, request.Status)
	}
	// Keep the terminal result that produced usage and imports before a Q7
	// wait_delivery_failed transition replaces it with a synthetic failure.
	// Actual usage is still charged to tenant quota and the shared call tree.
	producedResult := input.Result
	tokenUsage := domain.TokenUsage(input.Result)
	if request.CancelReason.Valid && request.CancelReason.String == "wait_delivery_failed" {
		input.Status = "failed"
		input.Result = json.RawMessage(`{"status":"actor_failed","reason":"wait_delivery_failed"}`)
		input.LastError = "wait_delivery_failed"
	}
	if request.ParentWaitID.Valid && request.ParentRequestID.Valid {
		if _, err := q.GetRequestForWaitUpdate(ctx, request.ParentRequestID.UUID); err != nil && !errors.Is(err, pgx.ErrNoRows) {
			return 0, fmt.Errorf("lock parent request %s for settle: %w", request.ParentRequestID.UUID, err)
		}
	}
	var lastError pgtype.Text
	if input.Status == "failed" && input.LastError != "" {
		lastError = pgtype.Text{String: input.LastError, Valid: true}
	}
	rows, err := q.SettleRequest(ctx, db.SettleRequestParams{
		ID: input.ID, Status: input.Status, Result: input.Result, LastError: lastError,
	})
	if err != nil {
		return 0, fmt.Errorf("settle request %s: %w", input.ID, err)
	}
	if rows != 1 {
		return 0, fmt.Errorf("request %s cannot settle from status %s", input.ID, request.Status)
	}
	// Tenant quota charges the request's own final usage delta. The high-water
	// mark makes this a no-op when the same cumulative usage was already
	// charged by an observation, so a repeated settlement never double-counts.
	var quotaCharged int64
	if tokenUsage > 0 {
		observedAt, err := q.SelectDBClock(ctx)
		if err != nil {
			return 0, fmt.Errorf("read DB clock for tenant quota settlement: %w", err)
		}
		quotaCharged, err = s.chargeTenantQuotaUsageTx(ctx, q, input.ID, tokenUsage, observedAt)
		if err != nil {
			return 0, err
		}
	}
	if _, err := q.SetRequestHarvest(ctx, db.SetRequestHarvestParams{ID: input.ID, Harvest: harvest}); err != nil {
		return 0, fmt.Errorf("close harvest for request %s: %w", input.ID, err)
	}
	if harvestTimedOut {
		// Q24 §5: a harvest timeout is a diagnostic, never a terminal signal.
		// Write it before the callback payload is built so the callback sees the
		// same lastError as the request API.
		if _, err := q.SetHarvestTimeoutDiagnostic(ctx, input.ID); err != nil {
			return 0, fmt.Errorf("record harvest timeout for request %s: %w", input.ID, err)
		}
	}
	importedRows, err := q.ListRequestArtifacts(ctx, db.ListRequestArtifactsParams{
		TenantID: request.TenantID, RequestID: input.ID,
	})
	if err != nil {
		return 0, fmt.Errorf("list produced artifacts for request %s: %w", input.ID, err)
	}
	imported := make([]domain.Artifact, 0, len(importedRows))
	for _, row := range importedRows {
		imported = append(imported, artifactFromDB(row))
	}
	producedArtifacts := domain.OrderProducedArtifacts(producedResult, imported)
	var producedSnapshot json.RawMessage
	if len(producedArtifacts) > 0 {
		producedSnapshot, err = json.Marshal(domain.ProducedArtifactsFor(producedArtifacts))
		if err != nil {
			return 0, fmt.Errorf("encode produced artifacts for request %s: %w", input.ID, err)
		}
		if err := setRequestProducedArtifactsTx(ctx, q, input.ID, request.TenantID, producedSnapshot); err != nil {
			return 0, err
		}
	}
	requestRow, err := q.GetRequestByID(ctx, input.ID)
	if err != nil {
		return 0, fmt.Errorf("load settled request %s for callback outbox: %w", input.ID, err)
	}
	callbackEvent := callback.EventCompleted
	if input.Status == "failed" {
		callbackEvent = callback.EventFailed
	}
	dedupeKey := fmt.Sprintf("%s:%s", callbackEvent, input.ID.String())
	if err := insertCallbackDeliveryTx(ctx, q, requestRow, callbackEvent, dedupeKey,
		requestRow.VelaAgentRequest.UpdatedAt.Time, false, nil, producedSnapshotForCallback(callbackEvent, producedSnapshot)); err != nil {
		return 0, fmt.Errorf("insert callback delivery for request %s: %w", input.ID, err)
	}
	if _, err := q.VoidRequestWaits(ctx, input.ID); err != nil {
		return 0, fmt.Errorf("void waits for request %s: %w", input.ID, err)
	}
	if _, err := q.RejectRequestWaitReceipts(ctx, input.ID); err != nil {
		return 0, fmt.Errorf("reject targeted wait receipts for request %s: %w", input.ID, err)
	}
	if _, err := q.RejectRequestMessageInputs(ctx, input.ID); err != nil {
		return 0, fmt.Errorf("reject queued message inputs for request %s: %w", input.ID, err)
	}
	if request.ParentWaitID.Valid {
		kind, payload, err := parentWaitResolution(input, request, producedArtifacts)
		if err != nil {
			return 0, fmt.Errorf("build parent wait resolution for request %s: %w", input.ID, err)
		}
		resolved, err := q.ResolveParentWait(ctx, db.ResolveParentWaitParams{
			ID: request.ParentWaitID.UUID, ResolutionKind: kind, Resolution: payload,
			ResolvedBy: pgtype.Text{String: input.ID.String(), Valid: true},
		})
		if err != nil {
			return 0, fmt.Errorf("resolve parent wait for request %s: %w", input.ID, err)
		}
		if resolved > 0 && request.ParentRequestID.Valid {
			if _, err := q.TouchRequestUpdatedAt(ctx, request.ParentRequestID.UUID); err != nil {
				return 0, fmt.Errorf("touch parent request %s: %w", request.ParentRequestID.UUID, err)
			}
		}
		// Charge the child's reported usage to the shared root ledger and
		// release its reservation even if the parent wait was already resolved
		// by another path (timeout/cancel/void).
		reserved := int64(0)
		if request.BudgetTokens.Valid {
			reserved = request.BudgetTokens.Int64
		}
		if err := s.chargeChildSubagentTreeUsage(ctx, q, request, reserved, tokenUsage, s.subagentLimits); err != nil {
			return 0, err
		}
	} else {
		// Root's own usage shares the same tree budget; its fair-share
		// reservation is released and any final usage delta is charged.
		if err := s.chargeRootSubagentTreeUsage(ctx, q, request, tokenUsage); err != nil {
			return 0, err
		}
	}
	if _, err := q.CancelChildRequests(ctx, db.CancelChildRequestsParams{
		ParentRequestID: input.ID,
		CancelReason:    pgtype.Text{String: "parent_settled", Valid: true},
	}); err != nil {
		return 0, fmt.Errorf("cancel child requests of %s: %w", input.ID, err)
	}
	return quotaCharged, nil
}

func (s *Store) chargeChildSubagentTreeUsage(ctx context.Context, q *db.Queries, request db.GetRequestForWaitUpdateRow,
	reserved, tokens int64, limits domain.SubagentLimits) error {
	rootID := request.ID
	if request.RootRequestID.Valid {
		rootID = request.RootRequestID.UUID
	}
	if _, err := ensureSubagentTreeLocked(ctx, q, request.TenantID, rootID, limits); err != nil {
		return fmt.Errorf("ensure subagent tree for settlement %s: %w", request.ID, err)
	}
	settled, err := q.SettleSubagentTreeUsage(ctx, db.SettleSubagentTreeUsageParams{
		RootRequestID: rootID, Reserved: reserved, Tokens: tokens, TenantID: request.TenantID,
	})
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			// Never let a ledger underflow wedge child settlement forever: log
			// the anomaly and let the request reach its terminal state.
			logger := s.logger()
			logger.Warn("subagent tree reservation underflow during settlement",
				"request_id", request.ID.String(), "root_request_id", rootID.String(),
				"reservation", reserved, "tokens", tokens)
			metrics.IncSubagentBudgetAnomaly("child_reservation_underflow")
			return nil
		}
		return fmt.Errorf("settle subagent tree usage for request %s: %w", request.ID, err)
	}
	if settled.UsedTokens+settled.ReservedTokens > settled.LimitTokens {
		if _, err := q.CancelActiveSubagentRequests(ctx, db.CancelActiveSubagentRequestsParams{
			TenantID: request.TenantID, RootRequestID: rootID, ExcludeID: request.ID,
		}); err != nil {
			return fmt.Errorf("cancel over-budget subagent requests for root %s: %w", rootID, err)
		}
	}
	return nil
}

func (s *Store) chargeRootSubagentTreeUsage(ctx context.Context, q *db.Queries, request db.GetRequestForWaitUpdateRow,
	tokens int64) error {
	rootID := request.ID
	tree, err := q.GetSubagentTreeForUpdate(ctx, db.GetSubagentTreeForUpdateParams{
		RootRequestID: rootID, TenantID: request.TenantID,
	})
	if errors.Is(err, pgx.ErrNoRows) {
		// No subagent call tree exists: ordinary root settlement must not write
		// a ledger row.
		return nil
	}
	if err != nil {
		return fmt.Errorf("load subagent tree for root settlement %s: %w", request.ID, err)
	}
	delta := tokens - tree.RootChargedTokens
	if delta < 0 {
		delta = 0
	}
	settled, err := q.SettleSubagentRootUsage(ctx, db.SettleSubagentRootUsageParams{
		RootRequestID: rootID, Tokens: delta, TenantID: request.TenantID,
	})
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			s.logger().Warn("subagent tree root reservation underflow during settlement",
				"root_request_id", rootID.String(), "tokens", tokens)
			metrics.IncSubagentBudgetAnomaly("root_reservation_underflow")
			return nil
		}
		return fmt.Errorf("settle subagent root usage for %s: %w", rootID, err)
	}
	if settled.UsedTokens+settled.ReservedTokens > settled.LimitTokens {
		if _, err := q.CancelActiveSubagentRequests(ctx, db.CancelActiveSubagentRequestsParams{
			TenantID: request.TenantID, RootRequestID: rootID, ExcludeID: rootID,
		}); err != nil {
			return fmt.Errorf("cancel over-budget subagent requests for root %s: %w", rootID, err)
		}
	}
	return nil
}

func (s *Store) chargeObservedRootUsage(ctx context.Context, q *db.Queries, request db.GetRequestForWaitUpdateRow,
	observedTokens int64, limits domain.SubagentLimits) error {
	rootID := request.ID
	// Ordinary requests without a subagent call tree must not create/lock a
	// ledger row on the hot observation path. Lazy creation happens only when
	// an actual subagent call is dispatched.
	tree, err := q.GetSubagentTreeForUpdate(ctx, db.GetSubagentTreeForUpdateParams{
		RootRequestID: rootID, TenantID: request.TenantID,
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("load subagent tree for observation %s: %w", request.ID, err)
	}
	delta := observedTokens - tree.RootChargedTokens
	if delta <= 0 {
		return nil
	}
	charged, err := q.ChargeSubagentRootUsage(ctx, db.ChargeSubagentRootUsageParams{
		RootRequestID: rootID, Tokens: delta, TenantID: request.TenantID,
	})
	if err != nil {
		return fmt.Errorf("charge observed root usage for %s: %w", request.ID, err)
	}
	if charged.UsedTokens+charged.ReservedTokens > charged.LimitTokens {
		if _, err := q.CancelActiveSubagentRequests(ctx, db.CancelActiveSubagentRequestsParams{
			TenantID: request.TenantID, RootRequestID: rootID, ExcludeID: rootID,
		}); err != nil {
			return fmt.Errorf("cancel over-budget subagent requests for root %s: %w", rootID, err)
		}
	}
	return nil
}

// pendingSettlementTx locks the request and returns its staged terminal input.
// Forced binding closure uses it to preserve the runtime's authoritative result
// while recording harvest as unavailable. Other direct paths must leave a
// pending request to the harvest worker. Q7 is applied by its terminal
// transition after harvest.
func pendingSettlementTx(ctx context.Context, q *db.Queries, id uuid.UUID) (domain.SettleRequestInput, bool, error) {
	locked, err := q.LockHarvestClaim(ctx, id)
	if errors.Is(err, pgx.ErrNoRows) {
		return domain.SettleRequestInput{}, false, fmt.Errorf("request %s not found", id)
	}
	if err != nil {
		return domain.SettleRequestInput{}, false, fmt.Errorf("lock harvest for request %s: %w", id, err)
	}
	if !locked.HarvestState.Valid || locked.HarvestState.String != "pending" {
		return domain.SettleRequestInput{}, false, nil
	}
	var input domain.SettleRequestInput
	if err := json.Unmarshal(locked.PendingSettlement, &input); err != nil {
		return domain.SettleRequestInput{}, false, fmt.Errorf("decode pending settlement for request %s: %w", id, err)
	}
	return input, true, nil
}

func (s *Store) settleBindingRequestsTx(ctx context.Context, q *db.Queries, bindingID uuid.UUID, result json.RawMessage, lastError string) (settled int64, quotaCharged int64, err error) {
	ids, err := q.ListBindingInFlightRequestIDs(ctx, bindingID)
	if err != nil {
		return 0, 0, fmt.Errorf("list in-flight requests for binding %s: %w", bindingID, err)
	}
	for _, id := range ids {
		input := domain.SettleRequestInput{ID: id, Status: "failed", Result: result, LastError: lastError}
		staged, pending, err := pendingSettlementTx(ctx, q, id)
		if err != nil {
			return settled, quotaCharged, fmt.Errorf("load staged binding %s request %s: %w", bindingID, id, err)
		}
		var harvest json.RawMessage
		if pending {
			input = staged
			harvest = s.unavailableHarvest()
		}
		charged, err := s.settleRequestTx(ctx, q, input, harvest, false)
		if err != nil {
			return settled, quotaCharged, fmt.Errorf("settle binding %s request %s: %w", bindingID, id, err)
		}
		settled++
		quotaCharged += charged
	}
	return settled, quotaCharged, nil
}

type pendingCallbackWait struct {
	waitID  uuid.UUID
	pending callback.PendingInputPayload
}

func isCallbackWaitKind(kind string) bool {
	switch kind {
	case "tool_approval", "tool_recovery", "clarification", "custom":
		return true
	default:
		return false
	}
}

func normalizeRuntimeState(value string) string {
	switch value {
	case "running", "waiting", "interrupted":
		return value
	default:
		return ""
	}
}

// ResolveWait performs the first-writer-wins open -> resolved transition.
func (s *Store) ResolveWait(ctx context.Context, params domain.ResolveWaitParams) (bool, error) {
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return false, fmt.Errorf("begin wait resolution transaction: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	q := s.queries.WithTx(tx)
	if _, err := q.GetRequestForWaitUpdate(ctx, params.RequestUUID); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return false, nil
		}
		return false, fmt.Errorf("lock request for wait resolution: %w", err)
	}
	rows, err := q.ResolveWait(ctx, db.ResolveWaitParams{
		ID: params.ID, RequestUUID: params.RequestUUID,
		ResolutionKind: params.ResolutionKind, ResolutionSource: params.ResolutionSource,
		Resolution: params.Resolution, ResolutionKey: nullableTextPtr(params.ResolutionKey),
		ResolutionHash: nullableTextPtr(params.ResolutionHash), ResolvedBy: nullableTextPtr(params.ResolvedBy),
	})
	if err != nil {
		return false, fmt.Errorf("resolve wait: %w", err)
	}
	if rows == 0 {
		return false, nil
	}
	if _, err := q.TouchRequestUpdatedAt(ctx, params.RequestUUID); err != nil {
		return false, fmt.Errorf("touch request after wait resolution: %w", err)
	}
	if params.ResolutionKind == "error" {
		if err := cancelWaitChild(ctx, q, params.ID, "parent_wait_error"); err != nil {
			return false, err
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return false, fmt.Errorf("commit wait resolution: %w", err)
	}
	return true, nil
}

// LookupWaitReceipt returns the wait row for (request_uuid, resolution_key)
// independent of the wait's current state.
func (s *Store) LookupWaitReceipt(ctx context.Context, requestUUID uuid.UUID, key string) (domain.RequestWait, error) {
	row, err := s.queries.GetWaitReceipt(ctx, db.GetWaitReceiptParams{
		RequestUUID: requestUUID, ResolutionKey: pgtype.Text{String: key, Valid: true},
	})
	if err != nil {
		return domain.RequestWait{}, fmt.Errorf("lookup wait receipt: %w", err)
	}
	return waitFromDB(row), nil
}

// VoidWait moves an open/resolved/delivering wait to void and cleans its
// display arguments and pending resolution.
func (s *Store) VoidWait(ctx context.Context, id uuid.UUID, source string) (bool, error) {
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return false, fmt.Errorf("begin void wait transaction: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	q := s.queries.WithTx(tx)
	wait, err := q.GetWait(ctx, id)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("load wait for void: %w", err)
	}
	if wait.RequestUUID.Valid {
		if _, err := q.GetRequestForWaitUpdate(ctx, wait.RequestUUID.UUID); err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return false, nil
			}
			return false, fmt.Errorf("lock request for voided wait: %w", err)
		}
	}
	rows, err := q.VoidWait(ctx, db.VoidWaitParams{ID: id, ResolutionSource: source})
	if err != nil {
		return false, fmt.Errorf("void wait: %w", err)
	}
	if rows == 0 {
		return false, nil
	}
	if _, err := q.RejectWaitReceipt(ctx, db.RejectWaitReceiptParams{
		WaitID: id, RejectionStatus: 409, LastError: nullableText("input already resolved"),
	}); err != nil {
		return false, fmt.Errorf("reject tenant input receipt for voided wait %s: %w", id, err)
	}
	if wait.RequestUUID.Valid {
		if _, err := q.TouchRequestUpdatedAt(ctx, wait.RequestUUID.UUID); err != nil {
			return false, fmt.Errorf("touch request for voided wait: %w", err)
		}
	}
	if err := cancelWaitChild(ctx, q, id, "parent_wait_void"); err != nil {
		return false, fmt.Errorf("cancel child of voided wait: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return false, fmt.Errorf("commit void wait: %w", err)
	}
	return true, nil
}

// CleanupWait clears resolution and display.arguments and sets cleared_at.
// Open/resolved/delivering waits are transitioned to void; accepted/void keep
// their state.
func (s *Store) CleanupWait(ctx context.Context, id uuid.UUID) (bool, error) {
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return false, err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	q := s.queries.WithTx(tx)
	wait, err := q.GetWait(ctx, id)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("load wait for cleanup: %w", err)
	}
	if wait.RequestUUID.Valid {
		if _, err := q.GetRequestForWaitUpdate(ctx, wait.RequestUUID.UUID); err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return false, nil
			}
			return false, fmt.Errorf("lock request for cleaned wait: %w", err)
		}
	}
	rows, err := q.CleanupWait(ctx, id)
	if err != nil {
		return false, fmt.Errorf("cleanup wait: %w", err)
	}
	if rows == 0 {
		return false, nil
	}
	if _, err := q.RejectWaitReceipt(ctx, db.RejectWaitReceiptParams{
		WaitID: id, RejectionStatus: 409, LastError: nullableText("input already resolved"),
	}); err != nil {
		return false, fmt.Errorf("reject tenant input receipt for cleaned wait %s: %w", id, err)
	}
	if wait.RequestUUID.Valid {
		if _, err := q.TouchRequestUpdatedAt(ctx, wait.RequestUUID.UUID); err != nil {
			return false, fmt.Errorf("touch request for cleaned wait: %w", err)
		}
	}
	if err := cancelWaitChild(ctx, q, id, "parent_wait_void"); err != nil {
		return false, fmt.Errorf("cancel child of cleaned wait: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return false, fmt.Errorf("commit cleanup wait: %w", err)
	}
	return true, nil
}

func (s *Store) GetWait(ctx context.Context, id uuid.UUID) (domain.RequestWait, error) {
	row, err := s.queries.GetWait(ctx, id)
	if err != nil {
		return domain.RequestWait{}, fmt.Errorf("get wait %s: %w", id, err)
	}
	return waitFromDB(row), nil
}

func cancelWaitChild(ctx context.Context, q *db.Queries, waitID uuid.UUID, reason string) error {
	wait, err := q.GetWait(ctx, waitID)
	if err != nil {
		return err
	}
	if !wait.ChildRequestID.Valid {
		return nil
	}
	if _, err := q.CancelRequestByID(ctx, db.CancelRequestByIDParams{
		ID: wait.ChildRequestID.UUID, CancelReason: pgtype.Text{String: reason, Valid: true},
	}); err != nil {
		return fmt.Errorf("cancel wait child request: %w", err)
	}
	return nil
}

func touchRequestForWait(ctx context.Context, q *db.Queries, id uuid.UUID) error {
	wait, err := q.GetWait(ctx, id)
	if err != nil {
		return err
	}
	if wait.RequestUUID.Valid {
		if _, err := q.TouchRequestUpdatedAt(ctx, wait.RequestUUID.UUID); err != nil {
			return err
		}
	}
	return nil
}

func parentWaitResolution(input domain.SettleRequestInput, request db.GetRequestForWaitUpdateRow,
	produced []domain.Artifact) (string, []byte, error) {
	if input.Status == "completed" {
		payload := map[string]json.RawMessage{"output": json.RawMessage("null")}
		var document struct {
			AnswerEntry *struct {
				Model []struct {
					Content []struct {
						Type string `json:"type"`
						Text string `json:"text"`
					} `json:"content"`
				} `json:"model"`
			} `json:"answerEntry"`
			Answer json.RawMessage `json:"answer"`
			Usage  json.RawMessage `json:"usage"`
		}
		if err := json.Unmarshal(input.Result, &document); err == nil {
			if document.AnswerEntry != nil {
				var text strings.Builder
				for _, message := range document.AnswerEntry.Model {
					for _, content := range message.Content {
						if content.Type == "text" {
							text.WriteString(content.Text)
						}
					}
				}
				raw, marshalErr := json.Marshal(text.String())
				if marshalErr != nil {
					return "", nil, marshalErr
				}
				payload["output"] = raw
			} else if answer, ok := decodeJSONString(document.Answer); ok {
				raw, marshalErr := json.Marshal(answer)
				if marshalErr != nil {
					return "", nil, marshalErr
				}
				payload["output"] = raw
			}
			if !isJSONNull(document.Usage) {
				payload["usage"] = document.Usage
			}
		}
		// D3d: only successfully imported control-plane refs are injected.
		// Raw result artifacts stay runtime-local and are never forwarded.
		if len(produced) > 0 {
			refs := make([]domain.ArtifactRef, 0, len(produced))
			for _, artifact := range produced {
				refs = append(refs, artifact.Ref())
			}
			raw, err := json.Marshal(refs)
			if err != nil {
				return "", nil, err
			}
			// Imports validate refs today, but historical rows may predate
			// that check. Keep the parent payload forwardable without
			// changing the immutable settlement snapshot.
			if sanitized := domain.SanitizeResultArtifacts(raw); len(sanitized) > 0 {
				payload["artifacts"] = sanitized
			}
		}
		raw, err := json.Marshal(payload)
		if err != nil {
			return "", nil, err
		}
		return "result", raw, nil
	}
	code := "failed"
	if request.CancelRequestedAt.Valid {
		code = "cancelled"
	}
	message := input.LastError
	if message == "" {
		message = "actor submission failed"
	}
	raw, err := json.Marshal(map[string]string{"code": code, "message": message})
	if err != nil {
		return "", nil, err
	}
	return "error", raw, nil
}

func decodeJSONString(raw json.RawMessage) (string, bool) {
	if isJSONNull(raw) {
		return "", false
	}
	var text string
	if err := json.Unmarshal(raw, &text); err != nil {
		return "", false
	}
	return text, true
}

func waitDeadline(pending domain.PendingInput, now time.Time) time.Time {
	deadline := now.Add(waitTTL(pending.Kind))
	if expires, ok := parseWaitExpiresAt(pending.ExpiresAt); ok && expires.Before(deadline) {
		deadline = expires
	}
	return deadline
}

func waitTTL(kind string) time.Duration {
	ttl := defaultWaitTTL
	if value, ok := parseDurationEnv("CONTROL_WAIT_DEFAULT_TTL"); ok {
		ttl = value
	}
	key := "CONTROL_WAIT_TTL_" + strings.ToUpper(strings.ReplaceAll(kind, "-", "_"))
	if value, ok := parseDurationEnv(key); ok {
		ttl = value
	}
	return ttl
}

func parseDurationEnv(key string) (time.Duration, bool) {
	raw := strings.TrimSpace(os.Getenv(key))
	if raw == "" {
		return 0, false
	}
	value, err := time.ParseDuration(raw)
	if err != nil || value <= 0 {
		return 0, false
	}
	return value, true
}

func parseWaitExpiresAt(raw json.RawMessage) (time.Time, bool) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return time.Time{}, false
	}
	var number json.Number
	if err := json.Unmarshal(trimmed, &number); err == nil {
		if ms, err := strconv.ParseInt(number.String(), 10, 64); err == nil {
			return time.UnixMilli(ms).UTC(), true
		}
	}
	var text string
	if err := json.Unmarshal(trimmed, &text); err == nil {
		if parsed, err := time.Parse(time.RFC3339Nano, text); err == nil {
			return parsed.UTC(), true
		}
	}
	return time.Time{}, false
}

func marshalWaitDisplay(pending domain.PendingInput) ([]byte, error) {
	snapshot := pending
	snapshot.CreatedAt = normalizeRawJSON(snapshot.CreatedAt)
	snapshot.ExpiresAt = normalizeRawJSON(snapshot.ExpiresAt)
	snapshot.Arguments = normalizeRawJSON(snapshot.Arguments)
	raw, err := json.Marshal(snapshot)
	if err != nil {
		return nil, fmt.Errorf("marshal wait display: %w", err)
	}
	if len(raw) > maxWaitDisplayBytes {
		snapshot.Arguments = nil
		raw, err = json.Marshal(snapshot)
		if err != nil {
			return nil, fmt.Errorf("marshal bounded wait display: %w", err)
		}
	}
	return raw, nil
}

func normalizeRawJSON(raw json.RawMessage) json.RawMessage {
	if isJSONNull(raw) {
		return nil
	}
	return raw
}

func isJSONNull(raw json.RawMessage) bool {
	trimmed := bytes.TrimSpace(raw)
	return len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null"))
}

func nullableText(value string) pgtype.Text {
	if value == "" {
		return pgtype.Text{}
	}
	return pgtype.Text{String: value, Valid: true}
}

func nullableTextPtr(value *string) pgtype.Text {
	if value == nil {
		return pgtype.Text{}
	}
	return pgtype.Text{String: *value, Valid: true}
}

func waitFromDB(row db.VelaRequestWait) domain.RequestWait {
	wait := domain.RequestWait{
		ID: row.ID, TenantID: row.TenantID, AgentID: row.AgentID,
		SubjectType: row.SubjectType, Kind: row.Kind, State: row.State,
		DeliveryAttempts: int(row.DeliveryAttempts), ClaimGen: row.ClaimGen,
	}
	if row.RequestUUID.Valid {
		value := row.RequestUUID.UUID
		wait.RequestUUID = &value
	}
	if row.SubjectRef.Valid {
		value := row.SubjectRef.String
		wait.SubjectRef = &value
	}
	if row.SubmissionID.Valid {
		value := row.SubmissionID.Int64
		wait.SubmissionID = &value
	}
	if row.PendingID.Valid {
		value := row.PendingID.String
		wait.PendingID = &value
	}
	if row.Name.Valid {
		value := row.Name.String
		wait.Name = &value
	}
	if row.CallID.Valid {
		value := row.CallID.String
		wait.CallID = &value
	}
	if len(row.Display) > 0 {
		wait.Display = append(json.RawMessage(nil), row.Display...)
	}
	if len(row.Route) > 0 {
		wait.Route = append(json.RawMessage(nil), row.Route...)
	}
	if row.DeadlineAt.Valid {
		wait.DeadlineAt = row.DeadlineAt.Time
	}
	if row.ResolutionKind.Valid {
		value := row.ResolutionKind.String
		wait.ResolutionKind = &value
	}
	if row.ResolutionSource.Valid {
		value := row.ResolutionSource.String
		wait.ResolutionSource = &value
	}
	if len(row.Resolution) > 0 {
		wait.Resolution = append(json.RawMessage(nil), row.Resolution...)
	}
	if row.ResolutionKey.Valid {
		value := row.ResolutionKey.String
		wait.ResolutionKey = &value
	}
	if row.ResolutionHash.Valid {
		value := row.ResolutionHash.String
		wait.ResolutionHash = &value
	}
	if row.ResolvedBy.Valid {
		value := row.ResolvedBy.String
		wait.ResolvedBy = &value
	}
	if row.ChildRequestID.Valid {
		value := row.ChildRequestID.UUID
		wait.ChildRequestID = &value
	}
	if row.NextAttemptAt.Valid {
		value := row.NextAttemptAt.Time
		wait.NextAttemptAt = &value
	}
	if row.LeaseOwner.Valid {
		value := row.LeaseOwner.String
		wait.LeaseOwner = &value
	}
	if row.LeaseExpiresAt.Valid {
		value := row.LeaseExpiresAt.Time
		wait.LeaseExpiresAt = &value
	}
	if row.LastError.Valid {
		value := row.LastError.String
		wait.LastError = &value
	}
	if row.LastRejection.Valid {
		value := row.LastRejection.String
		wait.LastRejection = &value
	}
	if row.LastRejectionStatus.Valid {
		value := int(row.LastRejectionStatus.Int32)
		wait.LastRejectionStatus = &value
	}
	if row.CreatedAt.Valid {
		wait.CreatedAt = row.CreatedAt.Time
	}
	if row.UpdatedAt.Valid {
		wait.UpdatedAt = row.UpdatedAt.Time
	}
	if row.ResolvedAt.Valid {
		value := row.ResolvedAt.Time
		wait.ResolvedAt = &value
	}
	if row.AcceptedAt.Valid {
		value := row.AcceptedAt.Time
		wait.AcceptedAt = &value
	}
	if row.ClearedAt.Valid {
		value := row.ClearedAt.Time
		wait.ClearedAt = &value
	}
	return wait
}
