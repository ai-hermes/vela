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
	"github.com/ai-hermes/vela/control-plane/internal/metrics"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
)

func leaseMicros(lease time.Duration) (int64, error) {
	if lease <= 0 {
		return 0, errors.New("lease must be positive")
	}
	micros := lease.Microseconds()
	if micros <= 0 {
		micros = 1
	}
	return micros, nil
}

func truncateProtectedText(value string, limit int) string {
	runes := []rune(value)
	if len(runes) <= limit {
		return value
	}
	return string(runes[:limit])
}

// CancelExpiredSubagentRequests writes cancel intent for non-terminal
// subagent children whose inherited call-tree deadline has passed. The
// canceler then settles queued children and sends runtime cancel for admitted
// children, so expired children cannot remain orphans.
func (s *Store) CancelExpiredSubagentRequests(ctx context.Context, limit int) (int64, error) {
	if limit <= 0 {
		limit = 20
	}
	rows, err := s.queries.CancelExpiredSubagentRequests(ctx, int32(limit))
	if err != nil {
		return 0, fmt.Errorf("cancel expired subagent requests: %w", err)
	}
	return rows, nil
}

// ClaimDueWaits atomically claims due resolved waits and delivering waits whose
// lease expired, incrementing claim_gen and recording a lease (I2/I3, §8).
// Reclaiming an expired delivering lease also increments delivery_attempts so
// a repeatedly stuck wait is bounded.
func (s *Store) ClaimDueWaits(ctx context.Context, owner string, lease time.Duration, limit int) ([]domain.WaitClaim, error) {
	micros, err := leaseMicros(lease)
	if err != nil {
		return nil, err
	}
	if owner == "" {
		owner = "worker"
	}
	if limit <= 0 {
		limit = 20
	}
	rows, err := s.queries.ClaimDueWaits(ctx, owner, micros, int32(limit))
	if err != nil {
		return nil, fmt.Errorf("claim due waits: %w", err)
	}
	claims := make([]domain.WaitClaim, 0, len(rows))
	for _, row := range rows {
		wait := waitFromDB(row)
		claims = append(claims, domain.WaitClaim{Wait: wait, ClaimGen: wait.ClaimGen})
	}
	return claims, nil
}

// RetryWaitDelivery records one retryable delivery failure with exponential
// backoff scheduling, fenced by claim_gen/state, and counts the attempt. The
// owning request row is locked before the wait row (lock ordering invariant).
func (s *Store) RetryWaitDelivery(ctx context.Context, id uuid.UUID, claimGen int64, nextAttemptAt time.Time, lastError string) (bool, error) {
	return s.retryWaitDelivery(ctx, id, claimGen, nextAttemptAt, lastError, true)
}

// RetryWaitConflict schedules a retry for an unproven 409 conflict without
// incrementing delivery_attempts. Conflicts must keep retrying until the
// pending disappears rather than exhausting the permanent-failure cap.
func (s *Store) RetryWaitConflict(ctx context.Context, id uuid.UUID, claimGen int64, nextAttemptAt time.Time, lastError string) (bool, error) {
	return s.retryWaitDelivery(ctx, id, claimGen, nextAttemptAt, lastError, false)
}

func (s *Store) retryWaitDelivery(ctx context.Context, id uuid.UUID, claimGen int64,
	nextAttemptAt time.Time, lastError string, countAttempt bool) (bool, error) {
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return false, fmt.Errorf("begin retry wait delivery transaction: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	q := s.queries.WithTx(tx)
	locked, err := lockWaitRequestColumn(ctx, q, id)
	if err != nil {
		return false, fmt.Errorf("lock request for retry wait delivery %s: %w", id, err)
	}
	if !locked {
		return false, nil
	}
	params := db.RetryWaitDeliveryParams{
		ID: id, ClaimGen: claimGen,
		NextAttemptAt: pgtype.Timestamptz{Time: nextAttemptAt, Valid: true},
		LastError:     nullableText(truncateProtectedText(lastError, 1000)),
	}
	var rows int64
	if countAttempt {
		rows, err = q.RetryWaitDelivery(ctx, params)
	} else {
		rows, err = q.RetryWaitConflict(ctx, db.RetryWaitConflictParams(params))
	}
	if err != nil {
		return false, fmt.Errorf("retry wait delivery %s: %w", id, err)
	}
	if rows == 1 {
		if _, err := q.RetryWaitReceipt(ctx, id); err != nil {
			return false, fmt.Errorf("queue tenant input receipt for wait %s: %w", id, err)
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return false, fmt.Errorf("commit retry wait delivery %s: %w", id, err)
	}
	return rows == 1, nil
}

// VoidWaitDelivery permanently fails a claimed delivery (immediate permanent
// runtime submission rejection or retry cap): the wait becomes void, the
// shared cleanup clears resolution/display arguments, and the owning request
// gets a persistent cancel intent (waits design §5.4/Q7). The wait's original
// resolution_source is preserved. The tenant-input receipt keeps the HTTP
// status/error for durable replay.
func (s *Store) VoidWaitDelivery(ctx context.Context, id uuid.UUID, claimGen int64, lastError, cancelReason string) (bool, error) {
	return s.voidWaitDelivery(ctx, id, claimGen, http.StatusBadRequest, lastError, lastError, &cancelReason)
}

// VoidWaitDeliveryStatus is VoidWaitDelivery with the original rejection HTTP
// status/message persisted on the tenant-input receipt.
func (s *Store) VoidWaitDeliveryStatus(ctx context.Context, id uuid.UUID, claimGen int64, status int, lastError, cancelReason string) (bool, error) {
	if status <= 0 {
		status = http.StatusBadRequest
	}
	return s.voidWaitDelivery(ctx, id, claimGen, status, lastError, lastError, &cancelReason)
}

// ClearWaitDelivery moves a claimed delivering wait to void and clears its
// resolution/display arguments without recording request cancel intent (for
// a pending target or submission input the runtime no longer knows about).
// Replay of the tenant key returns 409 input already resolved.
func (s *Store) ClearWaitDelivery(ctx context.Context, id uuid.UUID, claimGen int64, lastError string) (bool, error) {
	return s.voidWaitDelivery(ctx, id, claimGen, http.StatusConflict, lastError, "input already resolved", nil)
}

func (s *Store) voidWaitDelivery(ctx context.Context, id uuid.UUID, claimGen int64, receiptStatus int, lastError, receiptMessage string, cancelReason *string) (bool, error) {
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return false, fmt.Errorf("begin void wait delivery transaction: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	q := s.queries.WithTx(tx)
	locked, err := lockWaitRequestColumn(ctx, q, id)
	if err != nil {
		return false, fmt.Errorf("lock request for void wait delivery %s: %w", id, err)
	}
	if !locked {
		return false, nil
	}
	requestUUID, err := q.VoidWaitDelivery(ctx, db.VoidWaitDeliveryParams{
		ID: id, ClaimGen: claimGen,
		LastError: nullableText(truncateProtectedText(lastError, 1000)),
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("void wait delivery %s: %w", id, err)
	}
	if _, err := q.RejectWaitReceipt(ctx, db.RejectWaitReceiptParams{
		WaitID: id, RejectionStatus: int32(receiptStatus),
		LastError: nullableText(truncateProtectedText(receiptMessage, 1000)),
	}); err != nil {
		return false, fmt.Errorf("reject tenant input receipt for wait %s: %w", id, err)
	}
	if requestUUID.Valid {
		if cancelReason != nil {
			if _, err := q.CancelRequestByID(ctx, db.CancelRequestByIDParams{
				ID: requestUUID.UUID, CancelReason: nullableText(*cancelReason),
			}); err != nil {
				return false, fmt.Errorf("cancel request after wait delivery failure: %w", err)
			}
		}
		if _, err := q.TouchRequestUpdatedAt(ctx, requestUUID.UUID); err != nil {
			return false, fmt.Errorf("touch request after wait delivery clear: %w", err)
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return false, fmt.Errorf("commit void wait delivery: %w", err)
	}
	return true, nil
}

// ExpireDueWaits resolves open waits past their deadline to error(expired)
// with source=timeout and queues them for delivery. Each wait is processed in
// its own transaction, locking the request row before the wait row. For
// sub-agent waits the child request also receives cancel intent. Resolved and
// delivering waits are never touched (§5.4).
func (s *Store) ExpireDueWaits(ctx context.Context, limit int) ([]domain.ExpiredWait, error) {
	if limit <= 0 {
		limit = 50
	}
	payload := json.RawMessage(`{"code":"expired","message":"wait deadline expired"}`)
	expired := make([]domain.ExpiredWait, 0, limit)
	for attempts := 0; len(expired) < limit && attempts < limit*4; attempts++ {
		rows, err := s.queries.DueOpenWaits(ctx, 1)
		if err != nil {
			return nil, fmt.Errorf("list due open waits: %w", err)
		}
		if len(rows) == 0 {
			break
		}
		item, done, err := s.expireOneDueWait(ctx, rows[0], payload)
		if err != nil {
			return nil, err
		}
		if done {
			expired = append(expired, item)
		}
	}
	return expired, nil
}

func (s *Store) expireOneDueWait(ctx context.Context, row db.DueOpenWaitRow, payload []byte) (domain.ExpiredWait, bool, error) {
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return domain.ExpiredWait{}, false, fmt.Errorf("begin expire wait transaction: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	q := s.queries.WithTx(tx)
	if row.RequestUUID.Valid {
		if _, err := q.GetRequestForWaitUpdate(ctx, row.RequestUUID.UUID); err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return domain.ExpiredWait{}, false, nil
			}
			return domain.ExpiredWait{}, false, fmt.Errorf("lock request for expired wait %s: %w", row.ID, err)
		}
	}
	resolved, err := q.ExpireWait(ctx, db.ExpireWaitParams{ID: row.ID, Resolution: payload})
	if errors.Is(err, pgx.ErrNoRows) {
		return domain.ExpiredWait{}, false, nil
	}
	if err != nil {
		return domain.ExpiredWait{}, false, fmt.Errorf("expire wait %s: %w", row.ID, err)
	}
	if row.Kind == "approval" {
		if err := saveToolCallReceipt(ctx, tx, row.ID, "deny", "policy_timeout", "timeout"); err != nil {
			return domain.ExpiredWait{}, false, fmt.Errorf("save tool.call timeout decision: %w", err)
		}
		if s.businessAudit {
			var awaitingCallback bool
			if err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM vela.tool_call_evaluations
				WHERE wait_id = $1 AND policy_wait_id IS NOT NULL)`, row.ID).Scan(&awaitingCallback); err != nil {
				return domain.ExpiredWait{}, false, fmt.Errorf("load tool.call timeout phase: %w", err)
			}
			evidence := domain.PolicyAudit{ActionID: row.ID.String(), Phase: domain.PolicyAuditEvaluation,
				Decision: "deny", Result: audit.ResultFailure, ReasonCode: "policy_timeout"}
			if awaitingCallback {
				evidence.Phase, evidence.Result = domain.PolicyAuditContinuation, audit.ResultDenied
			}
			if err := s.enqueuePolicyAudit(ctx, tx, row.TenantID, row.RequestUUID.UUID, &evidence, ""); err != nil {
				return domain.ExpiredWait{}, false, err
			}
		}
	}
	if row.RequestUUID.Valid {
		if _, err := q.TouchRequestUpdatedAt(ctx, row.RequestUUID.UUID); err != nil {
			return domain.ExpiredWait{}, false, fmt.Errorf("touch request for expired wait %s: %w", row.ID, err)
		}
	}
	if resolved.ResolutionKind == "error" {
		if err := cancelWaitChild(ctx, q, row.ID, "parent_wait_error"); err != nil {
			return domain.ExpiredWait{}, false, fmt.Errorf("cancel child of expired wait %s: %w", row.ID, err)
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return domain.ExpiredWait{}, false, fmt.Errorf("commit expire wait %s: %w", row.ID, err)
	}
	item := domain.ExpiredWait{
		ID: row.ID, TenantID: row.TenantID, AgentID: row.AgentID, Kind: row.Kind,
		ResolutionKind: resolved.ResolutionKind, ResolutionSource: resolved.ResolutionSource,
		Resolution: append(json.RawMessage(nil), resolved.Resolution...),
	}
	if row.RequestUUID.Valid {
		value := row.RequestUUID.UUID
		item.RequestUUID = &value
	}
	if row.ChildRequestID.Valid {
		value := row.ChildRequestID.UUID
		item.ChildRequestID = &value
	}
	if row.Name.Valid {
		value := row.Name.String
		item.Name = &value
	}
	if row.PendingID.Valid {
		value := row.PendingID.String
		item.PendingID = &value
	}
	return item, true, nil
}

// SettleQueuedCancellations settles queued requests with cancel intent using
// the single terminal exit (I6). Each request gets its own transaction and row
// lock (FOR UPDATE SKIP LOCKED) so dispatchers/cancelers cannot race it and a
// failing item cannot roll back the rest of the batch.
func (s *Store) SettleQueuedCancellations(ctx context.Context, limit int) ([]domain.SettledCancellation, error) {
	if limit <= 0 {
		limit = 20
	}
	result := json.RawMessage(`{"status":"actor_failed","reason":"cancelled"}`)
	settled := make([]domain.SettledCancellation, 0, limit)
	for len(settled) < limit {
		item, quotaCharged, done, err := s.settleOneQueuedCancellation(ctx, result)
		if err != nil {
			return nil, err
		}
		if !done {
			break
		}
		metrics.AddTenantTokensUsed(quotaCharged)
		settled = append(settled, item)
	}
	return settled, nil
}

func (s *Store) settleOneQueuedCancellation(ctx context.Context, result json.RawMessage) (domain.SettledCancellation, int64, bool, error) {
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return domain.SettledCancellation{}, 0, false, fmt.Errorf("begin queued cancellation transaction: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	q := s.queries.WithTx(tx)
	rows, err := q.DueQueuedCancellations(ctx, 1)
	if err != nil {
		return domain.SettledCancellation{}, 0, false, fmt.Errorf("list queued cancellations: %w", err)
	}
	if len(rows) == 0 {
		return domain.SettledCancellation{}, 0, false, nil
	}
	row := rows[0]
	quotaCharged, err := s.settleRequestTx(ctx, q, domain.SettleRequestInput{
		ID: row.ID, Status: "failed", Result: result, LastError: "request cancelled",
	}, nil, false)
	if err != nil {
		return domain.SettledCancellation{}, 0, false, fmt.Errorf("settle queued cancelled request %s: %w", row.ID, err)
	}
	if err := tx.Commit(ctx); err != nil {
		return domain.SettledCancellation{}, 0, false, fmt.Errorf("commit queued cancellation %s: %w", row.ID, err)
	}
	item := domain.SettledCancellation{ID: row.ID, TenantID: row.TenantID, AgentID: row.AgentID}
	if row.ActorSubmissionID.Valid {
		value := row.ActorSubmissionID.Int64
		item.ActorSubmissionID = &value
	}
	if row.CancelReason.Valid {
		value := row.CancelReason.String
		item.CancelReason = &value
	}
	return item, quotaCharged, true, nil
}

// ClaimCancelCandidates claims admitted requests with cancel intent that are
// due for another cancel attempt, incrementing cancel_claim_gen as the claim
// fence and setting a short lease in cancel_next_attempt_at. Failure attempts
// are only incremented by RecordCancelFailure.
func (s *Store) ClaimCancelCandidates(ctx context.Context, lease time.Duration, limit int) ([]domain.CancelClaim, error) {
	return s.ClaimCancelForAdmission(ctx, lease, limit, uuid.Nil)
}

// ClaimCancelForAdmission uses the ordinary cancel lease, optionally restricted to a just-admitted request.
func (s *Store) ClaimCancelForAdmission(ctx context.Context, lease time.Duration, limit int, id uuid.UUID) ([]domain.CancelClaim, error) {
	micros, err := leaseMicros(lease)
	if err != nil {
		return nil, err
	}
	if limit <= 0 {
		limit = 20
	}
	rows, err := s.queries.ClaimCancelCandidates(ctx, micros, int32(limit), uuid.NullUUID{UUID: id, Valid: id != uuid.Nil})
	if err != nil {
		return nil, fmt.Errorf("claim cancel candidates: %w", err)
	}
	claims := make([]domain.CancelClaim, 0, len(rows))
	for _, row := range rows {
		claims = append(claims, domain.CancelClaim{
			Request: requestFromDB(row), ClaimGen: row.CancelClaimGen, Attempt: int(row.CancelAttempts),
		})
	}
	return claims, nil
}

// RecordCancelFailure increments cancel_attempts and schedules the next attempt
// (or now for terminal max-attempt settlement), fenced by cancel_claim_gen.
func (s *Store) RecordCancelFailure(ctx context.Context, id uuid.UUID, claimGen int64, nextAttemptAt time.Time) (int, bool, error) {
	attempts, err := s.queries.RecordCancelFailure(ctx, db.RecordCancelFailureParams{
		ID: id, ClaimGen: claimGen,
		NextAttemptAt: pgtype.Timestamptz{Time: nextAttemptAt, Valid: true},
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, false, nil
	}
	if err != nil {
		return 0, false, fmt.Errorf("record cancel failure %s: %w", id, err)
	}
	return int(attempts), true, nil
}

// MarkCancelAccepted records an accepted/terminal runtime cancel without
// counting a failure attempt, and clears any pending retry schedule.
func (s *Store) MarkCancelAccepted(ctx context.Context, id uuid.UUID, claimGen int64) (bool, error) {
	rows, err := s.queries.MarkCancelAccepted(ctx, db.MarkCancelAcceptedParams{ID: id, ClaimGen: claimGen})
	if err != nil {
		return false, fmt.Errorf("mark cancel accepted %s: %w", id, err)
	}
	return rows == 1, nil
}

// DeferCancel reschedules a cancel attempt without recording a failure.
// Used when the dedicated aggregate fence reports suspending (wait for the
// suspend attempt to settle or its lease to be reclaimed).
func (s *Store) DeferCancel(ctx context.Context, id uuid.UUID, claimGen int64, nextAttemptAt time.Time) (bool, error) {
	rows, err := s.queries.DeferCancel(ctx, db.DeferCancelParams{
		ID: id, ClaimGen: claimGen,
		NextAttemptAt: pgtype.Timestamptz{Time: nextAttemptAt, Valid: true},
	})
	if err != nil {
		return false, fmt.Errorf("defer cancel %s: %w", id, err)
	}
	return rows == 1, nil
}

// SettleCancelUnconfirmed settles an admitted cancel-intent request failed
// with cancel_unconfirmed through the single terminal exit (I6), fenced by
// cancel_claim_gen. Q7 final-reason override is applied by settleRequestTx.
func (s *Store) SettleCancelUnconfirmed(ctx context.Context, id uuid.UUID, claimGen int64, lastError string) (bool, error) {
	if lastError == "" {
		lastError = "cancel_unconfirmed"
	}
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return false, fmt.Errorf("begin cancel unconfirmed transaction: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	q := s.queries.WithTx(tx)
	request, err := q.GetRequestForWaitUpdate(ctx, id)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("lock request %s for cancel unconfirmed: %w", id, err)
	}
	if request.Status != "admitted" || !request.CancelRequestedAt.Valid ||
		request.CancelAcceptedAt.Valid || request.CancelClaimGen != claimGen {
		return false, nil
	}
	_, pending, err := pendingSettlementTx(ctx, q, id)
	if err != nil {
		return false, fmt.Errorf("load staged cancel unconfirmed %s: %w", id, err)
	}
	if pending {
		// The harvest worker owns the authoritative runtime terminal payload.
		// Q7 is applied by settleRequestTx when that worker settles the input.
		return false, nil
	}
	result := json.RawMessage(`{"status":"actor_failed","reason":"cancel_unconfirmed"}`)
	input := domain.SettleRequestInput{ID: id, Status: "failed", Result: result, LastError: lastError}
	quotaCharged, err := s.settleRequestTx(ctx, q, input, nil, false)
	if err != nil {
		return false, fmt.Errorf("settle cancel unconfirmed %s: %w", id, err)
	}
	if err := tx.Commit(ctx); err != nil {
		return false, fmt.Errorf("commit cancel unconfirmed %s: %w", id, err)
	}
	metrics.AddTenantTokensUsed(quotaCharged)
	return true, nil
}
