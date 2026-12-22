package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/db"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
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

// ClaimDueWaits atomically claims due resolved waits and delivering waits whose
// lease expired, incrementing claim_gen and recording a lease (I2/I3, §8).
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
// backoff scheduling, fenced by claim_gen/state.
func (s *Store) RetryWaitDelivery(ctx context.Context, id uuid.UUID, claimGen int64, nextAttemptAt time.Time, lastError string) (bool, error) {
	rows, err := s.queries.RetryWaitDelivery(ctx, db.RetryWaitDeliveryParams{
		ID: id, ClaimGen: claimGen,
		NextAttemptAt: pgtype.Timestamptz{Time: nextAttemptAt, Valid: true},
		LastError:     nullableText(truncateProtectedText(lastError, 1000)),
	})
	if err != nil {
		return false, fmt.Errorf("retry wait delivery %s: %w", id, err)
	}
	return rows == 1, nil
}

// VoidWaitDelivery permanently fails a claimed delivery (immediate permanent
// runtime rejection or retry cap): the wait becomes void and the owning
// request gets a persistent cancel intent (waits design §5.4/Q7).
func (s *Store) VoidWaitDelivery(ctx context.Context, id uuid.UUID, claimGen int64, lastError, cancelReason string) (bool, error) {
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return false, fmt.Errorf("begin void wait delivery transaction: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	q := s.queries.WithTx(tx)
	requestUUID, err := q.VoidWaitDelivery(ctx, db.VoidWaitDeliveryParams{
		ID: id, ClaimGen: claimGen,
		LastError:        nullableText(truncateProtectedText(lastError, 1000)),
		ResolutionSource: "cancel",
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("void wait delivery %s: %w", id, err)
	}
	if requestUUID.Valid {
		if _, err := q.CancelRequestByID(ctx, db.CancelRequestByIDParams{
			ID: requestUUID.UUID, CancelReason: nullableText(cancelReason),
		}); err != nil {
			return false, fmt.Errorf("cancel request after wait delivery failure: %w", err)
		}
		if _, err := q.TouchRequestUpdatedAt(ctx, requestUUID.UUID); err != nil {
			return false, fmt.Errorf("touch request after wait delivery failure: %w", err)
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return false, fmt.Errorf("commit void wait delivery: %w", err)
	}
	return true, nil
}

// ExpireDueWaits resolves open waits past their deadline to error(expired)
// with source=timeout and queues them for delivery. For sub-agent waits the
// child request also receives cancel intent. Resolved/delivering waits are
// never touched (§5.4).
func (s *Store) ExpireDueWaits(ctx context.Context, limit int) ([]domain.ExpiredWait, error) {
	if limit <= 0 {
		limit = 50
	}
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return nil, fmt.Errorf("begin expire waits transaction: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	q := s.queries.WithTx(tx)
	rows, err := q.DueOpenWaits(ctx, int32(limit))
	if err != nil {
		return nil, fmt.Errorf("list due open waits: %w", err)
	}
	payload := json.RawMessage(`{"code":"expired","message":"wait deadline expired"}`)
	expired := make([]domain.ExpiredWait, 0, len(rows))
	for _, row := range rows {
		resolved, err := q.ExpireWait(ctx, db.ExpireWaitParams{ID: row.ID, Resolution: payload})
		if err != nil {
			return nil, fmt.Errorf("expire wait %s: %w", row.ID, err)
		}
		if resolved == 0 {
			continue
		}
		if row.RequestUUID.Valid {
			if _, err := q.TouchRequestUpdatedAt(ctx, row.RequestUUID.UUID); err != nil {
				return nil, fmt.Errorf("touch request for expired wait %s: %w", row.ID, err)
			}
		}
		if err := cancelWaitChild(ctx, q, row.ID, "parent_wait_error"); err != nil {
			return nil, fmt.Errorf("cancel child of expired wait %s: %w", row.ID, err)
		}
		item := domain.ExpiredWait{
			ID: row.ID, TenantID: row.TenantID, AgentID: row.AgentID, Kind: row.Kind,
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
		expired = append(expired, item)
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, fmt.Errorf("commit expire waits: %w", err)
	}
	return expired, nil
}

// SettleQueuedCancellations settles queued requests with cancel intent using
// the single terminal exit (I6). Rows are locked with FOR UPDATE SKIP LOCKED
// so dispatchers/cancelers cannot race the same queued request.
func (s *Store) SettleQueuedCancellations(ctx context.Context, limit int) ([]domain.SettledCancellation, error) {
	if limit <= 0 {
		limit = 20
	}
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return nil, fmt.Errorf("begin queued cancellation transaction: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	q := s.queries.WithTx(tx)
	rows, err := q.DueQueuedCancellations(ctx, int32(limit))
	if err != nil {
		return nil, fmt.Errorf("list queued cancellations: %w", err)
	}
	result := json.RawMessage(`{"status":"actor_failed","reason":"cancelled"}`)
	settled := make([]domain.SettledCancellation, 0, len(rows))
	for _, row := range rows {
		if err := settleRequestTx(ctx, q, domain.SettleRequestInput{
			ID: row.ID, Status: "failed", Result: result, LastError: "request cancelled",
		}); err != nil {
			return nil, fmt.Errorf("settle queued cancelled request %s: %w", row.ID, err)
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
		settled = append(settled, item)
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, fmt.Errorf("commit queued cancellations: %w", err)
	}
	return settled, nil
}

// ClaimCancelCandidates claims admitted requests with cancel intent that are
// due for another cancel attempt, incrementing cancel_attempts as the claim
// fence and setting a short lease in cancel_next_attempt_at.
func (s *Store) ClaimCancelCandidates(ctx context.Context, lease time.Duration, limit int) ([]domain.CancelClaim, error) {
	micros, err := leaseMicros(lease)
	if err != nil {
		return nil, err
	}
	if limit <= 0 {
		limit = 20
	}
	rows, err := s.queries.ClaimCancelCandidates(ctx, micros, int32(limit))
	if err != nil {
		return nil, fmt.Errorf("claim cancel candidates: %w", err)
	}
	claims := make([]domain.CancelClaim, 0, len(rows))
	for _, row := range rows {
		claims = append(claims, domain.CancelClaim{
			Request: requestFromDB(row), Attempt: int(row.CancelAttempts),
		})
	}
	return claims, nil
}

// ScheduleCancelRetry sets the next cancel attempt time, fenced by the claimed
// cancel_attempts generation.
func (s *Store) ScheduleCancelRetry(ctx context.Context, id uuid.UUID, attempt int, nextAttemptAt time.Time) (bool, error) {
	rows, err := s.queries.ScheduleCancelRetry(ctx, db.ScheduleCancelRetryParams{
		ID: id, Attempt: int32(attempt),
		NextAttemptAt: pgtype.Timestamptz{Time: nextAttemptAt, Valid: true},
	})
	if err != nil {
		return false, fmt.Errorf("schedule cancel retry %s: %w", id, err)
	}
	return rows == 1, nil
}

// SettleCancelUnconfirmed settles an admitted cancel-intent request failed
// with cancel_unconfirmed through the single terminal exit (I6), fenced by the
// claimed cancel_attempts generation.
func (s *Store) SettleCancelUnconfirmed(ctx context.Context, id uuid.UUID, attempt int, lastError string) (bool, error) {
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
	if request.Status != "admitted" || !request.CancelRequestedAt.Valid || int(request.CancelAttempts) != attempt {
		return false, nil
	}
	result := json.RawMessage(`{"status":"actor_failed","reason":"cancel_unconfirmed"}`)
	if err := settleRequestTx(ctx, q, domain.SettleRequestInput{
		ID: id, Status: "failed", Result: result, LastError: lastError,
	}); err != nil {
		return false, fmt.Errorf("settle cancel unconfirmed %s: %w", id, err)
	}
	if err := tx.Commit(ctx); err != nil {
		return false, fmt.Errorf("commit cancel unconfirmed %s: %w", id, err)
	}
	return true, nil
}
