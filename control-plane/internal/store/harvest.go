package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/db"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/ai-hermes/vela/control-plane/internal/metrics"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
)

// StageRequestSettlement records a terminal runtime observation for harvest
// (request-harvest.md §2.1). An active aggregate keeps the request admitted
// and non-idle until the worker finishes every step. If suspension won before
// staging, the request is settled directly with unavailable harvest: cached
// interrupted requests are not polled while inactive, and the terminal
// observation must not wait for an external resume or wake the Actor.
// A pending harvest is never restaged: a stale observation cannot extend the
// deadline or clear another worker's lease.
func (s *Store) StageRequestSettlement(ctx context.Context, input domain.SettleRequestInput, timeout time.Duration) error {
	if input.Status != "completed" && input.Status != "failed" {
		return fmt.Errorf("invalid settle status %q", input.Status)
	}
	if timeout <= 0 {
		return errors.New("harvest timeout must be positive")
	}
	pending, err := json.Marshal(input)
	if err != nil {
		return fmt.Errorf("encode pending settlement for request %s: %w", input.ID, err)
	}
	micros := timeout.Microseconds()
	if micros <= 0 {
		micros = 1
	}
	var quotaCharged int64
	err = retryOnDeadlock(ctx, func() error {
		quotaCharged = 0
		tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
		if err != nil {
			return fmt.Errorf("begin stage settlement transaction: %w", err)
		}
		defer func() { _ = tx.Rollback(ctx) }()
		q := s.queries.WithTx(tx)
		row, err := q.GetRequestByID(ctx, input.ID)
		if errors.Is(err, pgx.ErrNoRows) {
			return fmt.Errorf("stage request %s: request not found", input.ID)
		}
		if err != nil {
			return fmt.Errorf("load request %s for settlement staging: %w", input.ID, err)
		}
		route := row.VelaAgentRequest
		suspendWon := false
		// Aggregate reset and loss settlement lock the aggregate before its
		// requests. Stage in the same order so a suspend claim and the pending
		// transition serialize without a reverse lock order.
		if route.AggregateID != "" {
			aggregate, err := q.GetAggregateBindingForUpdate(ctx, db.GetAggregateBindingForUpdateParams{
				TenantID: route.TenantID, AgentID: route.AgentID, AggregateID: route.AggregateID,
			})
			if err != nil && !errors.Is(err, pgx.ErrNoRows) {
				return fmt.Errorf("lock aggregate for request %s settlement staging: %w", input.ID, err)
			}
			if err == nil && aggregate.ActiveBindingID.Valid && aggregate.ActiveBindingID.UUID == route.BindingID {
				if aggregate.State == "config_switching" {
					return domain.ErrAggregateConfigSwitching
				}
				suspendWon = aggregate.State == "suspending" || aggregate.State == "suspended"
			}
			if err == nil && aggregate.State == "active" && aggregate.ActiveBindingID.Valid &&
				aggregate.ActiveBindingID.UUID == route.BindingID {
				// Invalidate a suspend candidate that observed the old activity
				// timestamp. The pending row also blocks idle, but this touch
				// keeps the stale claim fenced after harvest settles.
				if _, err := q.TouchAggregateActivity(ctx, db.TouchAggregateActivityParams{
					TenantID: route.TenantID, AgentID: route.AgentID, AggregateID: route.AggregateID,
					ActiveBindingID: route.BindingID,
				}); err != nil {
					return fmt.Errorf("touch aggregate for request %s settlement staging: %w", input.ID, err)
				}
			}
		}
		request, err := q.GetRequestForWaitUpdate(ctx, input.ID)
		if errors.Is(err, pgx.ErrNoRows) {
			return fmt.Errorf("stage request %s: request not found", input.ID)
		}
		if err != nil {
			return fmt.Errorf("lock request %s for settlement staging: %w", input.ID, err)
		}
		if suspendWon && (request.Status == "completed" || request.Status == "failed") {
			// A repeated stale observation after the direct terminal
			// transition must not add another callback or replace its input.
			return nil
		}
		if request.Status != "admitted" {
			return fmt.Errorf("request %s cannot stage settlement from status %s", input.ID, request.Status)
		}
		if suspendWon {
			locked, err := q.LockHarvestClaim(ctx, input.ID)
			if errors.Is(err, pgx.ErrNoRows) {
				return fmt.Errorf("stage request %s: request not found", input.ID)
			}
			if err != nil {
				return fmt.Errorf("lock harvest for request %s after suspension won: %w", input.ID, err)
			}
			if locked.HarvestState.Valid && locked.HarvestState.String == "pending" {
				return domain.ErrHarvestPending
			}
			// D1c integration point: capture the quota result returned by
			// settleRequestTx here and publish it only after this transaction
			// commits. Unlike the active staging hook below, this is terminal.
			quotaCharged, err = s.settleRequestTx(ctx, q, input, s.unavailableHarvest(), false)
			if err != nil {
				return fmt.Errorf("settle request %s after suspension won: %w", input.ID, err)
			}
			settled, err := q.GetRequestByID(ctx, input.ID)
			if err != nil {
				return fmt.Errorf("load direct settlement status for request %s: %w", input.ID, err)
			}
			if err := tx.Commit(ctx); err != nil {
				return fmt.Errorf("commit direct settlement for request %s: %w", input.ID, err)
			}
			metrics.IncRequestTerminal(settled.VelaAgentRequest.Status)
			return nil
		}
		rows, err := q.StageRequestSettlement(ctx, db.StageRequestSettlementParams{
			ID: input.ID, PendingSettlement: pending, TimeoutMicros: micros,
		})
		if err != nil {
			return fmt.Errorf("stage request %s settlement: %w", input.ID, err)
		}
		if rows != 1 {
			locked, lockErr := q.LockHarvestClaim(ctx, input.ID)
			if lockErr == nil && locked.HarvestState.Valid && locked.HarvestState.String == "pending" {
				return domain.ErrHarvestPending
			}
			return fmt.Errorf("request %s cannot stage settlement from status %s", input.ID, request.Status)
		}
		// D1c (tenant quotas) integration point: post terminal usage here,
		// after the pending row exists and before this transaction commits,
		// using the staging transaction's DB clock. The complete staged input
		// (including Result) is available in `input` and in pending_settlement;
		// do not settle the request in this hook.
		if err := tx.Commit(ctx); err != nil {
			return fmt.Errorf("commit stage request %s: %w", input.ID, err)
		}
		return nil
	})
	if err != nil {
		return err
	}
	metrics.AddTenantTokensUsed(quotaCharged)
	return nil
}

// ClaimPendingHarvests claims staged requests whose lease is free or expired.
// Each lease lasts until that request's harvest deadline plus grace, so a
// crashed worker cannot delay recovery beyond the Q24 step deadline for long.
// FOR UPDATE SKIP LOCKED keeps replicas from harvesting the same request.
func (s *Store) ClaimPendingHarvests(ctx context.Context, owner string, grace time.Duration, limit int) ([]domain.HarvestClaim, error) {
	micros, err := leaseMicros(grace)
	if err != nil {
		return nil, err
	}
	if owner == "" {
		owner = "harvester"
	}
	if limit <= 0 {
		limit = 8
	}
	rows, err := s.queries.ClaimPendingHarvests(ctx, owner, micros, int32(limit))
	if err != nil {
		return nil, fmt.Errorf("claim pending harvests: %w", err)
	}
	claims := make([]domain.HarvestClaim, 0, len(rows))
	for _, row := range rows {
		request := domain.Request{
			ID: row.ID, TenantID: row.TenantID, AgentID: row.AgentID,
			BindingID: row.BindingID, AggregateID: row.AggregateID,
			HarnessID: row.HarnessID, RequestID: row.RequestID, Status: row.Status,
		}
		if row.ActorSubmissionID.Valid {
			submissionID := row.ActorSubmissionID.Int64
			request.ActorSubmissionID = &submissionID
		}
		claim := domain.HarvestClaim{Request: request, LeaseOwner: owner}
		if row.HarvestDeadlineAt.Valid {
			claim.DeadlineAt = row.HarvestDeadlineAt.Time
		}
		if row.HarvestLeaseExpiresAt.Valid {
			claim.LeaseExpiresAt = row.HarvestLeaseExpiresAt.Time
		}
		claim.LeaseToken = row.HarvestClaimToken
		var settlement domain.SettleRequestInput
		if err := json.Unmarshal(row.PendingSettlement, &settlement); err != nil {
			s.failCorruptHarvestClaim(ctx, claim, fmt.Errorf("decode pending settlement: %w", err))
			continue
		}
		if settlement.ID != row.ID || (settlement.Status != "completed" && settlement.Status != "failed") {
			s.failCorruptHarvestClaim(ctx, claim, fmt.Errorf(
				"invalid pending settlement identity or status: id=%s status=%q", settlement.ID, settlement.Status))
			continue
		}
		claim.Settlement = settlement
		claims = append(claims, claim)
	}
	return claims, nil
}

func (s *Store) failCorruptHarvestClaim(ctx context.Context, claim domain.HarvestClaim, cause error) {
	settled := false
	err := retryOnDeadlock(ctx, func() error {
		settled = false
		tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
		if err != nil {
			return fmt.Errorf("begin corrupt harvest settlement transaction: %w", err)
		}
		defer func() { _ = tx.Rollback(ctx) }()
		q := s.queries.WithTx(tx)
		locked, err := q.LockHarvestClaim(ctx, claim.Request.ID)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil {
			return fmt.Errorf("lock corrupt harvest for request %s: %w", claim.Request.ID, err)
		}
		if !locked.HarvestState.Valid || locked.HarvestState.String != "pending" ||
			!locked.HarvestClaimToken.Valid || locked.HarvestClaimToken.Bytes != claim.LeaseToken ||
			locked.HarvestLeaseOwner.String != claim.LeaseOwner ||
			!locked.HarvestLeaseExpiresAt.Valid ||
			!locked.HarvestLeaseExpiresAt.Time.Equal(claim.LeaseExpiresAt) {
			return nil
		}
		input := domain.SettleRequestInput{
			ID: claim.Request.ID, Status: "failed",
			Result:    json.RawMessage(`{"status":"actor_failed","reason":"harvest_corrupt"}`),
			LastError: "harvest_corrupt",
		}
		if _, err := s.settleRequestTx(ctx, q, input, s.unavailableHarvest(), false); err != nil {
			return fmt.Errorf("settle corrupt harvest for request %s: %w", claim.Request.ID, err)
		}
		if err := tx.Commit(ctx); err != nil {
			return fmt.Errorf("commit corrupt harvest for request %s: %w", claim.Request.ID, err)
		}
		settled = true
		return nil
	})
	if err != nil {
		// Keep the fenced lease as retry backoff. Releasing immediately would let
		// the oldest corrupt row starve valid work under LIMIT 1.
		s.logger().Error("failed to terminate corrupt pending harvest",
			"request_id", claim.Request.ID, "lease_expires_at", claim.LeaseExpiresAt,
			"cause", cause, "error", err)
		return
	}
	if settled {
		metrics.IncRequestTerminal("failed")
		s.logger().Error("terminated corrupt pending harvest",
			"request_id", claim.Request.ID, "reason", "harvest_corrupt", "error", cause)
	}
}

// ReleaseHarvestClaim makes a pending request immediately reclaimable after a
// worker error. The owner, claim token, and exact claimed expiry fence stale
// workers from clearing a lease that another worker has already reclaimed.
func (s *Store) ReleaseHarvestClaim(ctx context.Context, claim domain.HarvestClaim) (bool, error) {
	released := false
	err := retryOnDeadlock(ctx, func() error {
		released = false
		rows, err := s.queries.ReleaseHarvestClaim(ctx, db.ReleaseHarvestClaimParams{
			ID: claim.Request.ID, HarvestLeaseOwner: claim.LeaseOwner,
			HarvestLeaseExpiresAt: pgtype.Timestamptz{Time: claim.LeaseExpiresAt, Valid: true},
			HarvestClaimToken:     claim.LeaseToken,
		})
		if err != nil {
			return fmt.Errorf("release harvest claim for request %s: %w", claim.Request.ID, err)
		}
		released = rows == 1
		return nil
	})
	return released, err
}

// CompleteHarvest settles a claimed request with its staged input and stores
// the harvest result in the same transaction (request-harvest.md §2.1.3).
// It is fenced by harvest state, lease owner, claim token, and expiry, so a
// worker whose lease expired cannot settle over the new owner. The callback row is written
// by settleRequestTx after every step, preserving callback ordering (Q24-3).
func (s *Store) CompleteHarvest(ctx context.Context, claim domain.HarvestClaim, harvest json.RawMessage, timedOut bool) (bool, error) {
	settled := false
	var quotaCharged int64
	err := retryOnDeadlock(ctx, func() error {
		settled = false
		quotaCharged = 0
		tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
		if err != nil {
			return fmt.Errorf("begin harvest completion transaction: %w", err)
		}
		defer func() { _ = tx.Rollback(ctx) }()
		q := s.queries.WithTx(tx)
		if claim.Request.AggregateID != "" {
			aggregate, err := q.GetAggregateBindingForUpdate(ctx, db.GetAggregateBindingForUpdateParams{
				TenantID: claim.Request.TenantID, AgentID: claim.Request.AgentID, AggregateID: claim.Request.AggregateID,
			})
			if err != nil && !errors.Is(err, pgx.ErrNoRows) {
				return fmt.Errorf("lock aggregate for harvest completion: %w", err)
			}
			if err == nil && aggregate.State == "config_switching" && aggregate.ActiveBindingID.Valid &&
				aggregate.ActiveBindingID.UUID == claim.Request.BindingID {
				return domain.ErrAggregateConfigSwitching
			}
		}
		locked, err := q.LockHarvestClaim(ctx, claim.Request.ID)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil {
			return fmt.Errorf("lock harvest for request %s: %w", claim.Request.ID, err)
		}
		if !locked.HarvestState.Valid || locked.HarvestState.String != "pending" ||
			!locked.HarvestClaimToken.Valid || locked.HarvestClaimToken.Bytes != claim.LeaseToken ||
			locked.HarvestLeaseOwner.String != claim.LeaseOwner ||
			!locked.HarvestLeaseExpiresAt.Valid ||
			!locked.HarvestLeaseExpiresAt.Time.Equal(claim.LeaseExpiresAt) {
			return nil
		}
		var input domain.SettleRequestInput
		if err := json.Unmarshal(locked.PendingSettlement, &input); err != nil {
			return fmt.Errorf("decode pending settlement for request %s: %w", claim.Request.ID, err)
		}
		quotaCharged, err = s.settleRequestTx(ctx, q, input, harvest, timedOut)
		if err != nil {
			return err
		}
		if err := tx.Commit(ctx); err != nil {
			return fmt.Errorf("commit harvest for request %s: %w", claim.Request.ID, err)
		}
		settled = true
		return nil
	})
	if err == nil && settled {
		metrics.AddTenantTokensUsed(quotaCharged)
	}
	return settled, err
}

// SettleRequestWithHarvest settles a request that must bypass harvest (lost
// Actor, unreachable runtime). It refuses to clear a live harvest lease: if a
// worker already staged the request, that worker owns the terminal transition.
func (s *Store) SettleRequestWithHarvest(ctx context.Context, input domain.SettleRequestInput, harvest json.RawMessage) error {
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
			return fmt.Errorf("lock request %s for settle: %w", input.ID, err)
		}
		if locked.HarvestState.Valid && locked.HarvestState.String == "pending" {
			return domain.ErrHarvestPending
		}
		quotaCharged, err = s.settleRequestTx(ctx, q, input, harvest, false)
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
