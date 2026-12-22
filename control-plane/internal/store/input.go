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
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"
)

func isUniqueViolation(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && pgErr.Code == "23505"
}

func messageInputReceiptFromDB(row db.MessageInputReceipt) domain.MessageInputReceipt {
	receipt := domain.MessageInputReceipt{
		ID: row.ID, TenantID: row.TenantID, AgentID: row.AgentID, RequestUUID: row.RequestUUID,
		IdempotencyKey: row.IdempotencyKey, RequestHash: row.RequestHash, Kind: row.Kind,
		Payload: append(json.RawMessage(nil), row.Payload...), State: row.State,
		DeliveryAttempts: int(row.DeliveryAttempts), ClaimGen: row.ClaimGen,
	}
	if row.InputID.Valid {
		value := row.InputID.String
		receipt.InputID = &value
	}
	if row.CreatedSubmissionID.Valid {
		value := row.CreatedSubmissionID.Int64
		receipt.CreatedSubmissionID = &value
	}
	if row.RejectionStatus.Valid {
		value := int(row.RejectionStatus.Int32)
		receipt.RejectionStatus = &value
	}
	if row.LastError.Valid {
		value := row.LastError.String
		receipt.LastError = &value
	}
	if row.NextAttemptAt.Valid {
		value := row.NextAttemptAt.Time
		receipt.NextAttemptAt = &value
	}
	if row.LeaseOwner.Valid {
		value := row.LeaseOwner.String
		receipt.LeaseOwner = &value
	}
	if row.LeaseExpiresAt.Valid {
		value := row.LeaseExpiresAt.Time
		receipt.LeaseExpiresAt = &value
	}
	if row.CreatedAt.Valid {
		receipt.CreatedAt = row.CreatedAt.Time
	}
	if row.UpdatedAt.Valid {
		receipt.UpdatedAt = row.UpdatedAt.Time
	}
	if row.AcceptedAt.Valid {
		value := row.AcceptedAt.Time
		receipt.AcceptedAt = &value
	}
	if row.RejectedAt.Valid {
		value := row.RejectedAt.Time
		receipt.RejectedAt = &value
	}
	return receipt
}

func replayWaitReceipt(row db.VelaRequestWait, requestHash string) (domain.TenantInputResult, error) {
	if !row.ResolutionHash.Valid || row.ResolutionHash.String != requestHash {
		return domain.TenantInputResult{}, domain.ErrIdempotencyConflict
	}
	wait := waitFromDB(row)
	result := domain.TenantInputResult{Replay: true, Wait: wait}
	if wait.State == "open" && wait.LastRejectionStatus != nil {
		result.RejectionStatus = *wait.LastRejectionStatus
		if wait.LastRejection != nil {
			result.RejectionError = *wait.LastRejection
		}
	}
	return result, nil
}

// ResolveTenantInput performs receipt-first tenant input resolution for a
// targeted submission_input wait. The request row is locked first; receipt
// lookup happens before any wait state check, and open->resolved plus the
// immediate delivery claim (claim_gen fence) happen in the same transaction.
func (s *Store) ResolveTenantInput(ctx context.Context, params domain.TenantInputParams) (domain.TenantInputResult, error) {
	if params.IdempotencyKey == "" {
		return domain.TenantInputResult{}, errors.New("idempotency key is required")
	}
	micros, err := leaseMicros(params.Lease)
	if err != nil {
		return domain.TenantInputResult{}, err
	}
	if params.Owner == "" {
		params.Owner = "api-input"
	}
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return domain.TenantInputResult{}, fmt.Errorf("begin tenant input transaction: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	q := s.queries.WithTx(tx)
	request, err := q.GetRequestForWaitUpdate(ctx, params.RequestUUID)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return domain.TenantInputResult{}, pgx.ErrNoRows
		}
		return domain.TenantInputResult{}, fmt.Errorf("lock request for tenant input: %w", err)
	}
	if request.TenantID != params.TenantID {
		return domain.TenantInputResult{}, pgx.ErrNoRows
	}

	key := pgtype.Text{String: params.IdempotencyKey, Valid: true}
	waitReceipt, err := q.GetWaitReceipt(ctx, db.GetWaitReceiptParams{
		RequestUUID: params.RequestUUID, ResolutionKey: key,
	})
	if err == nil {
		return replayWaitReceipt(waitReceipt, params.RequestHash)
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return domain.TenantInputResult{}, fmt.Errorf("lookup wait receipt: %w", err)
	}
	if _, err := q.GetMessageInputReceiptByKey(ctx, db.GetMessageInputReceiptByKeyParams{
		RequestUUID: params.RequestUUID, IdempotencyKey: params.IdempotencyKey,
	}); err == nil {
		// Receipts share the (request_uuid, idempotencyKey) namespace across
		// target waits and no-target messages; a cross-table collision with a
		// different request shape is an idempotency conflict.
		return domain.TenantInputResult{}, domain.ErrIdempotencyConflict
	} else if !errors.Is(err, pgx.ErrNoRows) {
		return domain.TenantInputResult{}, fmt.Errorf("lookup message input receipt: %w", err)
	}

	waitRow, err := q.GetSubmissionWaitByPending(ctx, db.GetSubmissionWaitByPendingParams{
		TenantID: params.TenantID, RequestUUID: params.RequestUUID,
		PendingID: pgtype.Text{String: params.Target, Valid: true},
	})
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return domain.TenantInputResult{}, domain.ErrWaitTargetNotFound
		}
		return domain.TenantInputResult{}, fmt.Errorf("load target wait: %w", err)
	}
	if waitRow.State != "open" {
		return domain.TenantInputResult{}, domain.ErrInputAlreadyResolved
	}
	if request.Status != "admitted" {
		return domain.TenantInputResult{}, domain.ErrInputAlreadyResolved
	}
	if !domain.InputKindMatchesWait(waitRow.Kind, params.Kind) {
		return domain.TenantInputResult{}, fmt.Errorf("%w: input kind %s does not match pending kind %s",
			domain.ErrInputKindMismatch, params.Kind, waitRow.Kind)
	}
	rows, err := q.ResolveWait(ctx, db.ResolveWaitParams{
		ID: waitRow.ID, RequestUUID: params.RequestUUID,
		ResolutionKind: params.Kind, ResolutionSource: "user", Resolution: params.Payload,
		ResolutionKey: key, ResolutionHash: pgtype.Text{String: params.RequestHash, Valid: true},
		ResolvedBy: nullableText(params.ResolvedBy),
	})
	if err != nil {
		if isUniqueViolation(err) {
			receipt, lookupErr := q.GetWaitReceipt(ctx, db.GetWaitReceiptParams{
				RequestUUID: params.RequestUUID, ResolutionKey: key,
			})
			if lookupErr == nil {
				return replayWaitReceipt(receipt, params.RequestHash)
			}
			return domain.TenantInputResult{}, domain.ErrIdempotencyConflict
		}
		return domain.TenantInputResult{}, fmt.Errorf("resolve tenant wait: %w", err)
	}
	if rows == 0 {
		return domain.TenantInputResult{}, domain.ErrInputAlreadyResolved
	}
	claimRow, err := q.ClaimWaitByID(ctx, waitRow.ID, params.Owner, micros)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return domain.TenantInputResult{}, domain.ErrInputAlreadyResolved
		}
		return domain.TenantInputResult{}, fmt.Errorf("claim resolved wait: %w", err)
	}
	if _, err := q.TouchRequestUpdatedAt(ctx, params.RequestUUID); err != nil {
		return domain.TenantInputResult{}, fmt.Errorf("touch request after wait resolution: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return domain.TenantInputResult{}, fmt.Errorf("commit tenant input resolution: %w", err)
	}
	wait := waitFromDB(claimRow)
	return domain.TenantInputResult{
		Wait:  wait,
		Claim: &domain.WaitClaim{Wait: wait, ClaimGen: claimRow.ClaimGen},
	}, nil
}

// ReopenWaitUserInput undoes a claimed user resolution after a runtime shape
// rejection: the wait returns to open with last_rejection/last_rejection_status
// while keeping the resolution_key/hash receipt so retries replay the failure.
func (s *Store) ReopenWaitUserInput(ctx context.Context, id uuid.UUID, claimGen int64, status int, lastError string) (bool, error) {
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return false, fmt.Errorf("begin reopen wait transaction: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	q := s.queries.WithTx(tx)
	locked, err := lockWaitRequestColumn(ctx, q, id)
	if err != nil {
		return false, fmt.Errorf("lock request for reopen wait %s: %w", id, err)
	}
	if !locked {
		return false, nil
	}
	message := truncateProtectedText(lastError, 1000)
	requestUUID, err := q.ReopenWaitUserInput(ctx, db.ReopenWaitUserInputParams{
		ID: id, ClaimGen: claimGen,
		LastRejectionStatus: pgtype.Int4{Int32: int32(status), Valid: true},
		LastRejection:       nullableText(message),
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("reopen wait %s: %w", id, err)
	}
	if requestUUID.Valid {
		if _, err := q.TouchRequestUpdatedAt(ctx, requestUUID.UUID); err != nil {
			return false, fmt.Errorf("touch request after reopen wait %s: %w", id, err)
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return false, fmt.Errorf("commit reopen wait %s: %w", id, err)
	}
	return true, nil
}

// PrepareMessageInput checks the shared receipt namespace, inserts a durable
// queued receipt for a no-target kind:"message" input, and claims it for the
// immediate delivery attempt in one transaction under the request row lock.
func (s *Store) PrepareMessageInput(ctx context.Context, params domain.MessageInputPrepareParams) (domain.MessageInputPrepareResult, error) {
	if params.IdempotencyKey == "" {
		return domain.MessageInputPrepareResult{}, errors.New("idempotency key is required")
	}
	micros, err := leaseMicros(params.Lease)
	if err != nil {
		return domain.MessageInputPrepareResult{}, err
	}
	if params.Owner == "" {
		params.Owner = "api-input"
	}
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return domain.MessageInputPrepareResult{}, fmt.Errorf("begin message input transaction: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	q := s.queries.WithTx(tx)
	request, err := q.GetRequestForWaitUpdate(ctx, params.RequestUUID)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return domain.MessageInputPrepareResult{}, pgx.ErrNoRows
		}
		return domain.MessageInputPrepareResult{}, fmt.Errorf("lock request for message input: %w", err)
	}
	if request.TenantID != params.TenantID {
		return domain.MessageInputPrepareResult{}, pgx.ErrNoRows
	}
	if _, err := q.GetWaitReceipt(ctx, db.GetWaitReceiptParams{
		RequestUUID:   params.RequestUUID,
		ResolutionKey: pgtype.Text{String: params.IdempotencyKey, Valid: true},
	}); err == nil {
		return domain.MessageInputPrepareResult{}, domain.ErrIdempotencyConflict
	} else if !errors.Is(err, pgx.ErrNoRows) {
		return domain.MessageInputPrepareResult{}, fmt.Errorf("lookup wait receipt for message: %w", err)
	}
	row, err := q.GetMessageInputReceiptByKey(ctx, db.GetMessageInputReceiptByKeyParams{
		RequestUUID: params.RequestUUID, IdempotencyKey: params.IdempotencyKey,
	})
	if err == nil {
		if row.RequestHash != params.RequestHash {
			return domain.MessageInputPrepareResult{}, domain.ErrIdempotencyConflict
		}
		return domain.MessageInputPrepareResult{Replay: true, Receipt: messageInputReceiptFromDB(row)}, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return domain.MessageInputPrepareResult{}, fmt.Errorf("lookup message input receipt: %w", err)
	}
	switch request.Status {
	case "admitted":
	case "completed", "failed":
		return domain.MessageInputPrepareResult{}, domain.ErrInputRequestTerminal
	default:
		return domain.MessageInputPrepareResult{}, domain.ErrInputRequestNotAdmitted
	}
	id := uuid.New()
	if _, err := q.InsertMessageInputReceipt(ctx, db.InsertMessageInputReceiptParams{
		ID: id, TenantID: params.TenantID, AgentID: request.AgentID,
		RequestUUID: params.RequestUUID, IdempotencyKey: params.IdempotencyKey,
		RequestHash: params.RequestHash, Kind: "message", Payload: params.Payload,
	}); err != nil {
		if isUniqueViolation(err) {
			existing, lookupErr := q.GetMessageInputReceiptByKey(ctx, db.GetMessageInputReceiptByKeyParams{
				RequestUUID: params.RequestUUID, IdempotencyKey: params.IdempotencyKey,
			})
			if lookupErr == nil {
				if existing.RequestHash != params.RequestHash {
					return domain.MessageInputPrepareResult{}, domain.ErrIdempotencyConflict
				}
				return domain.MessageInputPrepareResult{Replay: true, Receipt: messageInputReceiptFromDB(existing)}, nil
			}
			return domain.MessageInputPrepareResult{}, domain.ErrIdempotencyConflict
		}
		return domain.MessageInputPrepareResult{}, fmt.Errorf("insert message input receipt: %w", err)
	}
	claimRow, err := q.ClaimMessageInputByID(ctx, id, params.Owner, micros)
	if err != nil {
		return domain.MessageInputPrepareResult{}, fmt.Errorf("claim message input receipt: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return domain.MessageInputPrepareResult{}, fmt.Errorf("commit message input receipt: %w", err)
	}
	receipt := messageInputReceiptFromDB(claimRow)
	return domain.MessageInputPrepareResult{
		Receipt: receipt,
		Claim:   &domain.MessageInputClaim{Receipt: receipt, ClaimGen: claimRow.ClaimGen},
	}, nil
}

func (s *Store) ClaimDueMessageInputs(ctx context.Context, owner string, lease time.Duration, limit int) ([]domain.MessageInputClaim, error) {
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
	rows, err := s.queries.ClaimDueMessageInputs(ctx, owner, micros, int32(limit))
	if err != nil {
		return nil, fmt.Errorf("claim due message inputs: %w", err)
	}
	claims := make([]domain.MessageInputClaim, 0, len(rows))
	for _, row := range rows {
		receipt := messageInputReceiptFromDB(row)
		claims = append(claims, domain.MessageInputClaim{Receipt: receipt, ClaimGen: row.ClaimGen})
	}
	return claims, nil
}

func (s *Store) AcceptMessageInput(ctx context.Context, id uuid.UUID, claimGen int64, accept domain.MessageInputAccept) (bool, error) {
	params := db.AcceptMessageInputParams{
		ID: id, ClaimGen: claimGen,
		InputID: nullableText(accept.RuntimeInputID),
	}
	if accept.CreatedSubmissionID != nil {
		params.CreatedSubmissionID = pgtype.Int8{Int64: *accept.CreatedSubmissionID, Valid: true}
	}
	rows, err := s.queries.AcceptMessageInput(ctx, params)
	if err != nil {
		return false, fmt.Errorf("accept message input: %w", err)
	}
	return rows == 1, nil
}

func (s *Store) RejectMessageInput(ctx context.Context, id uuid.UUID, claimGen int64, status int, lastError string) (bool, error) {
	rows, err := s.queries.RejectMessageInput(ctx, db.RejectMessageInputParams{
		ID: id, ClaimGen: claimGen, RejectionStatus: int32(status),
		LastError: nullableText(truncateProtectedText(lastError, 1000)),
	})
	if err != nil {
		return false, fmt.Errorf("reject message input: %w", err)
	}
	return rows == 1, nil
}

func (s *Store) RetryMessageInput(ctx context.Context, id uuid.UUID, claimGen int64, nextAttemptAt time.Time, lastError string) (bool, error) {
	rows, err := s.queries.RetryMessageInput(ctx, db.RetryMessageInputParams{
		ID: id, ClaimGen: claimGen,
		NextAttemptAt: pgtype.Timestamptz{Time: nextAttemptAt, Valid: true},
		LastError:     nullableText(truncateProtectedText(lastError, 1000)),
	})
	if err != nil {
		return false, fmt.Errorf("retry message input: %w", err)
	}
	return rows == 1, nil
}

// GetRequestWaitView returns the tenant-visible waiting flag and the open
// submission_input waits' display snapshots for request detail/SSE.
func (s *Store) GetRequestWaitView(ctx context.Context, tenantID string, id uuid.UUID) (domain.RequestWaitView, error) {
	waiting, err := s.queries.RequestHasOpenWait(ctx, db.RequestHasOpenWaitParams{
		TenantID: tenantID, RequestUUID: id,
	})
	if err != nil {
		return domain.RequestWaitView{}, fmt.Errorf("request has open wait: %w", err)
	}
	rows, err := s.queries.ListOpenSubmissionWaits(ctx, db.ListOpenSubmissionWaitsParams{
		TenantID: tenantID, RequestUUID: id,
	})
	if err != nil {
		return domain.RequestWaitView{}, fmt.Errorf("list open submission waits: %w", err)
	}
	view := domain.RequestWaitView{Waiting: waiting, PendingInputs: make([]domain.PendingInputView, 0, len(rows))}
	for _, row := range rows {
		wait := waitFromDB(row)
		var display domain.PendingInput
		if len(row.Display) > 0 {
			_ = json.Unmarshal(row.Display, &display)
		}
		if display.ID == "" && wait.PendingID != nil {
			display.ID = *wait.PendingID
		}
		if display.Kind == "" {
			display.Kind = wait.Kind
		}
		item := domain.PendingInputView{
			ID: display.ID, Kind: display.Kind, CallID: display.CallID, Name: display.Name,
			Arguments: display.Arguments, Summary: display.Summary,
			CreatedAt: display.CreatedAt, ExpiresAt: display.ExpiresAt,
			DeadlineAt: wait.DeadlineAt, ChildRequestID: wait.ChildRequestID,
		}
		if wait.LastRejection != nil && *wait.LastRejection != "" {
			value := *wait.LastRejection
			item.LastRejection = &value
		}
		view.PendingInputs = append(view.PendingInputs, item)
	}
	return view, nil
}

// ListRequestWaiting reports which of the given requests currently have an
// open wait (all wait kinds). Used by list endpoints that omit pendingInputs.
func (s *Store) ListRequestWaiting(ctx context.Context, tenantID string, ids []uuid.UUID) (map[uuid.UUID]bool, error) {
	result := make(map[uuid.UUID]bool, len(ids))
	if len(ids) == 0 {
		return result, nil
	}
	rows, err := s.queries.ListRequestWaiting(ctx, db.ListRequestWaitingParams{
		TenantID: tenantID, RequestUUIDs: ids,
	})
	if err != nil {
		return nil, fmt.Errorf("list waiting requests: %w", err)
	}
	for _, id := range rows {
		result[id] = true
	}
	return result, nil
}
