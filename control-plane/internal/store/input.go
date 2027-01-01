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

func inputReceiptFromDB(row db.InputReceipt) domain.InputReceipt {
	receipt := domain.InputReceipt{
		ID: row.ID, TenantID: row.TenantID, AgentID: row.AgentID, RequestUUID: row.RequestUUID,
		IdempotencyKey: row.IdempotencyKey, RequestHash: row.RequestHash, Kind: row.Kind,
		Payload: append(json.RawMessage(nil), row.Payload...), State: row.State,
		DeliveryAttempts: int(row.DeliveryAttempts), ClaimGen: row.ClaimGen,
	}
	if row.WaitID.Valid {
		value := row.WaitID.UUID
		receipt.WaitID = &value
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

func replayInputReceipt(row db.InputReceipt, requestHash string) (domain.TenantInputResult, error) {
	if row.RequestHash != requestHash {
		return domain.TenantInputResult{}, domain.ErrIdempotencyConflict
	}
	return domain.TenantInputResult{Replay: true, Receipt: inputReceiptFromDB(row)}, nil
}

// LookupInputReceipt performs the receipt-first check before policy hooks or
// wait state validation. It returns found=false when no receipt exists.
func (s *Store) LookupInputReceipt(ctx context.Context, tenantID string, requestUUID uuid.UUID, idempotencyKey, requestHash string) (domain.TenantInputResult, bool, error) {
	row, err := s.queries.GetInputReceiptByKey(ctx, db.GetInputReceiptByKeyParams{
		RequestUUID: requestUUID, IdempotencyKey: idempotencyKey,
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return domain.TenantInputResult{}, false, nil
	}
	if err != nil {
		return domain.TenantInputResult{}, false, fmt.Errorf("lookup tenant input receipt: %w", err)
	}
	if row.TenantID != tenantID {
		return domain.TenantInputResult{}, false, nil
	}
	replay, err := replayInputReceipt(row, requestHash)
	if err != nil {
		return domain.TenantInputResult{}, false, err
	}
	return replay, true, nil
}

// ResolveTenantInput performs receipt-first tenant input resolution for a
// targeted submission_input wait. The request row is locked first; receipt
// lookup happens before any wait state check, and open->resolved plus the
// immediate delivery claim (claim_gen fence) happen in the same transaction.
func (s *Store) ResolveTenantInput(ctx context.Context, params domain.TenantInputParams) (domain.TenantInputResult, error) {
	if params.IdempotencyKey == "" {
		return domain.TenantInputResult{}, errors.New("idempotency key is required")
	}
	var micros int64
	if !params.QueueOnly {
		leaseValue, leaseErr := leaseMicros(params.Lease)
		if leaseErr != nil {
			return domain.TenantInputResult{}, leaseErr
		}
		micros = leaseValue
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

	if existing, err := q.GetInputReceiptByKey(ctx, db.GetInputReceiptByKeyParams{
		RequestUUID: params.RequestUUID, IdempotencyKey: params.IdempotencyKey,
	}); err == nil {
		return replayInputReceipt(existing, params.RequestHash)
	} else if !errors.Is(err, pgx.ErrNoRows) {
		return domain.TenantInputResult{}, fmt.Errorf("lookup tenant input receipt: %w", err)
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
	if waitRow.Kind == "approval" {
		return domain.TenantInputResult{}, domain.ErrWaitTargetNotFound
	}
	if waitRow.State != "open" {
		return domain.TenantInputResult{}, domain.ErrInputAlreadyResolved
	}
	if request.Status != "admitted" {
		return domain.TenantInputResult{}, domain.ErrInputAlreadyResolved
	}
	if err := validateTenantWaitInput(ctx, tx, waitRow, params.Kind, params.Payload); err != nil {
		return domain.TenantInputResult{}, err
	}
	receiptID := params.ReceiptID
	if receiptID == uuid.Nil {
		receiptID = uuid.New()
	}
	receiptState := "delivering"
	if params.QueueOnly {
		receiptState = "queued"
	}
	if _, err := q.InsertInputReceipt(ctx, db.InsertInputReceiptParams{
		ID: receiptID, TenantID: params.TenantID, AgentID: request.AgentID,
		RequestUUID: params.RequestUUID, WaitID: uuid.NullUUID{UUID: waitRow.ID, Valid: true},
		IdempotencyKey: params.IdempotencyKey, RequestHash: params.RequestHash,
		Kind: params.Kind, Payload: params.Payload, State: receiptState,
	}); err != nil {
		if isUniqueViolation(err) {
			existing, lookupErr := q.GetInputReceiptByKey(ctx, db.GetInputReceiptByKeyParams{
				RequestUUID: params.RequestUUID, IdempotencyKey: params.IdempotencyKey,
			})
			if lookupErr == nil {
				return replayInputReceipt(existing, params.RequestHash)
			}
			return domain.TenantInputResult{}, domain.ErrIdempotencyConflict
		}
		return domain.TenantInputResult{}, fmt.Errorf("insert tenant input receipt: %w", err)
	}
	key := pgtype.Text{String: params.IdempotencyKey, Valid: true}
	rows, err := q.ResolveWait(ctx, db.ResolveWaitParams{
		ID: waitRow.ID, RequestUUID: params.RequestUUID,
		ResolutionKind: params.Kind, ResolutionSource: "user", Resolution: params.Payload,
		ResolutionKey: key, ResolutionHash: pgtype.Text{String: params.RequestHash, Valid: true},
		ResolvedBy: nullableText(params.ResolvedBy),
	})
	if err != nil {
		if isUniqueViolation(err) {
			existing, lookupErr := q.GetInputReceiptByKey(ctx, db.GetInputReceiptByKeyParams{
				RequestUUID: params.RequestUUID, IdempotencyKey: params.IdempotencyKey,
			})
			if lookupErr == nil {
				return replayInputReceipt(existing, params.RequestHash)
			}
			return domain.TenantInputResult{}, domain.ErrIdempotencyConflict
		}
		return domain.TenantInputResult{}, fmt.Errorf("resolve tenant wait: %w", err)
	}
	if rows == 0 {
		return domain.TenantInputResult{}, domain.ErrInputAlreadyResolved
	}
	if err := s.enqueuePolicyAudit(ctx, tx, params.TenantID, params.RequestUUID, params.PolicyAudit, ""); err != nil {
		return domain.TenantInputResult{}, err
	}
	if params.QueueOnly {
		if _, err := q.TouchRequestUpdatedAt(ctx, params.RequestUUID); err != nil {
			return domain.TenantInputResult{}, fmt.Errorf("touch request after wait resolution: %w", err)
		}
		resolvedRow, err := q.GetWait(ctx, waitRow.ID)
		if err != nil {
			return domain.TenantInputResult{}, fmt.Errorf("load resolved wait: %w", err)
		}
		if err := tx.Commit(ctx); err != nil {
			return domain.TenantInputResult{}, fmt.Errorf("commit tenant input resolution: %w", err)
		}
		return domain.TenantInputResult{Wait: waitFromDB(resolvedRow)}, nil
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
	if _, err := q.RejectWaitReceipt(ctx, db.RejectWaitReceiptParams{
		WaitID: id, RejectionStatus: int32(status), LastError: nullableText(message),
	}); err != nil {
		return false, fmt.Errorf("reject tenant input receipt for wait %s: %w", id, err)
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
	var micros int64
	if !params.QueueOnly {
		leaseValue, leaseErr := leaseMicros(params.Lease)
		if leaseErr != nil {
			return domain.MessageInputPrepareResult{}, leaseErr
		}
		micros = leaseValue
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
	row, err := q.GetInputReceiptByKey(ctx, db.GetInputReceiptByKeyParams{
		RequestUUID: params.RequestUUID, IdempotencyKey: params.IdempotencyKey,
	})
	if err == nil {
		if row.RequestHash != params.RequestHash {
			return domain.MessageInputPrepareResult{}, domain.ErrIdempotencyConflict
		}
		return domain.MessageInputPrepareResult{Replay: true, Receipt: inputReceiptFromDB(row)}, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return domain.MessageInputPrepareResult{}, fmt.Errorf("lookup tenant input receipt: %w", err)
	}
	switch request.Status {
	case "admitted", "queued":
	case "completed", "failed":
		return domain.MessageInputPrepareResult{}, domain.ErrInputRequestTerminal
	default:
		return domain.MessageInputPrepareResult{}, domain.ErrInputRequestNotAdmitted
	}
	id := params.ReceiptID
	if id == uuid.Nil {
		id = uuid.New()
	}
	if _, err := q.InsertInputReceipt(ctx, db.InsertInputReceiptParams{
		ID: id, TenantID: params.TenantID, AgentID: request.AgentID,
		RequestUUID: params.RequestUUID, IdempotencyKey: params.IdempotencyKey,
		RequestHash: params.RequestHash, Kind: "message", Payload: params.Payload, State: "queued",
	}); err != nil {
		if isUniqueViolation(err) {
			existing, lookupErr := q.GetInputReceiptByKey(ctx, db.GetInputReceiptByKeyParams{
				RequestUUID: params.RequestUUID, IdempotencyKey: params.IdempotencyKey,
			})
			if lookupErr == nil {
				if existing.RequestHash != params.RequestHash {
					return domain.MessageInputPrepareResult{}, domain.ErrIdempotencyConflict
				}
				return domain.MessageInputPrepareResult{Replay: true, Receipt: inputReceiptFromDB(existing)}, nil
			}
			return domain.MessageInputPrepareResult{}, domain.ErrIdempotencyConflict
		}
		return domain.MessageInputPrepareResult{}, fmt.Errorf("insert tenant input receipt: %w", err)
	}
	var claimed *db.InputReceipt
	if !params.QueueOnly && request.Status == "admitted" && request.ActorSubmissionID.Valid {
		claimRow, claimErr := q.ClaimMessageInputByID(ctx, id, params.Owner, micros)
		if claimErr == nil {
			claimed = &claimRow
		} else if !errors.Is(claimErr, pgx.ErrNoRows) {
			return domain.MessageInputPrepareResult{}, fmt.Errorf("claim message input receipt: %w", claimErr)
		}
	}
	if err := s.enqueuePolicyAudit(ctx, tx, params.TenantID, params.RequestUUID, params.PolicyAudit, ""); err != nil {
		return domain.MessageInputPrepareResult{}, err
	}
	if err := tx.Commit(ctx); err != nil {
		return domain.MessageInputPrepareResult{}, fmt.Errorf("commit message input receipt: %w", err)
	}
	if claimed != nil {
		receipt := inputReceiptFromDB(*claimed)
		return domain.MessageInputPrepareResult{
			Receipt: receipt,
			Claim:   &domain.MessageInputClaim{Receipt: receipt, ClaimGen: claimed.ClaimGen},
		}, nil
	}
	stored, err := s.queries.GetInputReceiptByID(ctx, id)
	if err != nil {
		return domain.MessageInputPrepareResult{}, fmt.Errorf("load queued message input receipt: %w", err)
	}
	return domain.MessageInputPrepareResult{Receipt: inputReceiptFromDB(stored)}, nil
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
		receipt := inputReceiptFromDB(row)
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
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return false, fmt.Errorf("begin retry message input transaction: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	q := s.queries.WithTx(tx)
	receipt, err := q.GetInputReceiptByID(ctx, id)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return false, nil
		}
		return false, fmt.Errorf("load message input receipt %s: %w", id, err)
	}
	request, err := q.GetRequestForWaitUpdate(ctx, receipt.RequestUUID)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return false, nil
		}
		return false, fmt.Errorf("lock request for message input %s: %w", id, err)
	}
	if request.Status == "completed" || request.Status == "failed" {
		rows, rejectErr := q.RejectMessageInput(ctx, db.RejectMessageInputParams{
			ID: id, ClaimGen: claimGen, RejectionStatus: 409,
			LastError: nullableText("message input cannot target a terminal submission"),
		})
		if rejectErr != nil {
			return false, fmt.Errorf("reject terminal message input %s: %w", id, rejectErr)
		}
		if err := tx.Commit(ctx); err != nil {
			return false, fmt.Errorf("commit terminal message input rejection %s: %w", id, err)
		}
		return rows == 1, nil
	}
	rows, err := q.RetryMessageInput(ctx, db.RetryMessageInputParams{
		ID: id, ClaimGen: claimGen,
		NextAttemptAt: pgtype.Timestamptz{Time: nextAttemptAt, Valid: true},
		LastError:     nullableText(truncateProtectedText(lastError, 1000)),
	})
	if err != nil {
		return false, fmt.Errorf("retry message input: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return false, fmt.Errorf("commit retry message input %s: %w", id, err)
	}
	return rows == 1, nil
}

// DeferMessageInput reschedules a claimed message input without incrementing
// delivery_attempts (used while the dedicated aggregate suspend fence settles).
func (s *Store) DeferMessageInput(ctx context.Context, id uuid.UUID, claimGen int64, nextAttemptAt time.Time, lastError string) (bool, error) {
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return false, fmt.Errorf("begin defer message input transaction: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	q := s.queries.WithTx(tx)
	receipt, err := q.GetInputReceiptByID(ctx, id)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return false, nil
		}
		return false, fmt.Errorf("load message input receipt %s: %w", id, err)
	}
	if _, err := q.GetRequestForWaitUpdate(ctx, receipt.RequestUUID); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return false, nil
		}
		return false, fmt.Errorf("lock request for message input %s: %w", id, err)
	}
	rows, err := q.DeferMessageInput(ctx, db.DeferMessageInputParams{
		ID: id, ClaimGen: claimGen,
		NextAttemptAt: pgtype.Timestamptz{Time: nextAttemptAt, Valid: true},
		LastError:     nullableText(truncateProtectedText(lastError, 1000)),
	})
	if err != nil {
		return false, fmt.Errorf("defer message input: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return false, fmt.Errorf("commit defer message input %s: %w", id, err)
	}
	return rows == 1, nil
}

// LookupSubmissionWaitForPolicy reads the target submission_input wait for
// policy input validation before calling a hook. It does not lock or mutate.
func (s *Store) LookupSubmissionWaitForPolicy(ctx context.Context, tenantID string, requestUUID uuid.UUID, pendingID, kind string, payload json.RawMessage) (domain.RequestWait, error) {
	row, err := s.queries.LookupSubmissionWaitByPending(ctx, db.GetSubmissionWaitByPendingParams{
		TenantID: tenantID, RequestUUID: requestUUID,
		PendingID: pgtype.Text{String: pendingID, Valid: true},
	})
	if err != nil {
		return domain.RequestWait{}, err
	}
	if row.Kind == "approval" {
		return domain.RequestWait{}, domain.ErrWaitTargetNotFound
	}
	if row.State == "open" {
		if err := validateTenantWaitInput(ctx, s.pool, row, kind, payload); err != nil {
			return domain.RequestWait{}, err
		}
	}
	return waitFromDB(row), nil
}

func validateTenantWaitInput(ctx context.Context, dbtx db.DBTX, wait db.VelaRequestWait, kind string, payload json.RawMessage) error {
	if err := domain.ValidateWaitInput(wait.Kind, kind, payload); err != nil {
		return err
	}
	if wait.Kind != "tool_approval" || kind != "approve" || !domain.InputPayloadOverridesArguments(payload) || !wait.CallID.Valid {
		return nil
	}
	var evaluated bool
	err := dbtx.QueryRow(ctx, `
SELECT EXISTS (
    SELECT 1 FROM vela.request_waits w JOIN vela.tool_call_evaluations e ON e.wait_id = w.id
    WHERE w.request_uuid = $1 AND w.submission_id = $2 AND w.call_id = $3 AND w.name = $4
      AND w.kind = 'approval' AND e.decision = 'allow'
)`, wait.RequestUUID, wait.SubmissionID, wait.CallID, wait.Name).Scan(&evaluated)
	if err != nil {
		return fmt.Errorf("check prior tool.call decision: %w", err)
	}
	if evaluated {
		return domain.ErrToolCallApprovalOverride
	}
	return nil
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
