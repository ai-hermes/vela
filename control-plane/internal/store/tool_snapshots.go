package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/ai-hermes/vela/control-plane/internal/actor"
	"github.com/ai-hermes/vela/control-plane/internal/db"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

// GetRequestToolSnapshot returns the current snapshot metadata for a request.
// The boolean is false when the request has no snapshot row.
func (s *Store) GetRequestToolSnapshot(ctx context.Context, requestID uuid.UUID) (domain.ToolSnapshot, bool, error) {
	row, err := s.queries.GetRequestToolSnapshot(ctx, requestID)
	if errors.Is(err, pgx.ErrNoRows) {
		return domain.ToolSnapshot{}, false, nil
	}
	if err != nil {
		return domain.ToolSnapshot{}, false, fmt.Errorf("get tool snapshot for request %s: %w", requestID, err)
	}
	return toolSnapshotFromDB(row), true, nil
}

// ListRequestToolCalls returns one page of a request's snapshot records in
// snapshot order. Records are stored verbatim and are not rewritten here.
func (s *Store) ListRequestToolCalls(ctx context.Context, requestID uuid.UUID, generation int64, after, limit int) ([]actor.ToolCallRecord, error) {
	if limit <= 0 {
		limit = 50
	}
	rows, err := s.queries.ListRequestToolCalls(ctx, db.ListRequestToolCallsParams{
		RequestID: requestID, Generation: generation, AfterOrd: int32(after), LimitCount: int32(limit),
	})
	if err != nil {
		return nil, fmt.Errorf("list tool calls for request %s: %w", requestID, err)
	}
	records := make([]actor.ToolCallRecord, 0, len(rows))
	for i, raw := range rows {
		var record actor.ToolCallRecord
		if err := json.Unmarshal(raw, &record); err != nil {
			return nil, fmt.Errorf("decode tool call %d for request %s: %w", after+i+1, requestID, err)
		}
		records = append(records, record)
	}
	return records, nil
}

// ReplaceRequestToolSnapshot atomically replaces the request's snapshot and
// its records. A suspend snapshot never over a final snapshot: the existing
// final row makes the insert conflict and the transaction becomes a no-op.
// A final snapshot replaces a suspend snapshot, and once present is never
// rewritten (request-harvest.md §3.4). The boolean reports whether a new
// snapshot row was written.
func (s *Store) ReplaceRequestToolSnapshot(ctx context.Context, requestID uuid.UUID, kind, state string, records []actor.ToolCallRecord, truncated bool) (bool, error) {
	return s.replaceToolSnapshot(ctx, requestID, kind, state, records, truncated, nil)
}

func (s *Store) PublishConfigSwitchToolSnapshot(ctx context.Context, l ConfigSwitchLease, requestID uuid.UUID, records []actor.ToolCallRecord, truncated bool) error {
	_, err := s.replaceToolSnapshot(ctx, requestID, domain.ToolSnapshotSuspend, domain.ToolSnapshotStateOK, records, truncated, &l)
	return err
}

type suspendSnapshotLeaseKey struct{}

func WithSuspendSnapshotLease(ctx context.Context, l domain.AggregateLease) context.Context {
	return context.WithValue(ctx, suspendSnapshotLeaseKey{}, l)
}

func (s *Store) replaceToolSnapshot(ctx context.Context, requestID uuid.UUID, kind, state string, records []actor.ToolCallRecord, truncated bool, lease *ConfigSwitchLease) (bool, error) {
	if kind != domain.ToolSnapshotSuspend && kind != domain.ToolSnapshotFinal {
		return false, fmt.Errorf("invalid tool snapshot kind %q", kind)
	}
	if state != domain.ToolSnapshotStateOK && state != domain.ToolSnapshotStateStale {
		return false, fmt.Errorf("invalid tool snapshot state %q", state)
	}
	if state == domain.ToolSnapshotStateStale && len(records) > 0 {
		return false, errors.New("a stale tool snapshot cannot carry records")
	}
	encoded := make([][]byte, len(records))
	for i, record := range records {
		raw, err := json.Marshal(record)
		if err != nil {
			return false, fmt.Errorf("encode tool call %d for request %s: %w", i, requestID, err)
		}
		encoded[i] = raw
	}

	replaced := false
	err := retryOnDeadlock(ctx, func() error {
		replaced = false
		tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
		if err != nil {
			return fmt.Errorf("begin replace tool snapshot transaction: %w", err)
		}
		defer func() { _ = tx.Rollback(ctx) }()
		if l, ok := ctx.Value(suspendSnapshotLeaseKey{}).(domain.AggregateLease); ok {
			if err := checkAggregateLease(ctx, tx, l, true); err != nil {
				return err
			}
		}
		if lease != nil {
			if err := s.lockConfigSnapshot(ctx, tx, *lease, requestID); err != nil {
				return err
			}
		}
		q := s.queries.WithTx(tx)
		// Serialize suspend and final replacements for one request. Without
		// this lock, a final insert can wait for a concurrent suspend insert
		// and then harmlessly do nothing, leaving the suspend row in place.
		if _, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock(hashtextextended($1, 0))",
			"tool-snapshot:"+requestID.String()); err != nil {
			return fmt.Errorf("lock tool snapshot for request %s: %w", requestID, err)
		}
		if _, err := q.DeleteSuspendToolSnapshot(ctx, requestID); err != nil {
			return fmt.Errorf("delete suspend tool snapshot for request %s: %w", requestID, err)
		}
		_, err = q.InsertRequestToolSnapshot(ctx, db.InsertRequestToolSnapshotParams{
			RequestID: requestID, Kind: kind, State: state,
			RecordCount: int32(len(records)), Truncated: truncated,
		})
		if errors.Is(err, pgx.ErrNoRows) {
			// A final snapshot already exists. Leave it untouched.
			return tx.Commit(ctx)
		}
		if err != nil {
			return fmt.Errorf("insert tool snapshot for request %s: %w", requestID, err)
		}
		for i, raw := range encoded {
			if err := q.InsertRequestToolCall(ctx, db.InsertRequestToolCallParams{
				RequestID: requestID, Ord: int32(i), Record: raw,
			}); err != nil {
				return fmt.Errorf("insert tool call %d for request %s: %w", i, requestID, err)
			}
		}
		replaced = true
		if err := tx.Commit(ctx); err != nil {
			return fmt.Errorf("commit replace tool snapshot for request %s: %w", requestID, err)
		}
		return nil
	})
	return replaced, err
}

// MarkRequestToolSnapshotStale records that a suspend capture failed. The
// stale row makes later reads answer 503 without waking the Actor. It never
// overwrites a final snapshot.
func (s *Store) MarkRequestToolSnapshotStale(ctx context.Context, requestID uuid.UUID) (bool, error) {
	return s.ReplaceRequestToolSnapshot(ctx, requestID,
		domain.ToolSnapshotSuspend, domain.ToolSnapshotStateStale, nil, false)
}

// ListAdmittedRequestsForBinding returns the admitted requests pinned to one
// binding. The suspend path captures a snapshot for each of them while the
// Actor is still awake.
func (s *Store) ListAdmittedRequestsForBinding(ctx context.Context, bindingID uuid.UUID) ([]domain.Request, error) {
	rows, err := s.queries.ListAdmittedRequestsForBinding(ctx, bindingID)
	if err != nil {
		return nil, fmt.Errorf("list admitted requests for binding %s: %w", bindingID, err)
	}
	requests := make([]domain.Request, 0, len(rows))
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
		requests = append(requests, request)
	}
	return requests, nil
}

// GetRequestHarvestState returns the internal harvest state of a request.
func (s *Store) GetRequestHarvestState(ctx context.Context, requestID uuid.UUID) (string, error) {
	state, err := s.queries.GetRequestHarvestState(ctx, requestID)
	if err != nil {
		return "", fmt.Errorf("get harvest state for request %s: %w", requestID, err)
	}
	if !state.Valid {
		return "", nil
	}
	return state.String, nil
}

func toolSnapshotFromDB(row db.GetRequestToolSnapshotRow) domain.ToolSnapshot {
	snapshot := domain.ToolSnapshot{
		RequestID: row.RequestID, Kind: row.Kind, State: row.State,
		RecordCount: int(row.RecordCount), Truncated: row.Truncated,
	}
	if row.CapturedAt.Valid {
		snapshot.CapturedAt = row.CapturedAt.Time
	}
	if row.Generation.Valid {
		snapshot.Generation = row.Generation.Int64
	}
	if row.SuspendClaimedAt.Valid {
		claimedAt := row.SuspendClaimedAt.Time
		snapshot.SuspendClaimedAt = &claimedAt
	}
	return snapshot
}
