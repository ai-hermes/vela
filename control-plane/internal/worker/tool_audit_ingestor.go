package worker

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"strconv"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/actor"
	"github.com/ai-hermes/vela/control-plane/internal/store"
)

type ToolAuditSource = store.ToolAuditSource
type ToolAuditCursor = store.ToolAuditCursor
type ToolAuditOutboxEntry = store.ToolAuditOutboxEntry

type ToolAuditStore interface {
	// LoadToolAuditCursor returns a zero cursor for a previously unseen source.
	LoadToolAuditCursor(context.Context, ToolAuditSource) (ToolAuditCursor, error)
	// CommitToolAudit atomically checks cursor.Revision, enqueues entries by SourceID,
	// and saves the cursor with its revision incremented. A stale revision returns false
	// with no writes. True with nil error means the transaction has committed durably.
	CommitToolAudit(context.Context, ToolAuditSource, ToolAuditCursor, []ToolAuditOutboxEntry) (bool, error)
}

// ToolAuditRuntime is provided by the client of an awake, identity-verified Actor.
type ToolAuditRuntime interface {
	FetchToolAudit(ctx context.Context, submissionID, after int64, limit int) (actor.ToolAuditPage, error)
	AckToolAudit(ctx context.Context, submissionID int64, journalID string, through int64) (int64, error)
}

var _ ToolAuditRuntime = (*actor.Client)(nil)

type ToolAuditIngestor struct {
	Store         ToolAuditStore
	Runtime       ToolAuditRuntime
	Logger        *slog.Logger
	WriteFailures func(stage string, delta int64)
}

func (i *ToolAuditIngestor) closeUnsupported(ctx context.Context, source ToolAuditSource) error {
	cursor, err := i.Store.LoadToolAuditCursor(ctx, source)
	if err != nil || cursor.CloseReason != "" || cursor.JournalID != "" {
		return err
	}
	_, err = i.commitPage(ctx, source, &cursor, actor.ToolAuditPage{}, actor.ToolAuditDecision{GapReason: "unsupported"})
	return err
}

// Ingest processes up to maxPages GET attempts. A later call retries any pending
// ACK using the committed prefix, including an ACK for a final page.
func (i *ToolAuditIngestor) Ingest(ctx context.Context, source ToolAuditSource, maxPages int) error {
	for attempt := range maxPages {
		if err := ctx.Err(); err != nil {
			return err
		}
		cursor, err := i.Store.LoadToolAuditCursor(ctx, source)
		if err != nil {
			return fmt.Errorf("load tool audit cursor: %w", err)
		}
		if cursor.CloseReason != "" || (cursor.ReachedFinal && cursor.AckedSeq == cursor.CommittedSeq) {
			return nil
		}

		after := cursor.CommittedSeq
		page, fetchErr := i.Runtime.FetchToolAudit(ctx, source.SubmissionID, after, 50)
		decision := actor.EvaluateToolAuditPage(cursor.ToolAuditProgress, after, page, fetchErr)
		if decision.Retry {
			var conflict *actor.ToolAuditConflictError
			if errors.As(fetchErr, &conflict) && attempt+1 < maxPages {
				continue
			}
			return fmt.Errorf("fetch tool audit page: %w", fetchErr)
		}
		committed, err := i.commitPage(ctx, source, &cursor, page, decision)
		if err != nil {
			return err
		}
		if !committed {
			continue
		}
		if cursor.CloseReason != "" {
			return nil
		}
		cursor.Revision++
		if cursor.AckedSeq < cursor.CommittedSeq {
			stop, err := i.ack(ctx, source, cursor)
			if err != nil || stop {
				return err
			}
		}
		if cursor.CommittedSeq == page.HighWatermark {
			return nil
		}
		if cursor.CommittedSeq == after {
			return errors.New("tool audit page made no progress below its high watermark")
		}
	}
	return nil
}

// ack returns stop=true when collection should yield or the source has closed.
func (i *ToolAuditIngestor) ack(ctx context.Context, source ToolAuditSource, cursor ToolAuditCursor) (stop bool, err error) {
	through := cursor.CommittedSeq
	_, ackErr := i.Runtime.AckToolAudit(ctx, source.SubmissionID, cursor.JournalID, through)
	if ackErr == nil {
		cursor.AckedSeq = through
		_, err := i.commit(ctx, source, cursor, nil)
		return false, err
	}
	decision := actor.EvaluateToolAuditPage(cursor.ToolAuditProgress, through, actor.ToolAuditPage{}, ackErr)
	if decision.GapReason != "" {
		return i.commitPage(ctx, source, &cursor, actor.ToolAuditPage{}, decision)
	}
	cmp.Or(i.Logger, slog.Default()).WarnContext(ctx, "tool audit acknowledgement will retry",
		"request_id", source.RequestID, "binding_id", source.BindingID, "through", through)
	return true, ctx.Err()
}

func (i *ToolAuditIngestor) commitPage(ctx context.Context, source ToolAuditSource, cursor *ToolAuditCursor,
	page actor.ToolAuditPage, decision actor.ToolAuditDecision,
) (bool, error) {
	var entries []ToolAuditOutboxEntry
	if decision.AcceptPage {
		cursor.JournalID = cmp.Or(cursor.JournalID, decision.RegisterJournal)
		cursor.CommittedSeq = decision.NextAfter
		cursor.ReachedFinal = cursor.ReachedFinal || decision.ReachedFinal
		for _, event := range page.Events {
			switch event.Name {
			case "read", "write", "edit", "bash", "codemode", "tool_search", "echo":
			default:
				return false, errors.New("unexpected tool name in audit journal")
			}
			var endedAt *time.Time
			if event.EndedAt != nil {
				timestamp := time.UnixMilli(*event.EndedAt).UTC()
				endedAt = &timestamp
			}
			entry, err := toolAuditEntry(source, cursor.JournalID, strconv.FormatInt(event.Seq, 10),
				"tool.settled", event.Result, "runtime", map[string]any{
					"callId": event.CallID, "name": event.Name, "status": event.Status,
					"endedAt": endedAt, "occurredAt": endedAt,
				})
			if err != nil {
				return false, err
			}
			entries = append(entries, entry)
			cursor.LastImportedSeq = event.Seq
		}
	}
	if reason := decision.GapReason; reason != "" {
		cursor.HasGap = true
		key := "close:" + strconv.FormatInt(cursor.CommittedSeq, 10)
		attrs := map[string]any{
			"reasonCode": reason, "occurredAt": time.Now().UTC(),
			"lastImportedSeq": strconv.FormatInt(cursor.LastImportedSeq, 10),
		}
		if reason == actor.ToolAuditCapacityExhausted {
			key = strconv.FormatInt(*page.DroppedSinceSeq, 10)
			attrs["droppedSinceSeq"] = key
			attrs["droppedCount"] = strconv.FormatInt(page.DroppedCount, 10)
		} else {
			cursor.CloseReason = reason
		}
		entry, err := toolAuditEntry(source, cmp.Or(cursor.JournalID, decision.FailureJournalID), key,
			"tool.audit_gap", "failure", "system", attrs)
		if err != nil {
			return false, err
		}
		entries = append(entries, entry)
	}
	if decision.FailureDelta > 0 {
		maxima := make(map[string]int64, len(cursor.MaxObservedWriteFailures)+1)
		maps.Copy(maxima, cursor.MaxObservedWriteFailures)
		maxima[decision.FailureJournalID] = decision.FailureMax
		cursor.MaxObservedWriteFailures = maxima
		cursor.WriteFailuresTotal += uint64(decision.FailureDelta)
	}
	committed, err := i.commit(ctx, source, *cursor, entries)
	if err != nil || !committed {
		return committed, err
	}
	if decision.FailureDelta > 0 && i.WriteFailures != nil {
		i.WriteFailures("runtime_journal", decision.FailureDelta)
	}
	if decision.GapReason != "" {
		cmp.Or(i.Logger, slog.Default()).WarnContext(ctx, "tool audit gap recorded",
			"request_id", source.RequestID, "binding_id", source.BindingID, "reason", decision.GapReason)
	}
	return true, nil
}

func (i *ToolAuditIngestor) commit(ctx context.Context, source ToolAuditSource, cursor ToolAuditCursor, entries []ToolAuditOutboxEntry) (bool, error) {
	committed, err := i.Store.CommitToolAudit(ctx, source, cursor, entries)
	if err != nil {
		if i.WriteFailures != nil && len(entries) > 0 && ctx.Err() == nil {
			i.WriteFailures("control_outbox", 1)
		}
		return false, fmt.Errorf("commit tool audit cursor and outbox: %w", err)
	}
	return committed, nil
}

func toolAuditEntry(source ToolAuditSource, journalID, position, event, result, actorKind string, attrs map[string]any) (ToolAuditOutboxEntry, error) {
	attrs["requestId"] = source.RequestID.String()
	raw, err := json.Marshal(attrs)
	if err != nil {
		return ToolAuditOutboxEntry{}, fmt.Errorf("encode tool audit evidence: %w", err)
	}
	return ToolAuditOutboxEntry{
		SourceID: fmt.Sprintf("tool-audit:%s:%s:%s:%s", source.RequestID, source.BindingID, journalID, position),
		Event:    store.AuditEvent{TenantID: &source.TenantID, Event: event, Result: result, Actor: actorKind, Attrs: raw},
	}, nil
}
