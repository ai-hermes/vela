package worker

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"slices"
	"testing"

	"github.com/ai-hermes/vela/control-plane/internal/actor"
	"github.com/google/uuid"
)

const (
	auditJournal    = "4b64e851-39f9-4830-bf78-4f89259b940a"
	newAuditJournal = "34b8e851-ca01-44fd-88ec-60f52542ff2d"
)

type auditJournalReply struct {
	after int64
	page  actor.ToolAuditPage
	err   error
}

type auditIngestFixture struct {
	t              *testing.T
	source         ToolAuditSource
	cursor         ToolAuditCursor
	entries        []ToolAuditOutboxEntry
	replies        []auditJournalReply
	acks           []int64
	deltas         []int64
	outboxFailures int64
	commitErr      error
	ackErr         error
}

func newAuditIngestFixture(t *testing.T) (*auditIngestFixture, *ToolAuditIngestor) {
	t.Helper()
	f := &auditIngestFixture{t: t, source: ToolAuditSource{
		RequestID: uuid.New(), BindingID: uuid.New(), TenantID: "tenant", SubmissionID: 48,
	}}
	return f, &ToolAuditIngestor{Store: f, Runtime: f, Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
		WriteFailures: func(stage string, delta int64) {
			if stage == "control_outbox" {
				f.outboxFailures += delta
				return
			}
			if stage != "runtime_journal" || delta <= 0 || f.cursor.WriteFailuresTotal == 0 {
				t.Fatalf("metric before commit or with unexpected labels: %s %d", stage, delta)
			}
			f.deltas = append(f.deltas, delta)
		},
	}
}

func (f *auditIngestFixture) LoadToolAuditCursor(_ context.Context, source ToolAuditSource) (ToolAuditCursor, error) {
	if source != f.source {
		f.t.Fatalf("unexpected source: %+v", source)
	}
	return f.cursor, nil
}

func (f *auditIngestFixture) CommitToolAudit(_ context.Context, source ToolAuditSource, cursor ToolAuditCursor, entries []ToolAuditOutboxEntry) (bool, error) {
	if source != f.source {
		f.t.Fatalf("unexpected source: %+v", source)
	}
	if f.commitErr != nil || cursor.Revision != f.cursor.Revision {
		return false, f.commitErr
	}
	for _, entry := range entries {
		for _, previous := range f.entries {
			if previous.SourceID == entry.SourceID {
				f.t.Fatalf("re-enqueued audit entry %s", entry.SourceID)
			}
		}
		f.entries = append(f.entries, entry)
	}
	cursor.Revision++
	f.cursor = cursor
	return true, nil
}

func (f *auditIngestFixture) FetchToolAudit(_ context.Context, submissionID, after int64, limit int) (actor.ToolAuditPage, error) {
	if submissionID != f.source.SubmissionID || limit != 50 || len(f.replies) == 0 || after != f.replies[0].after {
		f.t.Fatalf("unexpected fetch: submission=%d after=%d limit=%d", submissionID, after, limit)
	}
	reply := f.replies[0]
	f.replies = f.replies[1:]
	return reply.page, reply.err
}

func (f *auditIngestFixture) AckToolAudit(_ context.Context, submissionID int64, journalID string, through int64) (int64, error) {
	if submissionID != f.source.SubmissionID || journalID != f.cursor.JournalID || through != f.cursor.CommittedSeq {
		f.t.Fatalf("ack before commit: submission=%d journal=%s through=%d cursor=%+v", submissionID, journalID, through, f.cursor)
	}
	f.acks = append(f.acks, through)
	return through, f.ackErr
}

func auditPage(journal string, high int64, seqs ...int64) actor.ToolAuditPage {
	page := actor.ToolAuditPage{JournalID: journal, HighWatermark: high, Capacity: 50, Retained: int64(len(seqs))}
	for _, seq := range seqs {
		page.Events = append(page.Events, actor.ToolAuditEvent{Seq: seq, CallID: "call", Name: "echo", Status: "done", Result: "success"})
	}
	return page
}

func (f *auditIngestFixture) ingest(ingestor *ToolAuditIngestor, pages int) {
	f.t.Helper()
	if err := ingestor.Ingest(context.Background(), f.source, pages); err != nil {
		f.t.Fatal(err)
	}
}

func (f *auditIngestFixture) attrs(index int) map[string]any {
	f.t.Helper()
	var attrs map[string]any
	if err := json.Unmarshal(f.entries[index].Event.Attrs, &attrs); err != nil {
		f.t.Fatal(err)
	}
	return attrs
}

func TestToolAuditIngestorDrainsThroughFinal(t *testing.T) {
	t.Parallel()
	f, ingestor := newAuditIngestFixture(t)
	first, final := auditPage(auditJournal, 3, 1), auditPage(auditJournal, 3, 2, 3)
	endedAt := int64(1001)
	first.Events[0].EndedAt, final.FinalSeq = &endedAt, &final.HighWatermark
	f.replies = []auditJournalReply{{0, first, nil}, {1, final, nil}}
	f.ingest(ingestor, 5)
	f.ingest(ingestor, 1)
	if !slices.Equal(f.acks, []int64{1, 3}) || len(f.entries) != 3 || !f.cursor.ReachedFinal ||
		f.cursor.CommittedSeq != 3 || f.cursor.AckedSeq != 3 || f.cursor.HasGap {
		t.Fatalf("acks=%v entries=%+v cursor=%+v", f.acks, f.entries, f.cursor)
	}
	entry := f.entries[0]
	wantKey := "tool-audit:" + f.source.RequestID.String() + ":" + f.source.BindingID.String() + ":" + auditJournal + ":1"
	if entry.SourceID != wantKey || *entry.Event.TenantID != f.source.TenantID || entry.Event.Event != "tool.settled" ||
		entry.Event.Actor != "runtime" || entry.Event.Result != "success" {
		t.Fatalf("unexpected outbox entry: %+v", entry)
	}
	attrs := f.attrs(0)
	if attrs["requestId"] != f.source.RequestID.String() || attrs["callId"] != "call" || attrs["name"] != "echo" ||
		attrs["status"] != "done" || attrs["occurredAt"] != "1970-01-01T00:00:01.001Z" || attrs["endedAt"] != attrs["occurredAt"] {
		t.Fatalf("unexpected settled attrs: %v", attrs)
	}
	if attrs := f.attrs(1); attrs["endedAt"] != nil || attrs["occurredAt"] != nil {
		t.Fatalf("expected unknown timestamps: %v", attrs)
	}
}

func TestToolAuditIngestorCommitFailureDoesNotAck(t *testing.T) {
	t.Parallel()
	f, ingestor := newAuditIngestFixture(t)
	page := auditPage(auditJournal, 1, 1)
	page.WriteFailures = 2
	f.replies = []auditJournalReply{{0, page, nil}, {0, page, nil}}
	f.commitErr = errors.New("transaction did not commit")
	if err := ingestor.Ingest(context.Background(), f.source, 5); !errors.Is(err, f.commitErr) {
		t.Fatalf("expected storage error, got %v", err)
	}
	if f.cursor.JournalID != "" || len(f.acks)+len(f.entries)+len(f.deltas) != 0 {
		t.Fatalf("failed transaction advanced collection: %+v", f)
	}
	if f.outboxFailures != 1 {
		t.Fatalf("outbox failures = %d, want 1", f.outboxFailures)
	}
	f.commitErr = nil
	f.ingest(ingestor, 1)
	if !slices.Equal(f.acks, []int64{1}) || len(f.entries) != 1 || !slices.Equal(f.deltas, []int64{2}) {
		t.Fatalf("retry did not commit once: %+v", f)
	}
}

func TestToolAuditIngestorRetriesLostFinalAck(t *testing.T) {
	t.Parallel()
	f, ingestor := newAuditIngestFixture(t)
	first, empty := auditPage(auditJournal, 1, 1), auditPage(auditJournal, 1)
	first.FinalSeq, empty.FinalSeq = &first.HighWatermark, &empty.HighWatermark
	f.replies = []auditJournalReply{{0, first, nil}, {1, empty, nil}}
	f.ackErr = errors.New("network response lost")
	f.ingest(ingestor, 5)
	if !f.cursor.ReachedFinal || f.cursor.CommittedSeq != 1 || f.cursor.AckedSeq != 0 || len(f.entries) != 1 {
		t.Fatalf("lost ACK discarded durable progress: %+v", f)
	}
	f.ackErr = nil
	f.ingest(ingestor, 5)
	f.ingest(ingestor, 1)
	if !slices.Equal(f.acks, []int64{1, 1}) || len(f.entries) != 1 || f.cursor.AckedSeq != 1 {
		t.Fatalf("lost ACK replay: %+v", f)
	}
}

func TestToolAuditIngestorClosesWhenAckReturnsNotFound(t *testing.T) {
	t.Parallel()
	f, ingestor := newAuditIngestFixture(t)
	f.replies = []auditJournalReply{{0, auditPage(auditJournal, 1, 1), nil}}
	f.ackErr = actor.ErrToolAuditNotFound
	f.ingest(ingestor, 1)
	f.ingest(ingestor, 1)
	if len(f.entries) != 2 || f.cursor.CloseReason != actor.ToolAuditJournalGap || f.cursor.CommittedSeq != 1 || f.cursor.AckedSeq != 0 {
		t.Fatalf("ACK conflict did not preserve the committed prefix: %+v", f)
	}
}

func TestToolAuditIngestorRecordsCapacityGapOnce(t *testing.T) {
	t.Parallel()
	f, ingestor := newAuditIngestFixture(t)
	first, final := auditPage(auditJournal, 3, 1), auditPage(auditJournal, 4, 4)
	start := int64(2)
	first.DroppedSinceSeq, first.DroppedCount, final.FinalSeq = &start, 2, &final.HighWatermark
	f.replies = []auditJournalReply{{0, first, nil}, {3, final, nil}}
	f.ackErr = errors.New("network response lost")
	f.ingest(ingestor, 1)
	f.ackErr = nil
	f.ingest(ingestor, 5)
	if !slices.Equal(f.acks, []int64{3, 4}) || len(f.entries) != 3 || !f.cursor.HasGap || !f.cursor.ReachedFinal {
		t.Fatalf("capacity gap did not advance prefix: %+v", f)
	}
	attrs := f.attrs(1)
	if f.entries[1].Event.Event != "tool.audit_gap" || attrs["reasonCode"] != "capacity_exhausted" ||
		attrs["lastImportedSeq"] != "1" || attrs["droppedSinceSeq"] != "2" || attrs["droppedCount"] != "2" {
		t.Fatalf("unexpected gap attrs: %v", attrs)
	}
}

func TestToolAuditIngestorClosesWithCommittedPrefix(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name   string
		page   actor.ToolAuditPage
		err    error
		reason actor.ToolAuditGapReason
	}{
		{"journal replaced", auditPage(newAuditJournal, 2, 2), nil, actor.ToolAuditSourceChanged},
		{"permanent gap", actor.ToolAuditPage{}, &actor.ToolAuditConflictError{Kind: actor.ToolAuditPermanentGap, JournalID: auditJournal}, actor.ToolAuditJournalGap},
		{"compacted cursor", actor.ToolAuditPage{}, &actor.ToolAuditConflictError{Kind: actor.ToolAuditCursorCompacted}, actor.ToolAuditJournalGap},
		{"submission disappeared", actor.ToolAuditPage{}, actor.ErrToolAuditNotFound, actor.ToolAuditJournalGap},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			f, ingestor := newAuditIngestFixture(t)
			f.replies = []auditJournalReply{{0, auditPage(auditJournal, 1, 1), nil}, {1, test.page, test.err}}
			f.ingest(ingestor, 1)
			f.ingest(ingestor, 5)
			f.ingest(ingestor, 1)
			if !slices.Equal(f.acks, []int64{1}) || len(f.entries) != 2 || f.cursor.JournalID != auditJournal ||
				f.cursor.CommittedSeq != 1 || f.cursor.LastImportedSeq != 1 || !f.cursor.HasGap || f.cursor.CloseReason != test.reason {
				t.Fatalf("closure did not preserve the committed prefix: %+v", f)
			}
			if attrs := f.attrs(1); f.entries[1].Event.Event != "tool.audit_gap" || attrs["reasonCode"] != string(test.reason) {
				t.Fatalf("unexpected terminal gap: %v", attrs)
			}
		})
	}
}

func TestToolAuditIngestorObservesOnlyPositiveFailureDeltasPerJournal(t *testing.T) {
	t.Parallel()
	f, ingestor := newAuditIngestFixture(t)
	for _, failures := range []int64{3, 3, 1, 5} {
		page := auditPage(auditJournal, 0)
		page.WriteFailures = failures
		f.replies = append(f.replies, auditJournalReply{page: page})
	}
	failures := int64(2)
	f.replies = append(f.replies, auditJournalReply{err: &actor.ToolAuditConflictError{
		Kind: actor.ToolAuditPermanentGap, JournalID: newAuditJournal, WriteFailures: &failures,
	}})
	for range len(f.replies) {
		f.ingest(ingestor, 1)
	}
	if !slices.Equal(f.deltas, []int64{3, 2, 2}) || f.cursor.WriteFailuresTotal != 7 ||
		f.cursor.MaxObservedWriteFailures[auditJournal] != 5 || f.cursor.MaxObservedWriteFailures[newAuditJournal] != 2 {
		t.Fatalf("unexpected failure counts: deltas=%v cursor=%+v", f.deltas, f.cursor)
	}
}
