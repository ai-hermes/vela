package actor

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"reflect"
	"strings"
	"testing"
)

const auditJournal = "eabc4e8b-7707-483a-8ca2-66d79869dfd4"
const otherAuditJournal = "f46bf75b-e53c-4a1a-95ba-76f537408f65"

func auditPageJSON(journalID, events, finalSeq, droppedSince, droppedCount string) string {
	return fmt.Sprintf(`{"journalId":%q,"events":[%s],"highWatermark":"3","finalSeq":%s,
		"writeFailures":"5","capacity":"3","retained":"2","droppedSinceSeq":%s,"droppedCount":%q}`,
		journalID, events, finalSeq, droppedSince, droppedCount)
}

func TestToolAuditPaginationAndAck(t *testing.T) {
	const event = `{"seq":"%d","callId":"call-%d","name":"read","endedAt":1700000000000,"status":"done","result":"success"}`
	client, _ := newToolCallClient(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer actor-secret-token" {
			t.Error("missing actor bearer token")
		}
		switch r.Method + " " + r.URL.RequestURI() {
		case "GET /submissions/41/tool-audit?after=0&limit=1":
			fmt.Fprint(w, auditPageJSON(auditJournal, fmt.Sprintf(event, 1, 1), "null", `"2"`, "1"))
		case "GET /submissions/41/tool-audit?after=2&limit=1":
			fmt.Fprint(w, auditPageJSON(auditJournal, fmt.Sprintf(event, 3, 3), `"3"`, "null", "0"))
		case "POST /submissions/41/tool-audit/ack":
			body, err := io.ReadAll(r.Body)
			prefix := `{"journalId":"` + auditJournal + `","through":`
			if err != nil || r.Header.Get("Content-Type") != "application/json" ||
				(string(body) != prefix+`"3"}` && string(body) != prefix+`"2"}`) {
				t.Errorf("unexpected ACK body %q or headers: %v", body, err)
			}
			fmt.Fprint(w, `{"ackedThrough":"3"}`)
		default:
			t.Errorf("unexpected actor request: %s %s", r.Method, r.URL)
			w.WriteHeader(http.StatusBadRequest)
		}
	})

	progress := ToolAuditProgress{MaxObservedWriteFailures: map[string]int64{}}
	ctx := context.Background()
	page, err := client.FetchToolAudit(ctx, 41, 0, 1)
	if err != nil || len(page.Events) != 1 || page.Events[0].Seq != 1 || page.Events[0].EndedAt == nil {
		t.Fatalf("first page = %+v, %v", page, err)
	}
	first := EvaluateToolAuditPage(progress, 0, page, err)
	if !first.AcceptPage || first.RegisterJournal != auditJournal || first.NextAfter != 2 ||
		first.GapReason != ToolAuditCapacityExhausted || first.ReachedFinal || first.FailureDelta != 5 {
		t.Fatalf("first decision = %+v", first)
	}
	progress.JournalID, progress.CommittedSeq = first.RegisterJournal, first.NextAfter
	progress.MaxObservedWriteFailures[first.FailureJournalID] = first.FailureMax
	page, err = client.FetchToolAudit(ctx, 41, progress.CommittedSeq, 1)
	if err != nil || len(page.Events) != 1 || page.Events[0].Seq != 3 {
		t.Fatalf("final page = %+v, %v", page, err)
	}
	last := EvaluateToolAuditPage(progress, progress.CommittedSeq, page, err)
	if !last.AcceptPage || !last.ReachedFinal || last.NextAfter != 3 || last.FailureDelta != 0 {
		t.Fatalf("final decision = %+v", last)
	}
	for _, through := range []int64{last.NextAfter, last.NextAfter, first.NextAfter} {
		if acked, err := client.AckToolAudit(ctx, 41, auditJournal, through); err != nil || acked != 3 {
			t.Fatalf("ack through %d = %d, %v", through, acked, err)
		}
	}
}

func TestToolAuditHTTPFailures(t *testing.T) {
	const base = `"journalId":"` + auditJournal + `"`
	watermark, failures := int64(2), int64(4)
	tests := []struct {
		name, body string
		status     int
		want       error
	}{
		{name: "unauthorized", status: 401, want: ErrToolAuditUnavailable},
		{name: "unknown submission", status: 404, want: ErrToolAuditNotFound},
		{name: "temporarily unreadable", status: 503, want: ErrToolAuditUnavailable},
		{name: "oversize", status: 200, body: strings.Repeat(" ", 512) + "{}", want: ErrResponseTooLarge},
		{name: "trailing json", status: 200, body: "{}{}", want: ErrToolAuditUnavailable},
		{name: "missing required fields", status: 200, body: "{}", want: ErrToolAuditUnavailable},
		{name: "nonadjacent gap", status: 200, body: auditPageJSON(auditJournal, "", "null", `"2"`, "1"), want: ErrToolAuditUnavailable},
		{name: "mismatch", status: 409, body: `{"error":"tool audit journal mismatch",` + base + `}`,
			want: &ToolAuditConflictError{Kind: ToolAuditJournalMismatch, JournalID: auditJournal}},
		{name: "ahead", status: 409, body: `{"error":"tool audit sequence exceeds high watermark",` + base + `,"highWatermark":"2"}`,
			want: &ToolAuditConflictError{Kind: ToolAuditBeyondWatermark, JournalID: auditJournal, HighWatermark: &watermark}},
		{name: "compacted", status: 409, body: `{"error":"tool audit cursor was compacted"}`,
			want: &ToolAuditConflictError{Kind: ToolAuditCursorCompacted}},
		{name: "permanent gap", status: 409, body: `{"error":"tool audit journal gap",` + base + `,"writeFailures":"4"}`,
			want: &ToolAuditConflictError{Kind: ToolAuditPermanentGap, JournalID: auditJournal, WriteFailures: &failures}},
		{name: "malformed conflict", status: 409, body: `{"error":"tool audit sequence exceeds high watermark",` + base + `,"highWatermark":2}`, want: ErrToolAuditUnavailable},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			client, _ := newToolCallClient(t, func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(test.status)
				fmt.Fprint(w, test.body)
			})
			client.maxResponseBytes = 512
			ctx := context.Background()
			var err error
			if test.name == "mismatch" {
				_, err = client.AckToolAudit(ctx, 41, auditJournal, 0)
			} else {
				_, err = client.FetchToolAudit(ctx, 41, 0, 1)
			}
			if !errors.Is(err, test.want) && !reflect.DeepEqual(err, test.want) {
				t.Fatalf("error = %#v, want %#v", err, test.want)
			}
		})
	}
}

func TestToolAuditProgress(t *testing.T) {
	watermark, failures := int64(3), int64(8)
	progress := ToolAuditProgress{JournalID: auditJournal, CommittedSeq: 3, MaxObservedWriteFailures: map[string]int64{auditJournal: 5}}
	page := ToolAuditPage{JournalID: auditJournal, HighWatermark: 3, WriteFailures: 4}
	if got := EvaluateToolAuditPage(progress, 3, page, nil); !got.AcceptPage || got.FailureMax != 5 || got.FailureDelta != 0 {
		t.Fatalf("same-store restart = %+v", got)
	}
	page.HighWatermark, page.WriteFailures = 2, 2
	if got := EvaluateToolAuditPage(progress, 1, page, nil); got.AcceptPage || !got.Retry || got.FailureDelta != 0 {
		t.Fatalf("out-of-order page = %+v", got)
	}
	page.JournalID, page.WriteFailures = otherAuditJournal, 8
	if got := EvaluateToolAuditPage(progress, 1, page, nil); got.AcceptPage || got.GapReason != ToolAuditSourceChanged ||
		got.NextAfter != 3 || got.FailureJournalID != otherAuditJournal || got.FailureDelta != 8 {
		t.Fatalf("replacement page = %+v", got)
	}
	progress.MaxObservedWriteFailures[otherAuditJournal] = 8
	conflict := &ToolAuditConflictError{Kind: ToolAuditPermanentGap, JournalID: otherAuditJournal, WriteFailures: &failures}
	if got := EvaluateToolAuditPage(progress, 3, ToolAuditPage{}, conflict); got.GapReason != ToolAuditSourceChanged || got.FailureDelta != 0 {
		t.Fatalf("repeated replacement conflict = %+v", got)
	}
	conflict.JournalID = auditJournal
	if got := EvaluateToolAuditPage(progress, 3, ToolAuditPage{}, conflict); got.GapReason != ToolAuditJournalGap || got.FailureDelta != 3 {
		t.Fatalf("permanent gap = %+v", got)
	}
	ahead := &ToolAuditConflictError{Kind: ToolAuditBeyondWatermark, JournalID: auditJournal, HighWatermark: &watermark}
	compacted := &ToolAuditConflictError{Kind: ToolAuditCursorCompacted}
	for _, err := range []error{ahead, compacted} {
		if got := EvaluateToolAuditPage(progress, 2, ToolAuditPage{}, err); got.AcceptPage || got.GapReason != "" || !got.Retry {
			t.Fatalf("stale response %v = %+v", err, got)
		}
	}
	watermark--
	for _, err := range []error{ErrToolAuditNotFound, ahead, compacted} {
		if got := EvaluateToolAuditPage(progress, 3, ToolAuditPage{}, err); got.AcceptPage || got.Retry || got.GapReason != ToolAuditJournalGap {
			t.Fatalf("irrecoverable response %v = %+v", err, got)
		}
	}
}
