package api

import (
	"net/http"
	"testing"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/actor"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
)

func TestRequestToolsRejectsSuspendSnapshotFromEarlierClaim(t *testing.T) {
	request := dedicatedToolRequest("admitted")
	bindingID := request.BindingID
	claimedAt := time.Now()
	store := snapshotToolStore(request, domain.ToolSnapshot{
		RequestID: request.ID, Kind: domain.ToolSnapshotSuspend,
		State: domain.ToolSnapshotStateOK, RecordCount: 1, Generation: 41,
		CapturedAt: claimedAt.Add(-time.Hour), SuspendClaimedAt: &claimedAt,
	}, []actor.ToolCallRecord{{CallID: "call-first-cycle"}})
	// The earlier aggregate-state read need not observe the new claim. The
	// atomic snapshot read carries the claim freshness fence.
	store.aggregate = domain.AggregateBinding{State: "suspended", BindingID: &bindingID}
	runtime := &fakeToolRuntime{}
	server := newToolServer(t, store, fakeToolResolver{runtime: runtime}, nil, "")
	cursor := encodeCursorForTest(t, toolCursor{Source: toolCursorSnapshot, Generation: 41})

	for _, test := range []struct {
		name   string
		cursor string
		want   int
	}{
		{name: "fresh_read", want: http.StatusServiceUnavailable},
		{name: "old_cycle_cursor", cursor: cursor, want: http.StatusBadRequest},
	} {
		t.Run(test.name, func(t *testing.T) {
			res := doToolRequest(t, server, request, "?cursor="+test.cursor, bearerTenant)
			if res.StatusCode != test.want {
				t.Fatalf("status = %d, want %d", res.StatusCode, test.want)
			}
		})
	}
	if runtime.called {
		t.Fatal("stale suspend snapshot reached the Actor runtime")
	}
}

func TestRequestToolsCurrentSuspendCyclePaginates(t *testing.T) {
	request := dedicatedToolRequest("admitted")
	bindingID := request.BindingID
	claimedAt := time.Now()
	store := snapshotToolStore(request, domain.ToolSnapshot{
		RequestID: request.ID, Kind: domain.ToolSnapshotSuspend,
		State: domain.ToolSnapshotStateOK, RecordCount: 2, Generation: 42,
		CapturedAt: claimedAt.Add(time.Second), SuspendClaimedAt: &claimedAt,
	}, []actor.ToolCallRecord{{CallID: "call-second-1"}, {CallID: "call-second-2"}})
	store.aggregate = domain.AggregateBinding{State: "suspended", BindingID: &bindingID}
	runtime := &fakeToolRuntime{}
	server := newToolServer(t, store, fakeToolResolver{runtime: runtime}, nil, "")

	res := doToolRequest(t, server, request, "?limit=1", bearerTenant)
	if res.StatusCode != http.StatusOK {
		t.Fatalf("first page status = %d", res.StatusCode)
	}
	page := readToolHistory(t, res)
	if len(page.Tools) != 1 || page.Tools[0].CallID != "call-second-1" || page.NextCursor == nil {
		t.Fatalf("first page = %#v", page)
	}
	res = doToolRequest(t, server, request, "?limit=1&cursor="+*page.NextCursor, bearerTenant)
	if res.StatusCode != http.StatusOK {
		t.Fatalf("second page status = %d", res.StatusCode)
	}
	if page = readToolHistory(t, res); len(page.Tools) != 1 || page.Tools[0].CallID != "call-second-2" || page.NextCursor != nil {
		t.Fatalf("second page = %#v", page)
	}
	for _, test := range []struct {
		name   string
		cursor toolCursor
	}{
		{"old_generation", toolCursor{Source: toolCursorSnapshot, Generation: 41}},
		{"past_end", toolCursor{Source: toolCursorSnapshot, Generation: 42, Next: 3}},
	} {
		t.Run(test.name, func(t *testing.T) {
			cursor := encodeCursorForTest(t, test.cursor)
			res := doToolRequest(t, server, request, "?cursor="+cursor, bearerTenant)
			if res.StatusCode != http.StatusBadRequest {
				t.Fatalf("status = %d, want 400", res.StatusCode)
			}
		})
	}
	if runtime.called {
		t.Fatal("current suspend snapshot reached the Actor runtime")
	}
}

func TestRequestToolsFinalSnapshotIgnoresLaterSuspendClaim(t *testing.T) {
	request := dedicatedToolRequest("completed")
	claimedAt := time.Now()
	store := snapshotToolStore(request, domain.ToolSnapshot{
		RequestID: request.ID, Kind: domain.ToolSnapshotFinal,
		State: domain.ToolSnapshotStateOK, RecordCount: 1, Generation: 43,
		CapturedAt: claimedAt.Add(-time.Hour), SuspendClaimedAt: &claimedAt,
	}, []actor.ToolCallRecord{{CallID: "call-final"}})
	runtime := &fakeToolRuntime{}
	server := newToolServer(t, store, fakeToolResolver{runtime: runtime}, nil, "")

	res := doToolRequest(t, server, request, "", bearerTenant)
	if res.StatusCode != http.StatusOK {
		t.Fatalf("final snapshot status = %d, want 200", res.StatusCode)
	}
	if page := readToolHistory(t, res); len(page.Tools) != 1 || page.Tools[0].CallID != "call-final" {
		t.Fatalf("final page = %#v", page)
	}
	if runtime.called {
		t.Fatal("final snapshot reached the Actor runtime")
	}
}

func TestRequestToolsSuspendCursorRejectsStaleOrMissingReplacement(t *testing.T) {
	request := dedicatedToolRequest("admitted")
	bindingID := request.BindingID
	for _, test := range []struct {
		name     string
		snapshot domain.ToolSnapshot
		exists   bool
	}{
		{
			name: "stale_marker",
			snapshot: domain.ToolSnapshot{
				RequestID: request.ID, Kind: domain.ToolSnapshotSuspend,
				State: domain.ToolSnapshotStateStale, Generation: 44,
			},
			exists: true,
		},
		{name: "missing", exists: false},
	} {
		t.Run(test.name, func(t *testing.T) {
			store := snapshotToolStore(request, test.snapshot, nil)
			store.snapshotExists = test.exists
			store.aggregate = domain.AggregateBinding{State: "suspended", BindingID: &bindingID}
			runtime := &fakeToolRuntime{}
			server := newToolServer(t, store, fakeToolResolver{runtime: runtime}, nil, "")
			cursor := encodeCursorForTest(t, toolCursor{Source: toolCursorSnapshot, Generation: 43})
			res := doToolRequest(t, server, request, "?cursor="+cursor, bearerTenant)
			if res.StatusCode != http.StatusBadRequest {
				t.Fatalf("status = %d, want 400", res.StatusCode)
			}
			if runtime.called {
				t.Fatal("invalidated suspend cursor reached the Actor runtime")
			}
		})
	}
}
