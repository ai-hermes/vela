package api

import (
	"fmt"
	"net/http"
	"testing"

	"github.com/ai-hermes/vela/control-plane/internal/actor"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/google/uuid"
)

func TestRequestToolsSuspendedReadsSuspendSnapshot(t *testing.T) {
	for _, state := range []string{"suspending", "suspended"} {
		t.Run(state, func(t *testing.T) {
			request := dedicatedToolRequest("admitted")
			bindingID := request.BindingID
			store := snapshotToolStore(request, domain.ToolSnapshot{
				RequestID: request.ID, Kind: domain.ToolSnapshotSuspend,
				State: domain.ToolSnapshotStateOK, RecordCount: 1, Generation: 9, Truncated: true,
			}, []actor.ToolCallRecord{{CallID: "call-suspend", Status: "done"}})
			store.aggregate = domain.AggregateBinding{State: state, BindingID: &bindingID}
			runtime := &fakeToolRuntime{}
			server := newToolServer(t, store, fakeToolResolver{runtime: runtime}, nil, "")

			res := doToolRequest(t, server, request, "", bearerTenant)
			if res.StatusCode != http.StatusOK {
				t.Fatalf("status = %d", res.StatusCode)
			}
			body := readToolHistory(t, res)
			if body.Source != toolCursorSnapshot || !body.Truncated || len(body.Tools) != 1 {
				t.Fatalf("body = %#v", body)
			}
			if runtime.called {
				t.Fatal("suspend snapshot read must not wake the Actor")
			}
		})
	}
}

func TestRequestToolsSuspendedStaleSnapshotIsUnavailable(t *testing.T) {
	request := dedicatedToolRequest("admitted")
	bindingID := request.BindingID
	store := snapshotToolStore(request, domain.ToolSnapshot{
		RequestID: request.ID, Kind: domain.ToolSnapshotSuspend,
		State: domain.ToolSnapshotStateStale, Generation: 10,
	}, nil)
	store.aggregate = domain.AggregateBinding{State: "suspended", BindingID: &bindingID}
	runtime := &fakeToolRuntime{}
	server := newToolServer(t, store, fakeToolResolver{runtime: runtime}, nil, "")

	res := doToolRequest(t, server, request, "", bearerTenant)
	if res.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("status = %d, want 503", res.StatusCode)
	}
	if runtime.called {
		t.Fatal("stale snapshot read must not wake the Actor")
	}
}

func TestRequestToolsNonSuspendingAggregateIsUnavailable(t *testing.T) {
	request := dedicatedToolRequest("admitted")
	bindingID := request.BindingID
	store := snapshotToolStore(request, domain.ToolSnapshot{
		RequestID: request.ID, Kind: domain.ToolSnapshotSuspend,
		State: domain.ToolSnapshotStateOK, RecordCount: 1, Generation: 13,
	}, []actor.ToolCallRecord{{CallID: "call-old"}})
	store.aggregate = domain.AggregateBinding{State: "provisioning", BindingID: &bindingID}
	runtime := &fakeToolRuntime{}
	server := newToolServer(t, store, fakeToolResolver{runtime: runtime}, nil, "")

	res := doToolRequest(t, server, request, "", bearerTenant)
	if res.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("status = %d, want 503", res.StatusCode)
	}
	if runtime.called {
		t.Fatal("non-suspending aggregate must not reach the Actor")
	}
}

func TestRequestToolsHarvestPendingServesLive(t *testing.T) {
	request := dedicatedToolRequest("admitted")
	bindingID := request.BindingID
	store := snapshotToolStore(request, domain.ToolSnapshot{
		RequestID: request.ID, Kind: domain.ToolSnapshotSuspend,
		State: domain.ToolSnapshotStateOK, RecordCount: 1, Generation: 11,
	}, []actor.ToolCallRecord{{CallID: "call-suspend"}})
	store.harvestState = "pending"
	store.aggregate = domain.AggregateBinding{State: "active", BindingID: &bindingID}
	runtime := &fakeToolRuntime{page: actor.ToolCallPage{
		Tools: []actor.ToolCallRecord{{CallID: "call-live"}},
	}}
	server := newToolServer(t, store, fakeToolResolver{runtime: runtime}, nil, "")

	res := doToolRequest(t, server, request, "", bearerTenant)
	if res.StatusCode != http.StatusOK {
		t.Fatalf("status = %d", res.StatusCode)
	}
	body := readToolHistory(t, res)
	if body.Source != toolCursorLive || len(body.Tools) != 1 || body.Tools[0].CallID != "call-live" {
		t.Fatalf("body = %#v", body)
	}
	if !runtime.called {
		t.Fatal("harvest-pending request must be served live")
	}
}

func TestRequestToolsHarvestPendingSuspendedDoesNotServeLive(t *testing.T) {
	request := dedicatedToolRequest("admitted")
	bindingID := request.BindingID
	store := snapshotToolStore(request, domain.ToolSnapshot{
		RequestID: request.ID, Kind: domain.ToolSnapshotSuspend,
		State: domain.ToolSnapshotStateOK, RecordCount: 1, Generation: 11,
	}, []actor.ToolCallRecord{{CallID: "call-suspend"}})
	store.harvestState = "pending"
	store.aggregate = domain.AggregateBinding{State: "suspended", BindingID: &bindingID}
	runtime := &fakeToolRuntime{}
	server := newToolServer(t, store, fakeToolResolver{runtime: runtime}, nil, "")

	res := doToolRequest(t, server, request, "", bearerTenant)
	if res.StatusCode != http.StatusOK {
		t.Fatalf("status = %d", res.StatusCode)
	}
	if body := readToolHistory(t, res); body.Source != toolCursorSnapshot {
		t.Fatalf("body = %#v, want suspend snapshot", body)
	}
	if runtime.called || runtime.readyCalls != 0 || runtime.noWakeCalls != 0 {
		t.Fatal("suspended harvest-pending request reached the Actor")
	}
}

func TestRequestToolsActiveDedicatedServesLive(t *testing.T) {
	request := dedicatedToolRequest("admitted")
	bindingID := request.BindingID
	store := fakeToolStore{
		request: request, agent: domain.Agent{IsolationPolicy: "dedicated"},
		aggregate: domain.AggregateBinding{State: "active", BindingID: &bindingID},
	}
	runtime := &fakeToolRuntime{page: actor.ToolCallPage{
		Tools: []actor.ToolCallRecord{{CallID: "call-live"}},
	}}
	server := newToolServer(t, store, fakeToolResolver{runtime: runtime}, nil, "")

	res := doToolRequest(t, server, request, "", bearerTenant)
	if res.StatusCode != http.StatusOK {
		t.Fatalf("status = %d", res.StatusCode)
	}
	if !runtime.called {
		t.Fatal("active dedicated request must be served live")
	}
}

func TestRequestToolsActiveDedicatedRejectsInactiveBinding(t *testing.T) {
	request := dedicatedToolRequest("admitted")
	otherBinding := uuid.New()
	store := fakeToolStore{
		request: request, agent: domain.Agent{IsolationPolicy: "dedicated"},
		aggregate: domain.AggregateBinding{State: "active", BindingID: &otherBinding},
	}
	runtime := &fakeToolRuntime{}
	server := newToolServer(t, store, fakeToolResolver{runtime: runtime}, nil, "")

	res := doToolRequest(t, server, request, "", bearerTenant)
	if res.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("status = %d, want 503", res.StatusCode)
	}
	if runtime.called {
		t.Fatal("request pinned to an inactive binding must not reach the Actor")
	}
}

func TestRequestToolsSuspendRaceUsesSnapshotOrRejectsLiveCursor(t *testing.T) {
	for _, withCursor := range []bool{false, true} {
		t.Run(fmt.Sprintf("cursor_%v", withCursor), func(t *testing.T) {
			request := dedicatedToolRequest("admitted")
			bindingID := request.BindingID
			state := domain.AggregateBinding{State: "active", BindingID: &bindingID}
			store := snapshotToolStore(request, domain.ToolSnapshot{
				RequestID: request.ID, Kind: domain.ToolSnapshotSuspend,
				State: domain.ToolSnapshotStateOK, RecordCount: 1, Generation: 31,
			}, []actor.ToolCallRecord{{CallID: "call-after-race"}})
			store.aggregateView = &state
			store.touch = func() (bool, error) {
				state.State = "suspended"
				return false, nil
			}
			runtime := &fakeToolRuntime{}
			server := newToolServer(t, store, fakeToolResolver{runtime: runtime}, nil, "")
			query := ""
			wantStatus := http.StatusOK
			if withCursor {
				cursor := encodeCursorForTest(t, toolCursor{Source: toolCursorLive, Runtime: "old-live-page"})
				query = "?cursor=" + cursor
				wantStatus = http.StatusBadRequest
			}

			res := doToolRequest(t, server, request, query, bearerTenant)
			if res.StatusCode != wantStatus {
				t.Fatalf("status = %d, want %d", res.StatusCode, wantStatus)
			}
			if !withCursor {
				if body := readToolHistory(t, res); body.Source != toolCursorSnapshot {
					t.Fatalf("body = %#v, want snapshot after suspension", body)
				}
			}
			if runtime.called || runtime.readyCalls != 0 || runtime.noWakeCalls != 0 {
				t.Fatal("suspend race reached the Actor runtime")
			}
		})
	}
}

func TestRequestToolsRejectsCursorTransitions(t *testing.T) {
	request := dedicatedToolRequest("completed")
	store := snapshotToolStore(request, domain.ToolSnapshot{
		RequestID: request.ID, Kind: domain.ToolSnapshotFinal,
		State: domain.ToolSnapshotStateOK, RecordCount: 1, Generation: 12,
	}, []actor.ToolCallRecord{{CallID: "call-1"}})
	server := newToolServer(t, store, fakeToolResolver{runtime: &fakeToolRuntime{}}, nil, "")

	liveCursor := encodeCursorForTest(t, toolCursor{Source: toolCursorLive, Runtime: "runtime-page"})
	res := doToolRequest(t, server, request, "?cursor="+liveCursor, bearerTenant)
	if res.StatusCode != http.StatusBadRequest {
		t.Fatalf("live cursor on snapshot request status = %d, want 400", res.StatusCode)
	}
	oldSnapshot := encodeCursorForTest(t, toolCursor{Source: toolCursorSnapshot, Generation: 11, Next: 0})
	res = doToolRequest(t, server, request, "?cursor="+oldSnapshot, bearerTenant)
	if res.StatusCode != http.StatusBadRequest {
		t.Fatalf("old generation cursor status = %d, want 400", res.StatusCode)
	}
	res = doToolRequest(t, server, request, "?cursor=not-a-cursor", bearerTenant)
	if res.StatusCode != http.StatusBadRequest {
		t.Fatalf("malformed cursor status = %d, want 400", res.StatusCode)
	}
}

func TestRequestToolsRejectsSnapshotReplacedBeforeRecordRead(t *testing.T) {
	request := dedicatedToolRequest("suspended")
	store := snapshotToolStore(request, domain.ToolSnapshot{
		RequestID: request.ID, Kind: domain.ToolSnapshotSuspend,
		State: domain.ToolSnapshotStateOK, RecordCount: 1, Generation: 21,
	}, nil)
	bindingID := request.BindingID
	store.aggregate = domain.AggregateBinding{State: "suspended", BindingID: &bindingID}
	// Only records from a newer generation remain, as when a suspend snapshot
	// is replaced between the metadata read and the record query.
	store.recordsGeneration = 22
	server := newToolServer(t, store, fakeToolResolver{runtime: &fakeToolRuntime{}}, nil, "")

	res := doToolRequest(t, server, request, "", bearerTenant)
	if res.StatusCode != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400 when the generation has no records", res.StatusCode)
	}
}

func TestRequestToolsLiveRejectsSnapshotCursor(t *testing.T) {
	request := dispatchedToolRequest()
	snapshotCursor := encodeCursorForTest(t, toolCursor{Source: toolCursorSnapshot, Generation: 1, Next: 0})
	runtime := &fakeToolRuntime{}
	server := newToolServer(t, fakeToolStore{request: request}, fakeToolResolver{runtime: runtime}, nil, "")

	res := doToolRequest(t, server, request, "?cursor="+snapshotCursor, bearerTenant)
	if res.StatusCode != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400", res.StatusCode)
	}
	if runtime.called {
		t.Fatal("snapshot cursor on live request must not reach the Actor")
	}
}

func TestRequestToolsUndispatchedRejectsCursor(t *testing.T) {
	request := dispatchedToolRequest()
	request.ActorSubmissionID = nil
	cursor := encodeCursorForTest(t, toolCursor{Source: toolCursorLive, Runtime: "page"})
	server := newToolServer(t, fakeToolStore{request: request}, nil, nil, "")

	res := doToolRequest(t, server, request, "?cursor="+cursor, bearerTenant)
	if res.StatusCode != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400", res.StatusCode)
	}
}
