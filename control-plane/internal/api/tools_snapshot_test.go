package api

import (
	"encoding/json"
	"net/http"
	"testing"

	"github.com/ai-hermes/vela/control-plane/internal/actor"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/google/uuid"
)

type toolHistoryBody struct {
	Tools      []actor.ToolCallRecord `json:"tools"`
	NextCursor *string                `json:"nextCursor"`
	Source     string                 `json:"source"`
	Truncated  bool                   `json:"truncated"`
}

func dedicatedToolRequest(status string) domain.Request {
	request := dispatchedToolRequest()
	request.Status = status
	request.AgentID = uuid.New()
	request.BindingID = uuid.New()
	request.AggregateID = "default"
	return request
}

func snapshotToolStore(request domain.Request, snapshot domain.ToolSnapshot, records []actor.ToolCallRecord) fakeToolStore {
	return fakeToolStore{
		request: request, agent: domain.Agent{IsolationPolicy: "dedicated"},
		snapshot: snapshot, snapshotExists: true, toolCalls: records,
	}
}

func readToolHistory(t *testing.T, res *http.Response) toolHistoryBody {
	t.Helper()
	var body toolHistoryBody
	if err := json.NewDecoder(res.Body).Decode(&body); err != nil {
		t.Fatal(err)
	}
	return body
}

func TestRequestToolsTerminalReadsFinalSnapshot(t *testing.T) {
	request := dedicatedToolRequest("completed")
	snapshot := domain.ToolSnapshot{
		RequestID: request.ID, Kind: domain.ToolSnapshotFinal,
		State: domain.ToolSnapshotStateOK, RecordCount: 2, Generation: 7,
	}
	records := []actor.ToolCallRecord{
		{CallID: "call-1", Name: "read_file", Status: "done"},
		{CallID: "call-2", Name: "write_file", Status: "done"},
	}
	store := snapshotToolStore(request, snapshot, records)
	runtime := &fakeToolRuntime{}
	server := newToolServer(t, store, fakeToolResolver{runtime: runtime}, nil, "")

	res := doToolRequest(t, server, request, "?limit=1", bearerTenant)
	if res.StatusCode != http.StatusOK {
		t.Fatalf("status = %d", res.StatusCode)
	}
	first := readToolHistory(t, res)
	if first.Source != toolCursorSnapshot || first.Truncated || len(first.Tools) != 1 || first.Tools[0].CallID != "call-1" {
		t.Fatalf("first page = %#v", first)
	}
	if first.NextCursor == nil {
		t.Fatal("first page nextCursor = nil, want second page")
	}
	cursor, err := decodeToolCursor(*first.NextCursor)
	if err != nil {
		t.Fatal(err)
	}
	if cursor.Source != toolCursorSnapshot || cursor.Generation != 7 || cursor.Next != 1 {
		t.Fatalf("cursor = %#v", cursor)
	}

	res = doToolRequest(t, server, request, "?limit=1&cursor="+encodeCursorForTest(t, cursor), bearerTenant)
	if res.StatusCode != http.StatusOK {
		t.Fatalf("second page status = %d", res.StatusCode)
	}
	second := readToolHistory(t, res)
	if len(second.Tools) != 1 || second.Tools[0].CallID != "call-2" || second.NextCursor != nil {
		t.Fatalf("second page = %#v", second)
	}
	if runtime.called {
		t.Fatal("terminal snapshot read must not call the Actor")
	}
}

func encodeCursorForTest(t *testing.T, cursor toolCursor) string {
	t.Helper()
	encoded, err := encodeToolCursor(cursor)
	if err != nil {
		t.Fatal(err)
	}
	return encoded
}

func TestRequestToolsTerminalWithoutFinalSnapshotIsUnavailable(t *testing.T) {
	request := dedicatedToolRequest("failed")
	cases := []struct {
		name     string
		snapshot domain.ToolSnapshot
	}{
		{"no_snapshot", domain.ToolSnapshot{}},
		{"suspend_only", domain.ToolSnapshot{
			RequestID: request.ID, Kind: domain.ToolSnapshotSuspend,
			State: domain.ToolSnapshotStateOK, RecordCount: 1, Generation: 3,
		}},
		{"stale_final", domain.ToolSnapshot{
			RequestID: request.ID, Kind: domain.ToolSnapshotFinal,
			State: domain.ToolSnapshotStateStale, Generation: 4,
		}},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			store := snapshotToolStore(request, test.snapshot, nil)
			store.snapshotExists = test.snapshot.Kind != ""
			runtime := &fakeToolRuntime{}
			server := newToolServer(t, store, fakeToolResolver{runtime: runtime}, nil, "")
			res := doToolRequest(t, server, request, "", bearerTenant)
			if res.StatusCode != http.StatusServiceUnavailable {
				t.Fatalf("status = %d, want 503", res.StatusCode)
			}
			if runtime.called {
				t.Fatal("historical terminal request must not wake the Actor")
			}
		})
	}
}
