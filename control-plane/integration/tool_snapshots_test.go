//go:build integration

package integration

import (
	"encoding/json"
	"testing"

	"github.com/ai-hermes/vela/control-plane/internal/actor"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
)

func TestToolSnapshotStoreLifecycle(t *testing.T) {
	env := newPhase2Env(t, 0)
	agent := env.registerDedicated(t, "dedicated-tool-snapshots")
	request := env.createRequest(t, agent, "tool-snapshot-1", "agg-tool-snapshots")
	record := env.aggregateRecord(t, agent.Agent.ID, "agg-tool-snapshots")
	if record.ActiveBindingID == nil {
		t.Fatal("missing active binding")
	}
	bindingID := *record.ActiveBindingID
	submissionID := int64(77)
	env.exec(t, `UPDATE vela.agent_requests
		SET status = 'admitted', actor_submission_id = $2
		WHERE id = $1`, request.ID, submissionID)

	requests, err := env.db.ListAdmittedRequestsForBinding(env.ctx, bindingID)
	if err != nil {
		t.Fatal(err)
	}
	if len(requests) != 1 || requests[0].ID != request.ID || requests[0].ActorSubmissionID == nil ||
		*requests[0].ActorSubmissionID != submissionID {
		t.Fatalf("admitted requests = %#v", requests)
	}

	first := []actor.ToolCallRecord{
		{CallID: "call-1", Name: "read_file", Status: "done", Arguments: json.RawMessage(`{"path":"/tmp/a"}`)},
		{CallID: "call-2", Name: "write_file", Status: "done"},
	}
	replaced, err := env.db.ReplaceRequestToolSnapshot(env.ctx, request.ID,
		domain.ToolSnapshotSuspend, domain.ToolSnapshotStateOK, first, false)
	if err != nil || !replaced {
		t.Fatalf("replace suspend snapshot: replaced=%v err=%v", replaced, err)
	}
	snapshot, ok, err := env.db.GetRequestToolSnapshot(env.ctx, request.ID)
	if err != nil || !ok {
		t.Fatalf("get snapshot: ok=%v err=%v", ok, err)
	}
	if snapshot.Kind != domain.ToolSnapshotSuspend || snapshot.State != domain.ToolSnapshotStateOK ||
		snapshot.RecordCount != 2 || snapshot.Truncated || snapshot.Generation == 0 {
		t.Fatalf("snapshot = %#v", snapshot)
	}

	page, err := env.db.ListRequestToolCalls(env.ctx, request.ID, snapshot.Generation, 0, 1)
	if err != nil {
		t.Fatal(err)
	}
	if len(page) != 1 || page[0].CallID != "call-1" {
		t.Fatalf("first page = %#v", page)
	}
	all, err := env.db.ListRequestToolCalls(env.ctx, request.ID, snapshot.Generation, 0, 10)
	if err != nil {
		t.Fatal(err)
	}
	var arguments map[string]string
	if err := json.Unmarshal(all[0].Arguments, &arguments); err != nil {
		t.Fatal(err)
	}
	if len(all) != 2 || all[1].CallID != "call-2" || arguments["path"] != "/tmp/a" {
		t.Fatalf("all records = %#v", all)
	}

	second := []actor.ToolCallRecord{{CallID: "call-3", Name: "nested", Status: "done"}}
	replaced, err = env.db.ReplaceRequestToolSnapshot(env.ctx, request.ID,
		domain.ToolSnapshotSuspend, domain.ToolSnapshotStateOK, second, true)
	if err != nil || !replaced {
		t.Fatalf("replace suspend snapshot again: replaced=%v err=%v", replaced, err)
	}
	replacedSnapshot, _, err := env.db.GetRequestToolSnapshot(env.ctx, request.ID)
	if err != nil {
		t.Fatal(err)
	}
	if replacedSnapshot.Generation == snapshot.Generation || replacedSnapshot.RecordCount != 1 || !replacedSnapshot.Truncated {
		t.Fatalf("replaced snapshot = %#v, old generation %d", replacedSnapshot, snapshot.Generation)
	}
	oldRecords, err := env.db.ListRequestToolCalls(env.ctx, request.ID, snapshot.Generation, 0, 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(oldRecords) != 0 {
		t.Fatalf("records for replaced generation = %#v", oldRecords)
	}

	final := []actor.ToolCallRecord{{CallID: "call-final", Name: "final", Status: "done"}}
	replaced, err = env.db.ReplaceRequestToolSnapshot(env.ctx, request.ID,
		domain.ToolSnapshotFinal, domain.ToolSnapshotStateOK, final, false)
	if err != nil || !replaced {
		t.Fatalf("replace with final snapshot: replaced=%v err=%v", replaced, err)
	}
	finalSnapshot, _, err := env.db.GetRequestToolSnapshot(env.ctx, request.ID)
	if err != nil {
		t.Fatal(err)
	}
	if finalSnapshot.Kind != domain.ToolSnapshotFinal || finalSnapshot.RecordCount != 1 {
		t.Fatalf("final snapshot = %#v", finalSnapshot)
	}

	replaced, err = env.db.ReplaceRequestToolSnapshot(env.ctx, request.ID,
		domain.ToolSnapshotSuspend, domain.ToolSnapshotStateOK, second, false)
	if err != nil || replaced {
		t.Fatalf("suspend must not overwrite final: replaced=%v err=%v", replaced, err)
	}
	afterSuspend, _, err := env.db.GetRequestToolSnapshot(env.ctx, request.ID)
	if err != nil {
		t.Fatal(err)
	}
	if afterSuspend.Kind != domain.ToolSnapshotFinal || afterSuspend.Generation != finalSnapshot.Generation {
		t.Fatalf("final snapshot changed = %#v", afterSuspend)
	}

	replaced, err = env.db.MarkRequestToolSnapshotStale(env.ctx, request.ID)
	if err != nil || replaced {
		t.Fatalf("stale must not overwrite final: replaced=%v err=%v", replaced, err)
	}
}

func TestToolSnapshotStoreStaleAndCascade(t *testing.T) {
	env := newPhase2Env(t, 0)
	agent := env.registerDedicated(t, "dedicated-tool-snapshot-stale")
	request := env.createRequest(t, agent, "tool-snapshot-stale", "agg-tool-snapshot-stale")

	replaced, err := env.db.MarkRequestToolSnapshotStale(env.ctx, request.ID)
	if err != nil || !replaced {
		t.Fatalf("mark stale: replaced=%v err=%v", replaced, err)
	}
	snapshot, ok, err := env.db.GetRequestToolSnapshot(env.ctx, request.ID)
	if err != nil || !ok || snapshot.State != domain.ToolSnapshotStateStale || snapshot.RecordCount != 0 {
		t.Fatalf("stale snapshot ok=%v snapshot=%#v err=%v", ok, snapshot, err)
	}

	env.exec(t, `DELETE FROM vela.agent_requests WHERE id = $1`, request.ID)
	_, ok, err = env.db.GetRequestToolSnapshot(env.ctx, request.ID)
	if err != nil {
		t.Fatal(err)
	}
	if ok {
		t.Fatal("snapshot must cascade delete with its request")
	}
}

func TestToolSnapshotStoreRejectsInvalidRows(t *testing.T) {
	env := newPhase2Env(t, 0)
	agent := env.registerDedicated(t, "dedicated-tool-snapshot-invalid")
	request := env.createRequest(t, agent, "tool-snapshot-invalid", "agg-tool-snapshot-invalid")

	if _, err := env.db.ReplaceRequestToolSnapshot(env.ctx, request.ID,
		"unknown", domain.ToolSnapshotStateOK, nil, false); err == nil {
		t.Fatal("expected invalid kind error")
	}
	if _, err := env.db.ReplaceRequestToolSnapshot(env.ctx, request.ID,
		domain.ToolSnapshotSuspend, domain.ToolSnapshotStateStale,
		[]actor.ToolCallRecord{{CallID: "call-1"}}, false); err == nil {
		t.Fatal("expected stale-with-records error")
	}
	if _, err := env.db.ReplaceRequestToolSnapshot(env.ctx, request.ID,
		domain.ToolSnapshotSuspend, "unknown", nil, false); err == nil {
		t.Fatal("expected invalid state error")
	}
}
