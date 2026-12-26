//go:build integration

package integration

import (
	"net/url"
	"slices"
	"testing"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/actor"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/google/uuid"
)

func TestSuspendCapturesToolSnapshotsBeforePrepareSleep(t *testing.T) {
	env := newPhase2Env(t, 0)
	agent := env.registerDedicated(t, "dedicated-suspend-snapshot")
	request := env.createRequest(t, agent, "suspend-snapshot", "agg-suspend-snapshot")
	finalRequestID := uuid.New()
	submissionID := int64(91)
	env.exec(t, `UPDATE vela.agent_requests
		SET status = 'admitted', actor_submission_id = $2, runtime_state = 'interrupted'
		WHERE id = $1`, request.ID, submissionID)
	finalSubmissionID := int64(92)
	env.exec(t, `INSERT INTO vela.agent_requests
		(id, tenant_id, harness_id, request_id, prompt, prompt_hash, status,
		 agent_id, binding_id, aggregate_id, actor_submission_id, runtime_state)
		SELECT $1, 'integration', harness_id, 'suspend-snapshot-final', 'p', 'h', 'admitted',
			agent_id, binding_id, aggregate_id, $2, 'interrupted'
		FROM vela.agent_requests WHERE id = $3`, finalRequestID, finalSubmissionID, request.ID)
	env.actorStub.setToolPage(submissionID, actor.ToolCallPage{
		Tools: []actor.ToolCallRecord{
			{CallID: "call-suspend-1", Name: "read_file", Status: "done"},
			{CallID: "call-suspend-2", Name: "read_file", Status: "done"},
		},
	})
	env.actorStub.setToolPage(finalSubmissionID, actor.ToolCallPage{
		Tools: []actor.ToolCallRecord{{CallID: "call-final", Name: "read_file", Status: "done"}},
	})
	env.ageAggregate(t, agent.Agent.ID, "agg-suspend-snapshot", 20*time.Minute)

	maintainer := env.maintainer(10 * time.Minute)
	count, err := maintainer.SuspendIdle(env.ctx, 10)
	if err != nil || count != 1 {
		t.Fatalf("suspend count=%d err=%v", count, err)
	}
	snapshot, ok, err := env.db.GetRequestToolSnapshot(env.ctx, request.ID)
	if err != nil || !ok {
		t.Fatalf("get suspend snapshot: ok=%v err=%v", ok, err)
	}
	if snapshot.Kind != domain.ToolSnapshotSuspend || snapshot.State != domain.ToolSnapshotStateOK ||
		snapshot.RecordCount != 2 || snapshot.SuspendClaimedAt == nil ||
		snapshot.CapturedAt.Before(*snapshot.SuspendClaimedAt) {
		t.Fatalf("suspend snapshot = %#v", snapshot)
	}
	events := env.actorStub.eventLog()
	toolsIndex, prepareIndex := -1, -1
	for i, event := range events {
		switch event {
		case "tools":
			if toolsIndex < 0 {
				toolsIndex = i
			}
		case "prepare-sleep":
			if prepareIndex < 0 {
				prepareIndex = i
			}
		}
	}
	if toolsIndex < 0 || prepareIndex < 0 || toolsIndex > prepareIndex {
		t.Fatalf("actor events = %#v, want tools before prepare-sleep", events)
	}

	toolsPath := "/v1/requests/" + request.ID.String() + "/tools"
	var firstPage actor.ToolCallPage
	call(t, env.server.URL, "GET", toolsPath+"?limit=1", testAPIToken, nil, 200, &firstPage)
	if len(firstPage.Tools) != 1 || firstPage.NextCursor == nil {
		t.Fatalf("first suspend page = %#v", firstPage)
	}

	// A final snapshot captured before the next claim remains authoritative.
	finalRecords := []actor.ToolCallRecord{{CallID: "call-final", Name: "read_file", Status: "done"}}
	if replaced, err := env.db.ReplaceRequestToolSnapshot(env.ctx, finalRequestID,
		domain.ToolSnapshotFinal, domain.ToolSnapshotStateOK, finalRecords, false); err != nil || !replaced {
		t.Fatalf("replace final snapshot: replaced=%v err=%v", replaced, err)
	}
	env.completeRequest(t, finalRequestID)

	// Simulate resume, then win a second suspend claim without capturing S2 or
	// writing a stale marker. S1 must not be served during this window.
	env.exec(t, `UPDATE vela.aggregate_bindings
		SET state='active', suspended_at=NULL, lease_owner=NULL, lease_expires_at=NULL
		WHERE tenant_id='integration' AND agent_id=$1 AND aggregate_id=$2`, agent.Agent.ID, "agg-suspend-snapshot")
	env.ageAggregate(t, agent.Agent.ID, "agg-suspend-snapshot", 20*time.Minute)
	record := env.aggregateRecord(t, agent.Agent.ID, "agg-suspend-snapshot")
	if record.ActiveBindingID == nil || record.LastActivityAt == nil {
		t.Fatalf("missing second suspend claim inputs: %#v", record)
	}
	claimed, err := env.db.ClaimAggregateSuspending(env.ctx, "integration", agent.Agent.ID,
		"agg-suspend-snapshot", *record.ActiveBindingID, "freshness-owner", time.Minute, record.LastActivityAt)
	if err != nil || !claimed {
		t.Fatalf("second suspend claim: claimed=%v err=%v", claimed, err)
	}
	snapshot, ok, err = env.db.GetRequestToolSnapshot(env.ctx, request.ID)
	if err != nil || !ok || snapshot.SuspendClaimedAt == nil ||
		!snapshot.CapturedAt.Before(*snapshot.SuspendClaimedAt) {
		t.Fatalf("first snapshot after second claim: ok=%v err=%v snapshot=%#v", ok, err, snapshot)
	}
	eventsBeforeReads := env.actorStub.eventLog()
	call(t, env.server.URL, "GET", toolsPath, testAPIToken, nil, 503, nil)
	call(t, env.server.URL, "GET", toolsPath+"?cursor="+url.QueryEscape(*firstPage.NextCursor),
		testAPIToken, nil, 400, nil)
	var finalPage actor.ToolCallPage
	call(t, env.server.URL, "GET", "/v1/requests/"+finalRequestID.String()+"/tools",
		testAPIToken, nil, 200, &finalPage)
	if len(finalPage.Tools) != 1 || finalPage.Tools[0].CallID != "call-final" {
		t.Fatalf("final page after later claim = %#v", finalPage)
	}

	// Once S2 commits, fresh reads and pagination use only the new generation.
	secondRecords := []actor.ToolCallRecord{
		{CallID: "call-second-1", Name: "read_file", Status: "done"},
		{CallID: "call-second-2", Name: "read_file", Status: "done"},
	}
	if replaced, err := env.db.ReplaceRequestToolSnapshot(env.ctx, request.ID,
		domain.ToolSnapshotSuspend, domain.ToolSnapshotStateOK, secondRecords, false); err != nil || !replaced {
		t.Fatalf("replace second suspend snapshot: replaced=%v err=%v", replaced, err)
	}
	var secondFirstPage actor.ToolCallPage
	call(t, env.server.URL, "GET", toolsPath+"?limit=1", testAPIToken, nil, 200, &secondFirstPage)
	if len(secondFirstPage.Tools) != 1 || secondFirstPage.Tools[0].CallID != "call-second-1" ||
		secondFirstPage.NextCursor == nil {
		t.Fatalf("first page of second snapshot = %#v", secondFirstPage)
	}
	var secondLastPage actor.ToolCallPage
	call(t, env.server.URL, "GET", toolsPath+"?limit=1&cursor="+url.QueryEscape(*secondFirstPage.NextCursor),
		testAPIToken, nil, 200, &secondLastPage)
	if len(secondLastPage.Tools) != 1 || secondLastPage.Tools[0].CallID != "call-second-2" || secondLastPage.NextCursor != nil {
		t.Fatalf("last page of second snapshot = %#v", secondLastPage)
	}
	call(t, env.server.URL, "GET", toolsPath+"?cursor="+url.QueryEscape(*firstPage.NextCursor),
		testAPIToken, nil, 400, nil)
	if after := env.actorStub.eventLog(); !slices.Equal(after, eventsBeforeReads) {
		t.Fatalf("tool history reads woke or queried the Actor: before=%v after=%v", eventsBeforeReads, after)
	}
}
