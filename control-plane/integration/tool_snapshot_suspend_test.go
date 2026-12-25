//go:build integration

package integration

import (
	"testing"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/actor"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
)

func TestSuspendCapturesToolSnapshotsBeforePrepareSleep(t *testing.T) {
	env := newPhase2Env(t, 0)
	agent := env.registerDedicated(t, "dedicated-suspend-snapshot")
	request := env.createRequest(t, agent, "suspend-snapshot", "agg-suspend-snapshot")
	submissionID := int64(91)
	env.exec(t, `UPDATE vela.agent_requests
		SET status = 'admitted', actor_submission_id = $2, runtime_state = 'interrupted'
		WHERE id = $1`, request.ID, submissionID)
	env.actorStub.setToolPage(submissionID, actor.ToolCallPage{
		Tools: []actor.ToolCallRecord{{CallID: "call-suspend", Name: "read_file", Status: "done"}},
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
		snapshot.RecordCount != 1 {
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
}
