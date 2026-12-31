//go:build integration

package integration

import (
	"testing"
	"time"
)

func TestDispatcherSendsPinnedSubmissionIdentity(t *testing.T) {
	env := newPhase2Env(t, 0)
	stop := startPhase2Pipeline(t, env, false)
	defer stop()
	for _, policy := range []string{"shared", "dedicated"} {
		t.Run(policy, func(t *testing.T) {
			agent := registerAgentWithPolicy(t, env.server.URL, "integration", "identity-"+policy, policy)
			request := env.createRequest(t, agent, "identity-"+policy, "conversation")
			current := request
			eventually(t, 10*time.Second, func() bool {
				var err error
				current, err = env.db.GetRequestByID(env.ctx, request.ID)
				return err == nil && current.ActorSubmissionID != nil
			})
			binding, err := env.db.GetBinding(env.ctx, current.BindingID)
			if err != nil {
				t.Fatal(err)
			}
			env.actorStub.mu.Lock()
			submission := env.actorStub.submissions[*current.ActorSubmissionID]
			env.actorStub.mu.Unlock()
			if submission == nil {
				t.Fatalf("actor did not receive submission %d", *current.ActorSubmissionID)
			}
			if submission.requestID != request.RequestID || submission.tenantID != binding.TenantID ||
				submission.agentID != binding.AgentID.String() {
				t.Fatalf("wire identity for %s = (%q, %q, %q), want (%q, %q, %q)", policy,
					submission.requestID, submission.tenantID, submission.agentID,
					request.RequestID, binding.TenantID, binding.AgentID)
			}
		})
	}
}
