//go:build integration

package integration

import (
	"testing"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/ai-hermes/vela/control-plane/internal/store"
	"github.com/google/uuid"
)

func TestReconcileRollbackSnapshotGETCompensates(t *testing.T) {
	env := newPhase2EnvWithAudit(t, 0, true)
	ctx, db := env.ctx, env.db
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	agent := env.registerDedicated(t, "rollback-reconcile")
	request, binding := dispatchClaimRequest(t, env, agent, "rollback-reconcile")
	const submissionID = 41
	must(db.MarkAdmitted(ctx, request.ID, submissionID))
	queued := env.createRequest(t, agent, "rollback-queued", "default")
	restored := domain.PendingInput{ID: "pi_restored", Kind: "clarification"}
	oldRestored, oldAbsent := uuid.New(), uuid.New()
	for _, item := range []struct {
		id   uuid.UUID
		pend string
	}{{oldRestored, restored.ID}, {oldAbsent, "pi_absent"}} {
		env.exec(t, `INSERT INTO vela.request_waits
(id, tenant_id, agent_id, subject_type, request_uuid, submission_id, pending_id, kind, state, deadline_at,
 resolution_kind, resolution_source, resolution, accepted_at)
VALUES ($1, $2, $3, 'submission_input', $4, $5, $6, 'clarification', 'accepted',
        clock_timestamp() + interval '1 hour', 'message', 'user', '{}'::jsonb, clock_timestamp())`,
			item.id, request.TenantID, request.AgentID, request.ID, submissionID, item.pend)
	}
	messageID, childReceipt := uuid.New(), uuid.New()
	childID := int64(43)
	env.exec(t, `INSERT INTO vela.request_input_receipts
(id, tenant_id, agent_id, request_uuid, idempotency_key, request_hash, kind, payload, state, input_id,
 created_submission_id, accepted_at)
VALUES ($1, $2, $3, $4, 'message', 'message', 'message', '{"text":"hello"}'::jsonb, 'accepted', 'input-1', NULL, clock_timestamp()),
       ($5, $2, $3, $4, 'child', 'child', 'message', '{"text":"hello"}'::jsonb, 'accepted', 'input-2', $6, clock_timestamp())`,
		messageID, request.TenantID, request.AgentID, request.ID, childReceipt, childID)
	env.actorStub.mu.Lock()
	env.actorStub.submissions[submissionID] = &stubSubmission{
		requestID: request.RequestID, tenantID: request.TenantID, agentID: agent.Agent.ID.String(),
		status: "placed", state: "interrupted",
		pending: []map[string]any{{"id": restored.ID, "kind": restored.Kind}},
	}
	env.actorStub.mu.Unlock()
	lease, err := db.ClaimRecoverySwitch(ctx, binding, "recovery", time.Minute, nil)
	must(err)
	epoch, err := db.BeginRollbackEpoch(ctx, lease, binding.ID)
	must(err)
	must(env.provisioner.ReconcileRollback(ctx, binding, lease, epoch))
	if calls := env.actorStub.inputCallCount(); calls != 0 {
		t.Fatalf("rollback reconciliation sent %d POST /input calls", calls)
	}
	var newWait uuid.UUID
	must(env.execQueryRow(t, `SELECT id FROM vela.request_waits
WHERE request_uuid=$1 AND pending_id=$2 AND state='open'`, request.ID, restored.ID).Scan(&newWait))
	for _, old := range []uuid.UUID{oldRestored, oldAbsent} {
		var voided bool
		must(env.execQueryRow(t, `SELECT state='void' AND last_error='snapshot_rollback'
FROM vela.request_waits WHERE id=$1`, old).Scan(&voided))
		if !voided {
			t.Fatalf("old wait %s was not voided", old)
		}
	}
	var status string
	must(env.execQueryRow(t, `SELECT status FROM vela.agent_requests WHERE id=$1`, request.ID).Scan(&status))
	if status != "admitted" {
		t.Fatalf("surviving parent status = %s", status)
	}
	notices, err := db.ListRollbackNotices(ctx, request.TenantID, request.ID)
	must(err)
	found := map[string]bool{}
	for _, notice := range notices {
		found[notice.Reason] = true
		if notice.WaitID != nil && *notice.WaitID == oldRestored {
			found["wait"] = true
		}
		if notice.ReceiptID != nil && *notice.ReceiptID == messageID {
			found["message"] = true
		}
		if notice.ReceiptID != nil && *notice.ReceiptID == childReceipt &&
			notice.CreatedSubmissionID != nil && *notice.CreatedSubmissionID == childID {
			found["child"] = true
		}
	}
	for _, key := range []string{domain.RollbackReasonWorkspace, domain.RollbackReasonSnapshot, "wait", "message", "child"} {
		if !found[key] {
			t.Fatalf("missing notice %q in %+v", key, notices)
		}
	}
	queuedNotices, err := db.ListRollbackNotices(ctx, request.TenantID, queued.ID)
	must(err)
	if len(queuedNotices) != 1 || queuedNotices[0].Reason != domain.RollbackReasonWorkspace {
		t.Fatalf("queued request notices = %+v", queuedNotices)
	}
	must(db.FinishRecoverySwitch(ctx, lease, store.DispatchClaim{}))
}

func TestReconcileRollbackExternalIsNotifyOnly(t *testing.T) {
	env := newPhase2Env(t, 0)
	profile := env.profiles["substrate"]
	profile.RuntimeStateLocation = "external"
	env.profiles["substrate"] = profile
	env.provisioner.Profiles = env.profiles
	ctx, db := env.ctx, env.db
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	agent := env.registerDedicated(t, "rollback-external")
	request, binding := dispatchClaimRequest(t, env, agent, "rollback-external")
	must(db.MarkAdmitted(ctx, request.ID, 51))
	lease, err := db.ClaimRecoverySwitch(ctx, binding, "recovery", time.Minute, nil)
	must(err)
	epoch, err := db.BeginRollbackEpoch(ctx, lease, binding.ID)
	must(err)
	must(env.provisioner.ReconcileRollback(ctx, binding, lease, epoch))
	after, err := db.GetRequestByID(ctx, request.ID)
	must(err)
	if after.Status != "admitted" || after.Result != nil {
		t.Fatalf("external reconciliation changed request: %+v", after)
	}
	notices, err := db.ListRollbackNotices(ctx, request.TenantID, request.ID)
	must(err)
	if len(notices) != 1 || notices[0].Reason != domain.RollbackReasonWorkspace ||
		notices[0].ReceiptID != nil || notices[0].WaitID != nil || notices[0].CreatedSubmissionID != nil {
		t.Fatalf("external notices = %+v", notices)
	}
	must(db.FinishRecoverySwitch(ctx, lease, store.DispatchClaim{}))
}
