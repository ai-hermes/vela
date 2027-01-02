//go:build integration

package integration

import (
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/callback"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/ai-hermes/vela/control-plane/internal/store"
	"github.com/google/uuid"
)

func TestRollbackInputCompensationKeepsReceipts(t *testing.T) {
	env := newPhase2EnvWithAudit(t, 0, true)
	ctx, db := env.ctx, env.db
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	agent := env.registerDedicated(t, "rollback-wait")
	request, binding := dispatchClaimRequest(t, env, agent, "reverted")
	endpoint := createStoreCallbackEndpoint(t, ctx, db, testPolicyKeyRing(t, 1, 0, 1),
		"https://example.com/rollback", "integration-secret", 1000, []string{callback.EventWaiting})
	env.exec(t, "UPDATE vela.agent_requests SET callback_endpoint_id=$2 WHERE id=$1", request.ID, endpoint.ID)
	const submissionID = 41
	must(db.MarkAdmitted(ctx, request.ID, submissionID))
	restored := domain.PendingInput{ID: "pi_restored", Kind: "clarification"}
	absent := domain.PendingInput{ID: "pi_absent", Kind: "clarification", Arguments: json.RawMessage(`{"question":"old"}`)}
	observe := func(inputs ...domain.PendingInput) {
		var issuedAt time.Time
		must(env.execQueryRow(t, "SELECT clock_timestamp()").Scan(&issuedAt))
		_, err := db.ObserveRequest(ctx, domain.RequestObservation{
			RequestID: request.ID, SubmissionID: submissionID, IssuedAt: issuedAt,
			RuntimeState: "interrupted", PendingInputs: inputs,
		})
		must(err)
	}
	observe(restored, absent)
	resolve := func(target, key string) (domain.TenantInputResult, error) {
		return db.ResolveTenantInput(ctx, domain.TenantInputParams{
			TenantID: request.TenantID, RequestUUID: request.ID, Target: target,
			Kind: "message", Payload: json.RawMessage(`{"text":"original decision"}`),
			IdempotencyKey: key, RequestHash: key, Lease: time.Minute,
		})
	}
	accept := func(target string) (uuid.UUID, uuid.UUID) {
		result, err := resolve(target, target+"-first")
		must(err)
		if result.Claim == nil {
			t.Fatal("missing wait delivery claim")
		}
		ok, err := db.AcceptWait(ctx, result.Wait.ID, result.Claim.ClaimGen)
		if err != nil || !ok {
			t.Fatalf("accept original wait: %v, %v", ok, err)
		}
		receipt, err := resolve(target, target+"-first")
		must(err)
		return result.Wait.ID, receipt.Receipt.ID
	}
	oldRestored, restoredReceipt := accept(restored.ID)
	oldAbsent, absentReceipt := accept(absent.ID)
	acceptMessage := func(key string, child *int64) uuid.UUID {
		t.Helper()
		message, err := db.PrepareMessageInput(ctx, domain.MessageInputPrepareParams{
			TenantID: request.TenantID, RequestUUID: request.ID, IdempotencyKey: key, RequestHash: key,
			Payload: json.RawMessage(`{"text":"no target"}`), Lease: time.Minute,
		})
		must(err)
		if message.Claim == nil {
			t.Fatal("missing message claim")
		}
		id := message.Claim.Receipt.ID
		ok, err := db.AcceptMessageInput(ctx, id, message.Claim.ClaimGen, domain.MessageInputAccept{
			RuntimeInputID: key + "-input", CreatedSubmissionID: child,
		})
		if err != nil || !ok {
			t.Fatalf("accept no-target message: %v, %v", ok, err)
		}
		return id
	}
	messageReceipt := acceptMessage("no-child", nil)
	childID := int64(42)
	childReceipt := acceptMessage("with-child", &childID)
	lease, err := db.ClaimRecoverySwitch(ctx, binding, "recovery", time.Minute, nil)
	must(err)
	stale := lease
	stale.Epoch--
	if _, err := db.CompensateRollbackWait(ctx, stale, 1, request.ID, oldRestored, &restored); !errors.Is(err, domain.ErrAggregateStateChanged) {
		t.Fatalf("compensated under a stale lease: %v", err)
	}
	if _, err := db.CompensateRollbackWait(ctx, lease, 1, request.ID, oldRestored, &absent); err == nil {
		t.Fatal("accepted a different pending ID as evidence")
	}
	fresh, err := db.CompensateRollbackWait(ctx, lease, 1, request.ID, oldRestored, &restored)
	must(err)
	if fresh == uuid.Nil || fresh == oldRestored {
		t.Fatalf("replacement wait has invalid ID: %s", fresh)
	}
	if duplicate, err := db.CompensateRollbackWait(ctx, lease, 1, request.ID, oldRestored, &restored); err != nil || duplicate != uuid.Nil {
		t.Fatalf("retry opened another wait: %s, %v", duplicate, err)
	}
	if created, err := db.CompensateRollbackWait(ctx, lease, 1, request.ID, oldAbsent, nil); err != nil || created != uuid.Nil {
		t.Fatalf("absent pending opened a wait: %s, %v", created, err)
	}
	for _, tc := range []struct {
		receiptID uuid.UUID
		added     bool
	}{{messageReceipt, true}, {messageReceipt, false}, {childReceipt, false}, {restoredReceipt, false}} {
		if added, err := db.NoticeUnverifiedRollbackMessage(ctx, lease, 1, tc.receiptID); err != nil || added != tc.added {
			t.Fatalf("notice for %s added=%v, want %v, err=%v", tc.receiptID, added, tc.added, err)
		}
	}
	must(db.FinishRecoverySwitch(ctx, lease, store.DispatchClaim{}))
	var delivery callback.EventPayload
	must(env.execQueryRow(t, `SELECT payload FROM (
SELECT dedupe_key, payload, count(*) OVER () AS total FROM vela.callback_deliveries WHERE request_id=$1 AND event=$2
) deliveries WHERE dedupe_key=$3 AND total=3`, request.ID, callback.EventWaiting,
		callback.EventWaiting+":"+request.ID.String()+":"+fresh.String()).Scan(&delivery))
	if pending := delivery.PendingInput; pending == nil || pending.ID != restored.ID || pending.Kind != restored.Kind || pending.DeadlineAt.IsZero() {
		t.Fatalf("replacement wait callback has wrong payload: %+v", delivery)
	}

	if resolved, err := resolve(restored.ID, restored.ID+"-new"); err != nil || resolved.Wait.ID != fresh {
		t.Fatalf("new key did not resolve replacement wait: wait=%s err=%v", resolved.Wait.ID, err)
	}
	observe(restored, absent)
	if _, err := resolve(absent.ID, absent.ID+"-new"); !errors.Is(err, domain.ErrInputAlreadyResolved) {
		t.Fatalf("absent pending must retain its existing conflict: %v", err)
	}
	for target, expected := range map[string]struct{ waitID, receiptID uuid.UUID }{
		restored.ID: {oldRestored, restoredReceipt}, absent.ID: {oldAbsent, absentReceipt},
	} {
		replay, err := resolve(target, target+"-first")
		must(err)
		if !replay.Replay || replay.Receipt.State != "accepted" || replay.Receipt.ID != expected.receiptID ||
			replay.Receipt.WaitID == nil || *replay.Receipt.WaitID != expected.waitID {
			t.Fatalf("original receipt changed: %+v", replay.Receipt)
		}
		var cleared bool
		must(env.execQueryRow(t, `SELECT state = 'void' AND last_error = 'snapshot_rollback'
    AND resolution IS NULL AND NOT COALESCE(display ? 'arguments', false)
FROM vela.request_waits WHERE id = $1`, expected.waitID).Scan(&cleared))
		if !cleared || string(replay.Receipt.Payload) != "{}" {
			t.Fatalf("old wait or receipt still has a payload for %s", target)
		}
	}
	notices, err := db.ListRollbackNotices(ctx, request.TenantID, request.ID)
	must(err)
	if len(notices) != 2 || notices[0].WaitID == nil || *notices[0].WaitID != oldRestored ||
		notices[0].Reason != domain.RollbackReasonSnapshot || notices[1].ReceiptID == nil ||
		*notices[1].ReceiptID != messageReceipt || notices[1].Reason != domain.RollbackReasonSnapshot {
		t.Fatalf("wrong or duplicate rollback notices: %+v", notices)
	}
	message, found, err := db.LookupInputReceipt(ctx, request.TenantID, request.ID, "no-child", "no-child")
	if err != nil || !found || message.Receipt.ID != messageReceipt || message.Receipt.State != "accepted" ||
		message.Receipt.InputID == nil || *message.Receipt.InputID != "no-child-input" || message.Receipt.CreatedSubmissionID != nil {
		t.Fatalf("no-target receipt changed: %+v, found=%v, err=%v", message.Receipt, found, err)
	}
	var audited int
	must(env.execQueryRow(t, `SELECT count(*) FROM vela.audit_outbox WHERE attrs->>'request_id' = $1
AND event IN ('request.wait.snapshot_rollback', 'request.input.snapshot_rollback')`, request.ID.String()).Scan(&audited))
	if audited != 3 {
		t.Fatalf("expected one audit entry per compensated input, got %d", audited)
	}
}
