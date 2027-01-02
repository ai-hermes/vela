//go:build integration

package integration

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/ai-hermes/vela/control-plane/internal/store"
	"github.com/ai-hermes/vela/control-plane/migrations"
	"github.com/jackc/pgx/v5"
)

func TestRollbackEpochCapturesRuntimeReferences(t *testing.T) {
	env := newPhase2Env(t, 0)
	ctx, db := env.ctx, env.db
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	agent := env.registerDedicated(t, "rollback-capture")
	request, binding := dispatchClaimRequest(t, env, agent, "rollback-capture")
	const submissionID = 41
	must(db.MarkAdmitted(ctx, request.ID, submissionID))
	var issuedAt time.Time
	must(env.execQueryRow(t, "SELECT clock_timestamp()").Scan(&issuedAt))
	_, err := db.ObserveRequest(ctx, domain.RequestObservation{
		RequestID: request.ID, SubmissionID: submissionID, IssuedAt: issuedAt,
		RuntimeState: "interrupted", PendingInputs: []domain.PendingInput{{ID: "pi_1", Kind: "clarification"}},
	})
	must(err)
	resolved, err := db.ResolveTenantInput(ctx, domain.TenantInputParams{
		TenantID: request.TenantID, RequestUUID: request.ID, Target: "pi_1", Kind: "message",
		Payload: json.RawMessage(`{"text":"decision"}`), IdempotencyKey: "wait-first",
		RequestHash: "wait-first", Lease: time.Minute,
	})
	must(err)
	if resolved.Claim == nil {
		t.Fatal("missing wait claim")
	}
	ok, err := db.AcceptWait(ctx, resolved.Wait.ID, resolved.Claim.ClaimGen)
	must(err)
	if !ok {
		t.Fatal("wait not accepted")
	}
	message, err := db.PrepareMessageInput(ctx, domain.MessageInputPrepareParams{
		TenantID: request.TenantID, RequestUUID: request.ID, IdempotencyKey: "message",
		RequestHash: "message", Payload: json.RawMessage(`{"text":"hello"}`), Lease: time.Minute,
	})
	must(err)
	if message.Claim == nil {
		t.Fatal("missing message claim")
	}
	ok, err = db.AcceptMessageInput(ctx, message.Claim.Receipt.ID, message.Claim.ClaimGen,
		domain.MessageInputAccept{RuntimeInputID: "input-1"})
	must(err)
	if !ok {
		t.Fatal("message not accepted")
	}
	child, err := db.PrepareMessageInput(ctx, domain.MessageInputPrepareParams{
		TenantID: request.TenantID, RequestUUID: request.ID, IdempotencyKey: "child",
		RequestHash: "child", Payload: json.RawMessage(`{"text":"hello"}`), Lease: time.Minute,
	})
	must(err)
	createdChild := int64(43)
	ok, err = db.AcceptMessageInput(ctx, child.Claim.Receipt.ID, child.Claim.ClaimGen,
		domain.MessageInputAccept{RuntimeInputID: "input-2", CreatedSubmissionID: &createdChild})
	must(err)
	if !ok {
		t.Fatal("child message not accepted")
	}
	env.exec(t, `INSERT INTO vela.binding_rollback_states
(binding_id, suspend_worker, suspend_worker_uid, suspend_lease_owner, suspend_lease_epoch)
VALUES ($1, 'worker-old', $2, 'suspend', 0)`, binding.ID, binding.ActorUID)
	if record, err := db.SuspendWorker(ctx, binding.ID); err != nil || record.Worker != "worker-old" ||
		record.ActorUID != binding.ActorUID || record.LeaseOwner != "suspend" {
		t.Fatalf("suspend worker = %+v, %v", record, err)
	}
	lease, err := db.ClaimRecoverySwitch(ctx, binding, "recovery", time.Minute, nil)
	must(err)
	stale := lease
	stale.Epoch--
	if _, err := db.BeginRollbackEpoch(ctx, stale, binding.ID); !errors.Is(err, domain.ErrAggregateStateChanged) {
		t.Fatalf("rollback epoch under stale lease: %v", err)
	}
	epoch, err := db.BeginRollbackEpoch(ctx, lease, binding.ID)
	must(err)
	if epoch != 1 {
		t.Fatalf("revert epoch = %d, want 1", epoch)
	}
	refs, err := db.ListRollbackReferences(ctx, lease, epoch)
	must(err)
	kinds := map[string]int{}
	var messageRef, childRef domain.RollbackReference
	for _, ref := range refs {
		kinds[ref.Kind]++
		switch ref.Kind {
		case domain.RollbackRefMessage:
			messageRef = ref
		case domain.RollbackRefChildSubmission:
			childRef = ref
		}
	}
	if len(refs) != 4 || kinds["request"] != 1 || kinds["wait"] != 1 ||
		kinds["message"] != 1 || kinds["child_submission"] != 1 {
		t.Fatalf("captured refs = %d %v", len(refs), kinds)
	}
	if messageRef.SubmissionID != submissionID || childRef.SubmissionID != createdChild ||
		messageRef.ReceiptID == nil || childRef.ReceiptID == nil || childRef.CreatedSubmissionID == nil ||
		*childRef.CreatedSubmissionID != createdChild {
		t.Fatalf("captured refs = %+v / %+v", messageRef, childRef)
	}
	must(db.MarkRollbackReference(ctx, lease, childRef.ID, domain.RollbackOutcomeMissing,
		"unknown_submission", domain.RollbackReasonSnapshot))
	must(db.MarkRollbackReference(ctx, lease, childRef.ID, domain.RollbackOutcomeMissing,
		"unknown_submission", domain.RollbackReasonSnapshot))
	var failureKind, failureReason string
	must(env.execQueryRow(t, `SELECT failure_kind, failure_reason FROM vela.rollback_runtime_refs WHERE id=$1`,
		childRef.ID).Scan(&failureKind, &failureReason))
	if failureKind != "unknown_submission" || failureReason != domain.RollbackReasonSnapshot {
		t.Fatalf("reference failure detail = %q/%q", failureKind, failureReason)
	}
	// A second Revert advances the epoch and captures new references separately.
	epoch, err = db.BeginRollbackEpoch(ctx, lease, binding.ID)
	must(err)
	if epoch != 2 {
		t.Fatalf("second revert epoch = %d, want 2", epoch)
	}
	next, err := db.ListRollbackReferences(ctx, lease, epoch)
	must(err)
	if len(next) != 4 || next[0].RevertEpoch != 2 {
		t.Fatalf("second epoch refs = %+v", next)
	}
	// The recovery exit must refuse to release the fence until this epoch's
	// captured references are reconciled.
	if err := db.FinishRecoverySwitch(ctx, lease, store.DispatchClaim{}); !errors.Is(err, domain.ErrAggregateStateChanged) {
		t.Fatalf("finish before epoch reconciliation = %v, want aggregate state changed", err)
	}
	for _, ref := range next {
		must(db.MarkRollbackReference(ctx, lease, ref.ID, domain.RollbackOutcomeAlive, "", ""))
	}
	if _, err := db.CompleteRollbackReconciliation(ctx, lease, epoch); err != nil {
		t.Fatal(err)
	}
	must(db.FinishRecoverySwitch(ctx, lease, store.DispatchClaim{}))
}

func TestMigration064UpgradesFrom063(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	resetInfrastructure(t, ctx)
	conn, err := pgx.Connect(ctx, testDatabaseURL)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(context.Background())
	if _, err := conn.Exec(ctx, `CREATE SCHEMA vela;
CREATE TABLE vela.schema_migrations (version integer PRIMARY KEY, applied_at timestamptz NOT NULL DEFAULT clock_timestamp());`); err != nil {
		t.Fatal(err)
	}
	for i, file := range migrations.FileNames[:63] {
		raw, err := migrations.Files.ReadFile(file)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := conn.Exec(ctx, string(raw)); err != nil {
			t.Fatalf("apply %s: %v", file, err)
		}
		if _, err := conn.Exec(ctx, `INSERT INTO vela.schema_migrations(version) VALUES($1)`, i+1); err != nil {
			t.Fatal(err)
		}
	}
	db, err := store.Open(ctx, testDatabaseURL)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err := db.Migrate(ctx); err != nil {
		t.Fatalf("upgrade from 063: %v", err)
	}
	var version int
	if err := conn.QueryRow(ctx, `SELECT max(version) FROM vela.schema_migrations`).Scan(&version); err != nil || version != 64 {
		t.Fatalf("schema version = %d err=%v, want 64", version, err)
	}
	for _, table := range []string{"binding_rollback_states", "rollback_runtime_refs"} {
		var exists bool
		if err := conn.QueryRow(ctx, `SELECT to_regclass('vela.' || $1) IS NOT NULL`, table).Scan(&exists); err != nil || !exists {
			t.Fatalf("table %s created=%v err=%v", table, exists, err)
		}
	}
}
