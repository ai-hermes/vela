//go:build integration

package integration

import (
	"errors"
	"net/http"
	"testing"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/ai-hermes/vela/control-plane/internal/policy"
	"github.com/ai-hermes/vela/control-plane/internal/store"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

func TestToolCallEvaluationReceipt(t *testing.T) {
	ctx, db, conn := setupNotifyTest(t)
	hook := newPolicyHookStub(t)
	ring := testPolicyKeyRing(t, 1, 0, 1)
	secret := []byte("tool-call-evaluation-secret")
	ciphertext, version, err := ring.Encrypt(secret)
	if err != nil {
		t.Fatal(err)
	}
	// Seed at the store boundary while the admin API keeps hooks disabled.
	if _, err := db.CreatePolicyHook(ctx, domain.PolicyHook{
		ID: uuid.New(), TenantID: "integration", URL: hook.server.URL, Enabled: true, Events: []string{policy.ToolCallEvent},
		SecretCiphertext: ciphertext, SecretKeyVersion: version, TimeoutMS: 1000,
	}); err != nil {
		t.Fatal(err)
	}
	for _, outcome := range []string{"allow", "deny", "pending"} {
		t.Run(outcome, func(t *testing.T) {
			hook.configure(http.StatusOK, outcome, "", "", 0)
			request := createAdmittedRequest(t, ctx, db, conn, outcome, 31)
			pending := domain.PendingInput{ID: "policy_call", Kind: "approval", Name: "write", CallID: "call"}
			if _, err := db.ObserveRequest(ctx, domain.RequestObservation{
				RequestID: request.ID, SubmissionID: 31, IssuedAt: time.Now(), PendingInputs: []domain.PendingInput{pending},
			}); err != nil {
				t.Fatal(err)
			}
			candidate := domain.ToolCallCandidate{RequestID: request.ID, PendingID: pending.ID}
			evaluation, args, gen, err := db.ClaimToolCall(ctx, candidate)
			if err != nil || gen != 1 {
				t.Fatalf("claim generation=%d err=%v", gen, err)
			}
			if _, _, _, err := db.ClaimToolCall(ctx, candidate); !errors.Is(err, pgx.ErrNoRows) {
				t.Fatalf("reclaimed active lease: %v", err)
			}
			evaluations := store.ToolCallEvaluations{Store: db, Keys: ring, ClaimGen: gen}
			got, err := policy.EvaluateToolCall(ctx, evaluations, hook.server.Client(), evaluation, args, nil)
			if outcome == "pending" {
				if got != nil || err != nil {
					t.Fatalf("pending: %+v %v", got, err)
				}
				if _, _, err := db.LookupToolCallCallback(ctx, evaluation.Key.WaitID); err != nil {
					t.Fatalf("callback lookup: %v", err)
				}
				var subject, state string
				if err := conn.QueryRow(ctx, `SELECT subject_type, state FROM vela.request_waits WHERE subject_ref = $1`,
					evaluation.Key.WaitID.String()).Scan(&subject, &state); err != nil || subject != "policy_decision" || state != "open" {
					t.Fatalf("policy wait: %s/%s %v", subject, state, err)
				}
				return
			}
			if err != nil || got == nil || got.Decision != outcome {
				t.Fatalf("decision: %+v %v", got, err)
			}
			wait, err := db.GetWait(ctx, evaluation.Key.WaitID)
			if err != nil || wait.State != "resolved" {
				t.Fatalf("delivery wasn't queued: %s %v", wait.State, err)
			}
			before := hook.callCount()
			replay, err := policy.EvaluateToolCall(ctx, evaluations, hook.server.Client(), evaluation, nil, nil)
			if err != nil || replay == nil || *replay != *got || hook.callCount() != before {
				t.Fatalf("replay: %+v %v", replay, err)
			}
		})
	}
}
