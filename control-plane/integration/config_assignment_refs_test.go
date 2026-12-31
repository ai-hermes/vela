//go:build integration

package integration

import (
	"fmt"
	"slices"
	"testing"

	"github.com/ai-hermes/vela/control-plane/internal/configassign"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/google/uuid"
)

func TestConfigAssignmentReferences(t *testing.T) {
	ctx, db, conn := setupNotifyTest(t)
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	agentID, err := db.DefaultAgent(ctx, "integration")
	check(err)
	const actorName = "config-refs"
	actorUID := uuid.NewString()
	insertDedicatedBinding(t, ctx, conn, agentID, actorName, actorUID, "active")
	var bindingID uuid.UUID
	check(conn.QueryRow(ctx, `SELECT id FROM vela.actor_bindings WHERE actor_uid = $1`, actorUID).Scan(&bindingID))

	childID := int64(906)
	cases := []struct {
		name, requestStatus, receiptState string
		claim                             int64
		child                             *int64
		requestPin, inputPin              bool
	}{
		{"admitted", "admitted", "", 0, nil, true, false},
		{"cancel-unconfirmed", "failed", "", 0, nil, true, false},
		{"child", "completed", "accepted", 1, &childID, false, true},
		{"delivering", "completed", "delivering", 1, nil, false, true},
		{"dispatch-unknown", "failed", "", 0, nil, true, false},
		{"expired", "queued", "", 0, nil, true, false},
		{"failed-before-submit", "failed", "", 0, nil, false, false},
		{"failed-terminal-observed", "failed", "", 0, nil, false, false},
		{"never-attempted", "failed", "rejected", 0, nil, false, false},
		{"no-child", "completed", "accepted", 1, nil, false, false},
		{"queued-receipt", "failed", "queued", 1, nil, false, true},
		{"rejected-after-claim", "completed", "rejected", 1, nil, false, true},
		{"targeted-receipt", "completed", "delivering", 1, nil, false, false},
		{"terminal", "completed", "", 0, nil, false, false},
		{"unpinned", "completed", "accepted", 1, &childID, false, false},
		{"wait-cancel-unconfirmed", "failed", "", 0, nil, true, false},
		{"wrong-binding", "queued", "", 0, nil, false, false},
	}
	var requestPins, inputPins []domain.ConfigReference
	for i, tc := range cases {
		var requestID uuid.UUID
		if tc.name == "wrong-binding" {
			requestID = createNotifyRequest(t, ctx, db, tc.name)
		} else {
			request, _, err := db.CreateRequestWithBinding(ctx, "integration", agentID, bindingID, tc.name, "mem-"+actorName, "hello")
			check(err)
			requestID = request.ID
		}
		var submissionID any = int64(i + 1)
		var lastError, cancelReason string
		var dispatchStarted bool
		var cancelAttempts int
		switch tc.name {
		case "cancel-unconfirmed":
			lastError = "cancel_unconfirmed"
		case "dispatch-unknown":
			submissionID, dispatchStarted = nil, true
		case "failed-before-submit":
			submissionID = nil
		case "failed-terminal-observed":
			dispatchStarted = true
		case "wait-cancel-unconfirmed":
			lastError, cancelReason, cancelAttempts = "wait_delivery_failed", "wait_delivery_failed", 2
		}
		_, err := conn.Exec(ctx, `UPDATE vela.agent_requests SET status = $2,
 budget_deadline_at = clock_timestamp() - interval '1 hour', actor_submission_id = $3,
 last_error = NULLIF($4, ''), dedicated_dispatch_started = $5, cancel_reason = NULLIF($6, ''),
 cancel_attempts = $7 WHERE id = $1`, requestID, tc.requestStatus, submissionID, lastError, dispatchStarted, cancelReason, cancelAttempts)
		check(err)
		ref := domain.ConfigReference{RevisionID: tc.name, Digest: fmt.Sprintf("sha256:%064x", i+1)}
		if tc.name != "unpinned" {
			_, err := conn.Exec(ctx, `WITH revision AS (
 INSERT INTO vela.agent_config_revisions (tenant_id, agent_id, revision_id, digest, status, config, canonical_config, created_by)
 VALUES ('integration', $2, $3, $4, 'archived', '{}', convert_to('{}','UTF8'), 'test') RETURNING id
)
INSERT INTO vela.request_config_pins (request_id, config_revision_id) SELECT $1, id FROM revision`, requestID, agentID, ref.RevisionID, ref.Digest)
			check(err)
		}
		if tc.receiptState != "" {
			var waitID *uuid.UUID
			if tc.name == "targeted-receipt" {
				var id uuid.UUID
				check(conn.QueryRow(ctx, `INSERT INTO vela.request_waits
 (tenant_id, agent_id, request_uuid, subject_type, submission_id, pending_id, kind, state, deadline_at)
 VALUES ('integration', $1, $2, 'submission_input', $3, 'pending', 'message', 'open', clock_timestamp())
 RETURNING id`, agentID, requestID, submissionID).Scan(&id))
				waitID = &id
			}
			_, err := conn.Exec(ctx, `INSERT INTO vela.request_input_receipts
 (tenant_id, agent_id, request_uuid, idempotency_key, request_hash, kind, payload, state, claim_gen, created_submission_id, wait_id)
 VALUES ('integration', $1, $2, 'message', 'hash', 'message', '{}', $3, $4, $5, $6)`, agentID, requestID, tc.receiptState, tc.claim, tc.child, waitID)
			check(err)
		}
		if tc.requestPin {
			requestPins = append(requestPins, ref)
		}
		if tc.inputPin {
			inputPins = append(inputPins, ref)
		}
	}
	refs, err := db.ListConfigAssignmentReferences(ctx, bindingID)
	check(err)
	if !slices.Equal(refs.RequestPins, requestPins) || !slices.Equal(refs.InputReferences, inputPins) {
		t.Fatalf("references = %+v, want requests %v and inputs %v", refs, requestPins, inputPins)
	}
	var desired []string
	sizes := make(map[string]int64)
	for _, ref := range append(requestPins, inputPins...) {
		desired = append(desired, ref.Digest)
		sizes[ref.Digest] = 1 << 20
	}
	slices.Sort(desired)
	decision, err := configassign.Compute(configassign.Inputs{References: refs, RevisionBytes: sizes}, configassign.DefaultCaps())
	check(err)
	if !slices.Equal(decision.Desired, desired) {
		t.Fatalf("desired digests = %v, want %v", decision.Desired, desired)
	}
}
