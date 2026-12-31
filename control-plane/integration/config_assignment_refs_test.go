//go:build integration

package integration

import (
	"fmt"
	"slices"
	"testing"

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
		{"child", "completed", "accepted", 1, &childID, false, true},
		{"delivering", "completed", "delivering", 1, nil, false, true},
		{"expired", "queued", "", 0, nil, true, false},
		{"never-attempted", "failed", "rejected", 0, nil, false, false},
		{"no-child", "completed", "accepted", 1, nil, false, false},
		{"queued-receipt", "failed", "queued", 1, nil, false, true},
		{"rejected-after-claim", "completed", "rejected", 1, nil, false, true},
		{"terminal", "completed", "", 0, nil, false, false},
		{"unpinned", "completed", "accepted", 1, &childID, false, false},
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
		_, err := conn.Exec(ctx, `UPDATE vela.agent_requests SET status = $2,
 budget_deadline_at = clock_timestamp() - interval '1 hour', actor_submission_id = $3 WHERE id = $1`, requestID, tc.requestStatus, int64(i+1))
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
			_, err := conn.Exec(ctx, `INSERT INTO vela.request_input_receipts
 (tenant_id, agent_id, request_uuid, idempotency_key, request_hash, kind, payload, state, claim_gen, created_submission_id)
 VALUES ('integration', $1, $2, 'message', 'hash', 'message', '{}', $3, $4, $5)`, agentID, requestID, tc.receiptState, tc.claim, tc.child)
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
}
