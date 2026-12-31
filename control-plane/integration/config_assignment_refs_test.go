//go:build integration

package integration

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/actor"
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
	_, err = conn.Exec(ctx, `INSERT INTO vela.binding_config_gates VALUES ($1, 'verify', 'v1.2.0-imgvol.1', clock_timestamp())`, bindingID)
	check(err)
	check(db.ObserveConfigChildren(ctx, bindingID, func(id int64) bool { return id == childID }))
	released, err := db.ListConfigAssignmentReferences(ctx, bindingID)
	check(err)
	if len(released.InputReferences) != len(inputPins)-1 || slices.Contains(released.InputReferences, inputPins[0]) {
		t.Fatalf("child pin was not released: %+v", released)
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

func TestConfigAssignmentReferencesRetainChildrenWithoutPersistedTerminalEvidence(t *testing.T) {
	ctx, db, conn := setupNotifyTest(t)
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	agentID, err := db.DefaultAgent(ctx, "integration")
	check(err)
	const actorName = "config-child-refs"
	actorUID := uuid.NewString()
	insertDedicatedBinding(t, ctx, conn, agentID, actorName, actorUID, "active")
	var bindingID uuid.UUID
	check(conn.QueryRow(ctx, `SELECT id FROM vela.actor_bindings WHERE actor_uid = $1`, actorUID).Scan(&bindingID))
	parent, _, err := db.CreateRequestWithBinding(ctx, "integration", agentID, bindingID, "parent", "mem-"+actorName, "hello")
	check(err)
	ref := domain.ConfigReference{RevisionID: "inherited", Digest: fmt.Sprintf("sha256:%064x", 1)}
	_, err = conn.Exec(ctx, `WITH revision AS (
 INSERT INTO vela.agent_config_revisions (tenant_id, agent_id, revision_id, digest, status, config, canonical_config, created_by)
 VALUES ('integration', $2, $3, $4, 'archived', '{}', convert_to('{}','UTF8'), 'test') RETURNING id
)
INSERT INTO vela.request_config_pins (request_id, config_revision_id) SELECT $1, id FROM revision`, parent.ID, agentID, ref.RevisionID, ref.Digest)
	check(err)
	check(db.MarkAdmitted(ctx, parent.ID, 100))

	var acceptedInputs atomic.Int64
	var childStatuses atomic.Pointer[[2]string]
	mux := http.NewServeMux()
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	})
	mux.HandleFunc("POST /submissions/100/input", func(w http.ResponseWriter, _ *http.Request) {
		childID := 100 + acceptedInputs.Add(1)
		w.WriteHeader(http.StatusAccepted)
		fmt.Fprintf(w, `{"submissionId":100,"inputId":"input-%d","accepted":true,"createdSubmissionId":%d}`, childID, childID)
	})
	mux.HandleFunc("GET /submissions/100", func(w http.ResponseWriter, _ *http.Request) {
		fmt.Fprint(w, `{"status":"done","answer":"parent finished"}`)
	})
	mux.HandleFunc("POST /submissions/102/cancel", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusAccepted)
		fmt.Fprint(w, `{"submissionId":102,"cancel":{"state":"already_placed"}}`)
	})
	for i, childID := range []int64{101, 102} {
		mux.HandleFunc(fmt.Sprintf("GET /submissions/%d", childID), func(w http.ResponseWriter, _ *http.Request) {
			status := (*childStatuses.Load())[i]
			if status == "" {
				http.Error(w, "temporarily unavailable", http.StatusServiceUnavailable)
				return
			}
			if status == "unanswered" {
				fmt.Fprint(w, `{"status":"unanswered","reason":"aborted"}`)
				return
			}
			fmt.Fprintf(w, `{"status":%q}`, status)
		})
	}
	runtime := httptest.NewServer(mux)
	t.Cleanup(runtime.Close)
	pki := newPhase2PKI(t)
	router := startPhase2Router(t, pki, strings.TrimPrefix(runtime.URL, "http://"))
	client, err := actor.NewClient(router, actorName, runtime.URL, "test-token", time.Second, pki.routerTLS)
	check(err)
	t.Cleanup(client.Close)
	server := newInputTestServer(t, db, client, nil)

	for _, childID := range []int64{101, 102} {
		status, raw := doInputHTTP(t, server.URL, parent.ID, testAPIToken, map[string]any{
			"idempotencyKey": fmt.Sprintf("input-%d", childID), "kind": "message",
			"payload": map[string]any{"text": "follow up"},
		}, nil)
		response := decodeInputResponse(t, raw)
		if status != http.StatusAccepted || !response.Accepted ||
			response.CreatedSubmissionID == nil || *response.CreatedSubmissionID != childID {
			t.Fatalf("input for child %d: status=%d body=%s", childID, status, raw)
		}
	}
	parentResult, status, err := client.Query(ctx, 100)
	check(err)
	if status != "done" {
		t.Fatalf("parent status = %q, want done", status)
	}
	check(db.SettleRequest(ctx, domain.SettleRequestInput{ID: parent.ID, Status: "completed", Result: parentResult}))

	readReceipts := func(t *testing.T) string {
		t.Helper()
		var receipts string
		if err := conn.QueryRow(ctx, `SELECT jsonb_agg(to_jsonb(r) ORDER BY created_submission_id)::text
FROM vela.request_input_receipts r WHERE request_uuid = $1`, parent.ID).Scan(&receipts); err != nil {
			t.Fatal(err)
		}
		return receipts
	}
	initialReceipts := readReceipts(t)
	var receiptIDs []struct {
		State   string `json:"state"`
		ChildID int64  `json:"created_submission_id"`
	}
	check(json.Unmarshal([]byte(initialReceipts), &receiptIDs))
	if len(receiptIDs) != 2 || receiptIDs[0].State != "accepted" || receiptIDs[0].ChildID != 101 ||
		receiptIDs[1].State != "accepted" || receiptIDs[1].ChildID != 102 {
		t.Fatalf("persisted receipts = %+v, want two accepted receipts for children 101 and 102", receiptIDs)
	}

	cases := []struct {
		name     string
		statuses [2]string
		cancel   bool
	}{
		{name: "terminal-parent-running-children", statuses: [2]string{"placed", "placed"}},
		{name: "one-terminal-and-one-running-share-digest", statuses: [2]string{"done", "placed"}},
		{name: "one-terminal-and-one-query-unavailable", statuses: [2]string{"done", ""}},
		{name: "cancel-accepted-child-still-running", statuses: [2]string{"done", "placed"}, cancel: true},
		{name: "all-terminal-in-runtime-but-unrecorded", statuses: [2]string{"done", "unanswered"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			childStatuses.Store(&tc.statuses)
			if tc.cancel {
				result, err := client.Cancel(ctx, 102, "test")
				if err != nil || result.State != "already_placed" {
					t.Fatalf("child cancel = %+v, %v", result, err)
				}
			}
			for i, childID := range []int64{101, 102} {
				_, status, err := client.Query(ctx, childID)
				want := tc.statuses[i]
				if status != want || (err != nil) != (want == "") {
					t.Fatalf("child %d query status = %q, err = %v, want %q", childID, status, err, want)
				}
			}
			// A child GET has no control-plane write path. Even a terminal
			// response leaves the accepted receipt and its inherited pin intact.
			if readReceipts(t) != initialReceipts {
				t.Fatal("child status observation changed the persisted input receipts")
			}
			refs, err := db.ListConfigAssignmentReferences(ctx, bindingID)
			if err != nil || len(refs.RequestPins) != 0 || !slices.Equal(refs.InputReferences, []domain.ConfigReference{ref}) {
				t.Fatalf("references = %+v, err = %v, want only one input reference to %+v", refs, err, ref)
			}
		})
	}
}
