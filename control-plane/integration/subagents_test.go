//go:build integration

package integration

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/actor"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/ai-hermes/vela/control-plane/internal/store"
	"github.com/ai-hermes/vela/control-plane/internal/stream"
	"github.com/ai-hermes/vela/control-plane/internal/worker"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
)

func clearSubagentEnv(t *testing.T) {
	t.Helper()
	for _, name := range []string{
		"CONTROL_SUBAGENT_MAX_DEPTH", "CONTROL_SUBAGENT_MAX_FANOUT",
		"CONTROL_SUBAGENT_MAX_CALLS", "CONTROL_SUBAGENT_MAX_DURATION",
	} {
		t.Setenv(name, "")
	}
}

func activateSubagentAliases(t *testing.T, base string, agentID uuid.UUID, revisionID string, aliases map[string]uuid.UUID) {
	t.Helper()
	config := map[string]string{}
	for alias, target := range aliases {
		config[alias] = target.String()
	}
	createRevision(t, base, agentID, map[string]any{
		"revisionId": revisionID,
		"config":     map[string]any{"subagents": config},
	}, 201)
	call(t, base, "POST", revisionPath("integration", agentID)+"/"+revisionID+"/activate", adminToken, nil, 200, nil)
}

func createSubagentParent(t *testing.T, ctx context.Context, db *store.Store, conn *pgx.Conn,
	agentID uuid.UUID, requestID, aggregateID string, submissionID int64) domain.Request {
	t.Helper()
	request, created, err := db.CreateRequest(ctx, "integration", agentID, requestID, aggregateID, "parent prompt")
	if err != nil || !created {
		t.Fatalf("create parent request created=%v err=%v", created, err)
	}
	if _, err := conn.Exec(ctx, `UPDATE vela.agent_requests
		SET status='admitted', actor_submission_id=$2 WHERE id=$1`, request.ID, submissionID); err != nil {
		t.Fatal(err)
	}
	current, err := db.GetRequestByID(ctx, request.ID)
	if err != nil {
		t.Fatal(err)
	}
	return current
}

func subagentPending(id, agent, prompt string) domain.PendingInput {
	args, _ := json.Marshal(map[string]string{"agent": agent, "prompt": prompt})
	return domain.PendingInput{
		ID: id, Kind: "subagent_call", Name: "call_agent", Arguments: args,
	}
}

func observeAt(t *testing.T, ctx context.Context, db *store.Store, conn *pgx.Conn,
	requestID uuid.UUID, submissionID int64, issued time.Time, pending ...domain.PendingInput) domain.ObservationResult {
	t.Helper()
	result, err := db.ObserveRequest(ctx, domain.RequestObservation{
		RequestID: requestID, SubmissionID: submissionID, IssuedAt: issued,
		RuntimeState: "interrupted", PendingInputs: pending,
	})
	if err != nil {
		t.Fatalf("observe request %s: %v", requestID, err)
	}
	if !result.Applied {
		t.Fatalf("observation for %s was discarded", requestID)
	}
	return result
}

func observePending(t *testing.T, ctx context.Context, db *store.Store, conn *pgx.Conn,
	requestID uuid.UUID, submissionID int64, pending ...domain.PendingInput) domain.ObservationResult {
	t.Helper()
	return observeAt(t, ctx, db, conn, requestID, submissionID, dbClock(t, ctx, conn), pending...)
}

type subagentWaitState struct {
	ID               uuid.UUID
	State            string
	ResolutionKind   pgtype.Text
	ResolutionSource pgtype.Text
	Resolution       []byte
	ResolvedBy       pgtype.Text
	ChildRequestID   uuid.NullUUID
	ClearedAt        pgtype.Timestamptz
}

func loadSubagentWait(t *testing.T, ctx context.Context, conn *pgx.Conn, id uuid.UUID) subagentWaitState {
	t.Helper()
	var row subagentWaitState
	if err := conn.QueryRow(ctx, `SELECT id, state, resolution_kind, resolution_source,
		resolution, resolved_by, child_request_id, cleared_at
		FROM vela.request_waits WHERE id=$1`, id).Scan(
		&row.ID, &row.State, &row.ResolutionKind, &row.ResolutionSource,
		&row.Resolution, &row.ResolvedBy, &row.ChildRequestID, &row.ClearedAt); err != nil {
		t.Fatal(err)
	}
	return row
}

func waitErrorCode(t *testing.T, row subagentWaitState) string {
	t.Helper()
	if row.State != "resolved" || !row.ResolutionKind.Valid || row.ResolutionKind.String != "error" {
		t.Fatalf("wait = %+v, want resolved error", row)
	}
	var payload struct {
		Code string `json:"code"`
	}
	if err := json.Unmarshal(row.Resolution, &payload); err != nil || payload.Code == "" {
		t.Fatalf("wait error payload = %s err=%v", row.Resolution, err)
	}
	return payload.Code
}

type subagentChildState struct {
	ID              uuid.UUID
	TenantID        string
	HarnessID       string
	RequestID       string
	AggregateID     string
	Prompt          string
	PromptHash      string
	Status          string
	Origin          string
	AgentID         uuid.UUID
	BindingID       uuid.UUID
	ParentRequestID uuid.NullUUID
	RootRequestID   uuid.NullUUID
	ParentWaitID    uuid.NullUUID
	CallDepth       int32
	CallPath        string
}

func loadSubagentChild(t *testing.T, ctx context.Context, conn *pgx.Conn, id uuid.UUID) subagentChildState {
	t.Helper()
	var row subagentChildState
	if err := conn.QueryRow(ctx, `SELECT id, tenant_id, harness_id, request_id, aggregate_id,
		prompt, prompt_hash, status, origin, agent_id, binding_id,
		parent_request_id, root_request_id, parent_wait_id, call_depth, call_path::text
		FROM vela.agent_requests WHERE id=$1`, id).Scan(
		&row.ID, &row.TenantID, &row.HarnessID, &row.RequestID, &row.AggregateID,
		&row.Prompt, &row.PromptHash, &row.Status, &row.Origin, &row.AgentID, &row.BindingID,
		&row.ParentRequestID, &row.RootRequestID, &row.ParentWaitID, &row.CallDepth, &row.CallPath); err != nil {
		t.Fatal(err)
	}
	return row
}

func countSubagentChildren(t *testing.T, ctx context.Context, conn *pgx.Conn, parentID uuid.UUID) int {
	t.Helper()
	var count int
	if err := conn.QueryRow(ctx, `SELECT count(*) FROM vela.agent_requests
		WHERE parent_request_id=$1 AND origin='subagent'`, parentID).Scan(&count); err != nil {
		t.Fatal(err)
	}
	return count
}

func countSubagentOutbox(t *testing.T, ctx context.Context, conn *pgx.Conn, childID uuid.UUID) int {
	t.Helper()
	var count int
	if err := conn.QueryRow(ctx, `SELECT count(*) FROM vela.outbox
		WHERE aggregate_id=$1 AND event_type=$2`, childID, domain.RequestQueuedEvent).Scan(&count); err != nil {
		t.Fatal(err)
	}
	return count
}

func admitSubagentChild(t *testing.T, ctx context.Context, conn *pgx.Conn, childID uuid.UUID, submissionID int64) {
	t.Helper()
	if _, err := conn.Exec(ctx, `UPDATE vela.agent_requests
		SET status='admitted', actor_submission_id=$2 WHERE id=$1`, childID, submissionID); err != nil {
		t.Fatal(err)
	}
}

func TestSubagentDispatchAliasValidationAndShape(t *testing.T) {
	ctx, db, conn := setupNotifyTest(t)
	clearSubagentEnv(t)
	server := newConfigRevisionServer(t, ctx, db, nil, nil)
	agentA := register(t, server.URL, "integration", "subagent-alias-a")
	agentB := register(t, server.URL, "integration", "subagent-alias-b")
	call(t, server.URL, "POST", "/admin/v1/tenants", adminToken, map[string]string{"id": "other"}, 201, nil)
	otherAgent := register(t, server.URL, "other", "subagent-alias-other")
	otherTarget := register(t, server.URL, "other", "subagent-alias-target")
	call(t, server.URL, "POST", "/admin/v1/tenants/other/agents/"+otherAgent.Agent.ID.String()+"/config-revisions",
		adminToken, map[string]any{
			"revisionId": "rev-other",
			"config":     map[string]any{"subagents": map[string]string{"foreign": otherTarget.Agent.ID.String()}},
		}, 201, nil)
	call(t, server.URL, "POST", "/admin/v1/tenants/other/agents/"+otherAgent.Agent.ID.String()+"/config-revisions/rev-other/activate",
		adminToken, nil, 200, nil)

	parent := createSubagentParent(t, ctx, db, conn, agentA.Agent.ID, "alias-parent", "default", 500)
	issued := dbClock(t, ctx, conn)

	// No active revision -> forbidden, no child.
	observeAt(t, ctx, db, conn, parent.ID, 500, issued,
		subagentPending("p-no-active", "analyst", "secret prompt no active"))
	waitNoActive := loadSubagentWait(t, ctx, conn, domain.SubagentWaitID(parent.ID, "p-no-active"))
	if code := waitErrorCode(t, waitNoActive); code != "forbidden" {
		t.Fatalf("no active revision code = %q, want forbidden", code)
	}
	if !waitNoActive.ResolutionSource.Valid || waitNoActive.ResolutionSource.String != "runtime" {
		t.Fatalf("no active revision source = %+v", waitNoActive.ResolutionSource)
	}
	if countSubagentChildren(t, ctx, conn, parent.ID) != 0 {
		t.Fatal("no-active-revision created a child request")
	}

	// Draft revision only -> still forbidden.
	createRevision(t, server.URL, agentA.Agent.ID, map[string]any{
		"revisionId": "rev-draft",
		"config":     map[string]any{"subagents": map[string]string{"analyst": agentB.Agent.ID.String()}},
	}, 201)
	issued = dbClock(t, ctx, conn)
	observeAt(t, ctx, db, conn, parent.ID, 500, issued,
		subagentPending("p-draft", "analyst", "secret prompt draft"))
	if code := waitErrorCode(t, loadSubagentWait(t, ctx, conn, domain.SubagentWaitID(parent.ID, "p-draft"))); code != "forbidden" {
		t.Fatalf("draft revision code = %q, want forbidden", code)
	}
	if countSubagentChildren(t, ctx, conn, parent.ID) != 0 {
		t.Fatal("draft revision created a child request")
	}

	// Active revision alias succeeds and creates the child + outbox in one tx.
	activateSubagentAliases(t, server.URL, agentA.Agent.ID, "rev-active",
		map[string]uuid.UUID{"analyst": agentB.Agent.ID})
	issued = dbClock(t, ctx, conn)
	const secretPrompt = "TOP_SECRET_SUBAGENT_CHILD_PROMPT"
	result := observeAt(t, ctx, db, conn, parent.ID, 500, issued,
		subagentPending("p-ok", "analyst", secretPrompt))
	if len(result.Dispatched) != 1 || len(result.Rejected) != 0 {
		t.Fatalf("dispatch result = %+v", result)
	}
	waitID := domain.SubagentWaitID(parent.ID, "p-ok")
	waitOK := loadSubagentWait(t, ctx, conn, waitID)
	if waitOK.State != "open" || !waitOK.ChildRequestID.Valid {
		t.Fatalf("accepted subagent wait = %+v", waitOK)
	}
	childID := waitOK.ChildRequestID.UUID
	child := loadSubagentChild(t, ctx, conn, childID)
	expectedRequestID := "sub:" + waitID.String()
	if child.TenantID != "integration" || child.Origin != "subagent" || child.Status != "queued" ||
		child.AgentID != agentB.Agent.ID || child.BindingID != agentB.Binding.ID ||
		child.AggregateID != parent.AggregateID || child.Prompt != secretPrompt ||
		child.PromptHash != domain.HashPrompt(secretPrompt) ||
		!child.ParentRequestID.Valid || child.ParentRequestID.UUID != parent.ID ||
		!child.RootRequestID.Valid || child.RootRequestID.UUID != parent.ID ||
		!child.ParentWaitID.Valid || child.ParentWaitID.UUID != waitID ||
		child.CallDepth != 1 || child.CallPath != "{"+agentA.Agent.ID.String()+"}" ||
		child.RequestID != expectedRequestID {
		t.Fatalf("child request = %+v want requestId=%s", child, expectedRequestID)
	}
	if countSubagentOutbox(t, ctx, conn, childID) != 1 {
		t.Fatal("child request has no queued outbox event")
	}
	var outboxPayload []byte
	if err := conn.QueryRow(ctx, `SELECT payload FROM vela.outbox WHERE aggregate_id=$1`, childID).Scan(&outboxPayload); err != nil {
		t.Fatal(err)
	}
	var queued domain.QueuedEvent
	if err := json.Unmarshal(outboxPayload, &queued); err != nil ||
		queued.RequestDBID != childID || queued.RequestID != expectedRequestID ||
		queued.TenantID != "integration" || queued.Prompt != secretPrompt {
		t.Fatalf("outbox payload = %s err=%v", outboxPayload, err)
	}

	// Repeated observations of the same pending id are idempotent (no duplicate
	// wait/child/outbox).
	issued = dbClock(t, ctx, conn)
	repeated := observeAt(t, ctx, db, conn, parent.ID, 500, issued,
		subagentPending("p-ok", "analyst", secretPrompt))
	if len(repeated.Opened) != 0 || len(repeated.Dispatched) != 0 || len(repeated.Rejected) != 0 {
		t.Fatalf("repeated observation result = %+v", repeated)
	}
	var waitCount, childCount, outboxCount int
	if err := conn.QueryRow(ctx, `SELECT
		(SELECT count(*) FROM vela.request_waits WHERE request_uuid=$1 AND pending_id='p-ok'),
		(SELECT count(*) FROM vela.agent_requests WHERE parent_request_id=$1 AND origin='subagent'),
		(SELECT count(*) FROM vela.outbox WHERE aggregate_id=$2)`,
		parent.ID, childID).Scan(&waitCount, &childCount, &outboxCount); err != nil {
		t.Fatal(err)
	}
	if waitCount != 1 || childCount != 1 || outboxCount != 1 {
		t.Fatalf("after repeat wait=%d child=%d outbox=%d, want 1/1/1", waitCount, childCount, outboxCount)
	}

	// Unknown alias and cross-tenant-only alias are forbidden.
	issued = dbClock(t, ctx, conn)
	observeAt(t, ctx, db, conn, parent.ID, 500, issued,
		subagentPending("p-unknown", "unknown", "unknown alias prompt"),
		subagentPending("p-foreign", "foreign", "cross tenant prompt"))
	if code := waitErrorCode(t, loadSubagentWait(t, ctx, conn, domain.SubagentWaitID(parent.ID, "p-unknown"))); code != "forbidden" {
		t.Fatalf("unknown alias code = %q, want forbidden", code)
	}
	if code := waitErrorCode(t, loadSubagentWait(t, ctx, conn, domain.SubagentWaitID(parent.ID, "p-foreign"))); code != "forbidden" {
		t.Fatalf("cross-tenant alias code = %q, want forbidden", code)
	}
	if countSubagentChildren(t, ctx, conn, parent.ID) != 1 {
		t.Fatalf("forbidden aliases created children: count=%d", countSubagentChildren(t, ctx, conn, parent.ID))
	}

	// Malformed call_agent arguments resolve as invalid_arguments, no child.
	issued = dbClock(t, ctx, conn)
	observeAt(t, ctx, db, conn, parent.ID, 500, issued,
		domain.PendingInput{ID: "p-bad-shape", Kind: "subagent_call", Name: "call_agent",
			Arguments: json.RawMessage(`{"agent":"analyst"}`)},
		domain.PendingInput{ID: "p-bad-json", Kind: "subagent_call", Name: "call_agent",
			Arguments: json.RawMessage(`{"agent":"analyst","prompt":"x","extra":true}`)})
	for _, pendingID := range []string{"p-bad-shape", "p-bad-json"} {
		if code := waitErrorCode(t, loadSubagentWait(t, ctx, conn, domain.SubagentWaitID(parent.ID, pendingID))); code != "invalid_arguments" {
			t.Fatalf("%s code = %q, want invalid_arguments", pendingID, code)
		}
	}
	if countSubagentChildren(t, ctx, conn, parent.ID) != 1 {
		t.Fatal("invalid arguments created a child request")
	}

	// Archiving the active revision removes alias resolution -> forbidden.
	call(t, server.URL, "POST", revisionPath("integration", agentA.Agent.ID)+"/rev-active/archive", adminToken, nil, 200, nil)
	issued = dbClock(t, ctx, conn)
	observeAt(t, ctx, db, conn, parent.ID, 500, issued,
		subagentPending("p-archived", "analyst", "archived revision prompt"))
	if code := waitErrorCode(t, loadSubagentWait(t, ctx, conn, domain.SubagentWaitID(parent.ID, "p-archived"))); code != "forbidden" {
		t.Fatalf("archived revision code = %q, want forbidden", code)
	}
	if countSubagentChildren(t, ctx, conn, parent.ID) != 1 {
		t.Fatal("archived revision created a child request")
	}
}

func TestSubagentCycleDepthFanoutBudgetCollisionAndConcurrency(t *testing.T) {
	ctx, db, conn := setupNotifyTest(t)
	clearSubagentEnv(t)
	server := newConfigRevisionServer(t, ctx, db, nil, nil)
	agentA := register(t, server.URL, "integration", "subagent-limit-a")
	agentB := register(t, server.URL, "integration", "subagent-limit-b")
	agentC := register(t, server.URL, "integration", "subagent-limit-c")
	activateSubagentAliases(t, server.URL, agentA.Agent.ID, "rev-a",
		map[string]uuid.UUID{"b": agentB.Agent.ID})
	activateSubagentAliases(t, server.URL, agentB.Agent.ID, "rev-b",
		map[string]uuid.UUID{"a": agentA.Agent.ID, "c": agentC.Agent.ID})

	// Q10 request_id collision: a tenant request on the target agent already
	// owns "sub:<wait id>"; the child uses a random suffix and never reuses it.
	t.Setenv("CONTROL_SUBAGENT_MAX_DEPTH", "5")
	t.Setenv("CONTROL_SUBAGENT_MAX_FANOUT", "8")
	t.Setenv("CONTROL_SUBAGENT_MAX_CALLS", "32")
	t.Setenv("CONTROL_SUBAGENT_MAX_DURATION", "1h")
	parentCollision := createSubagentParent(t, ctx, db, conn, agentA.Agent.ID, "collision-parent", "default", 600)
	collisionWaitID := domain.SubagentWaitID(parentCollision.ID, "p-collide")
	tenantOwned, created, err := db.CreateRequest(ctx, "integration", agentB.Agent.ID,
		"sub:"+collisionWaitID.String(), "default", "tenant owned request")
	if err != nil || !created {
		t.Fatalf("seed colliding tenant request created=%v err=%v", created, err)
	}
	observePending(t, ctx, db, conn, parentCollision.ID, 600,
		subagentPending("p-collide", "b", "collision child prompt"))
	waitCollide := loadSubagentWait(t, ctx, conn, collisionWaitID)
	if waitCollide.State != "open" || !waitCollide.ChildRequestID.Valid {
		t.Fatalf("collision wait = %+v", waitCollide)
	}
	collisionChildID := waitCollide.ChildRequestID.UUID
	collisionChild := loadSubagentChild(t, ctx, conn, collisionChildID)
	prefix := "sub:" + collisionWaitID.String() + ":"
	if collisionChild.ID == tenantOwned.ID || !strings.HasPrefix(collisionChild.RequestID, prefix) ||
		len(collisionChild.RequestID) <= len(prefix) {
		t.Fatalf("collision child request = %+v want suffix prefix %q", collisionChild, prefix)
	}
	// The tenant-owned request is untouched.
	var tenantOwnedPrompt string
	if err := conn.QueryRow(ctx, `SELECT prompt FROM vela.agent_requests WHERE id=$1`, tenantOwned.ID).Scan(&tenantOwnedPrompt); err != nil ||
		tenantOwnedPrompt != "tenant owned request" {
		t.Fatalf("tenant-owned request mutated: %q err=%v", tenantOwnedPrompt, err)
	}

	// Cycle: child B tries to call root agent A (present in child call_path).
	admitSubagentChild(t, ctx, conn, collisionChildID, 601)
	observePending(t, ctx, db, conn, collisionChildID, 601,
		subagentPending("p-cycle", "a", "cycle back to root"))
	if code := waitErrorCode(t, loadSubagentWait(t, ctx, conn, domain.SubagentWaitID(collisionChildID, "p-cycle"))); code != "cycle" {
		t.Fatalf("cycle code = %q, want cycle", code)
	}
	if countSubagentChildren(t, ctx, conn, collisionChildID) != 0 {
		t.Fatal("cycle created a grandchild request")
	}

	// Depth: max depth 1 allows A->B but rejects B->C.
	t.Setenv("CONTROL_SUBAGENT_MAX_DEPTH", "1")
	parentDepth := createSubagentParent(t, ctx, db, conn, agentA.Agent.ID, "depth-parent", "default", 610)
	observePending(t, ctx, db, conn, parentDepth.ID, 610, subagentPending("p-depth-child", "b", "depth one"))
	depthWait := loadSubagentWait(t, ctx, conn, domain.SubagentWaitID(parentDepth.ID, "p-depth-child"))
	if depthWait.State != "open" || !depthWait.ChildRequestID.Valid {
		t.Fatalf("depth1 child wait = %+v", depthWait)
	}
	depthChildID := depthWait.ChildRequestID.UUID
	depthChild := loadSubagentChild(t, ctx, conn, depthChildID)
	if depthChild.CallDepth != 1 || depthChild.CallPath != "{"+agentA.Agent.ID.String()+"}" {
		t.Fatalf("depth1 child = %+v", depthChild)
	}
	admitSubagentChild(t, ctx, conn, depthChildID, 611)
	observePending(t, ctx, db, conn, depthChildID, 611, subagentPending("p-depth-grand", "c", "too deep"))
	if code := waitErrorCode(t, loadSubagentWait(t, ctx, conn, domain.SubagentWaitID(depthChildID, "p-depth-grand"))); code != "depth_exceeded" {
		t.Fatalf("depth exceeded code = %q, want depth_exceeded", code)
	}
	if countSubagentChildren(t, ctx, conn, depthChildID) != 0 {
		t.Fatal("depth exceeded created a grandchild request")
	}

	// Fanout: max fanout 1 allows one active child per parent; a parallel
	// second pending in the same observation is rejected as budget_exceeded.
	t.Setenv("CONTROL_SUBAGENT_MAX_DEPTH", "5")
	t.Setenv("CONTROL_SUBAGENT_MAX_FANOUT", "1")
	t.Setenv("CONTROL_SUBAGENT_MAX_CALLS", "32")
	parentFanout := createSubagentParent(t, ctx, db, conn, agentA.Agent.ID, "fanout-parent", "default", 620)
	observePending(t, ctx, db, conn, parentFanout.ID, 620,
		subagentPending("p-fanout-1", "b", "fanout one"),
		subagentPending("p-fanout-2", "b", "fanout two"))
	waitFanout1 := loadSubagentWait(t, ctx, conn, domain.SubagentWaitID(parentFanout.ID, "p-fanout-1"))
	if waitFanout1.State != "open" || !waitFanout1.ChildRequestID.Valid {
		t.Fatalf("first fanout wait = %+v", waitFanout1)
	}
	waitFanout2 := loadSubagentWait(t, ctx, conn, domain.SubagentWaitID(parentFanout.ID, "p-fanout-2"))
	if code := waitErrorCode(t, waitFanout2); code != "budget_exceeded" {
		t.Fatalf("fanout second code = %q, want budget_exceeded", code)
	}
	if countSubagentChildren(t, ctx, conn, parentFanout.ID) != 1 {
		t.Fatal("fanout limit created more than one child")
	}

	// Total call-tree budget: max calls 1. A->B consumes the tree budget; B's
	// own child call inherits the same root budget and is rejected.
	t.Setenv("CONTROL_SUBAGENT_MAX_FANOUT", "8")
	t.Setenv("CONTROL_SUBAGENT_MAX_CALLS", "1")
	parentCalls := createSubagentParent(t, ctx, db, conn, agentA.Agent.ID, "calls-parent", "default", 630)
	observePending(t, ctx, db, conn, parentCalls.ID, 630, subagentPending("p-calls-child", "b", "call budget child"))
	callWait := loadSubagentWait(t, ctx, conn, domain.SubagentWaitID(parentCalls.ID, "p-calls-child"))
	if callWait.State != "open" || !callWait.ChildRequestID.Valid {
		t.Fatalf("call budget child wait = %+v", callWait)
	}
	callChildID := callWait.ChildRequestID.UUID
	admitSubagentChild(t, ctx, conn, callChildID, 631)
	observePending(t, ctx, db, conn, callChildID, 631, subagentPending("p-calls-grand", "c", "over tree budget"))
	if code := waitErrorCode(t, loadSubagentWait(t, ctx, conn, domain.SubagentWaitID(callChildID, "p-calls-grand"))); code != "budget_exceeded" {
		t.Fatalf("tree call budget code = %q, want budget_exceeded", code)
	}
	if countSubagentChildren(t, ctx, conn, callChildID) != 0 {
		t.Fatal("tree budget exceeded created a grandchild")
	}
	// A parallel second child on the root also sees the exhausted tree budget.
	parentCalls2 := createSubagentParent(t, ctx, db, conn, agentA.Agent.ID, "calls-parent-2", "default", 632)
	// rootCalls is a fresh tree, so this one succeeds once; the second pending
	// then hits the total-calls limit.
	observePending(t, ctx, db, conn, parentCalls2.ID, 632,
		subagentPending("p-calls-a", "b", "tree one"),
		subagentPending("p-calls-b", "b", "tree two"))
	if loadSubagentWait(t, ctx, conn, domain.SubagentWaitID(parentCalls2.ID, "p-calls-a")).State != "open" {
		t.Fatal("first tree call was not dispatched")
	}
	if code := waitErrorCode(t, loadSubagentWait(t, ctx, conn, domain.SubagentWaitID(parentCalls2.ID, "p-calls-b"))); code != "budget_exceeded" {
		t.Fatalf("second tree call code = %q, want budget_exceeded", code)
	}

	// Duration budget: the deadline is anchored at the root request creation
	// time and inherited by descendants.
	t.Setenv("CONTROL_SUBAGENT_MAX_CALLS", "32")
	t.Setenv("CONTROL_SUBAGENT_MAX_DURATION", "1ms")
	parentDuration := createSubagentParent(t, ctx, db, conn, agentA.Agent.ID, "duration-parent", "default", 640)
	time.Sleep(5 * time.Millisecond)
	observePending(t, ctx, db, conn, parentDuration.ID, 640,
		subagentPending("p-duration", "b", "after tree deadline"))
	if code := waitErrorCode(t, loadSubagentWait(t, ctx, conn, domain.SubagentWaitID(parentDuration.ID, "p-duration"))); code != "budget_exceeded" {
		t.Fatalf("duration budget code = %q, want budget_exceeded", code)
	}

	// Concurrent open attempts for the same pending id are safe: one wait,
	// one child, one outbox event.
	t.Setenv("CONTROL_SUBAGENT_MAX_DURATION", "1h")
	parentConcurrent := createSubagentParent(t, ctx, db, conn, agentA.Agent.ID, "concurrent-parent", "default", 650)
	issued := dbClock(t, ctx, conn)
	var wg sync.WaitGroup
	errs := make(chan error, 2)
	for i := 0; i < 2; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, obsErr := db.ObserveRequest(ctx, domain.RequestObservation{
				RequestID: parentConcurrent.ID, SubmissionID: 650, IssuedAt: issued,
				RuntimeState:  "interrupted",
				PendingInputs: []domain.PendingInput{subagentPending("p-concurrent", "b", "concurrent child")},
			})
			errs <- obsErr
		}()
	}
	wg.Wait()
	close(errs)
	for obsErr := range errs {
		if obsErr != nil {
			t.Fatal(obsErr)
		}
	}
	concurrentWaitID := domain.SubagentWaitID(parentConcurrent.ID, "p-concurrent")
	concurrentWait := loadSubagentWait(t, ctx, conn, concurrentWaitID)
	if concurrentWait.State != "open" || !concurrentWait.ChildRequestID.Valid {
		t.Fatalf("concurrent wait = %+v", concurrentWait)
	}
	if countSubagentChildren(t, ctx, conn, parentConcurrent.ID) != 1 {
		t.Fatalf("concurrent open created %d children", countSubagentChildren(t, ctx, conn, parentConcurrent.ID))
	}
	if countSubagentOutbox(t, ctx, conn, concurrentWait.ChildRequestID.UUID) != 1 {
		t.Fatal("concurrent open created duplicate outbox events")
	}
}

type subagentDeliveryRuntime struct {
	mu      sync.Mutex
	inputs  []actor.InputRequest
	targets []int64
	onInput func()
}

func (r *subagentDeliveryRuntime) Ready(context.Context) error { return nil }
func (r *subagentDeliveryRuntime) Submit(context.Context, string, string, string) (actor.Submission, error) {
	return actor.Submission{}, errors.New("not used")
}
func (r *subagentDeliveryRuntime) Query(context.Context, int64) (json.RawMessage, string, error) {
	return json.RawMessage(`{"status":"done","answerEntry":{"model":[{"provider":"p","model":"m","content":[{"type":"text","text":"parent done"}]}]}}`), "done", nil
}
func (r *subagentDeliveryRuntime) Input(_ context.Context, submissionID int64, input actor.InputRequest) (actor.InputResult, error) {
	r.mu.Lock()
	r.inputs = append(r.inputs, input)
	r.targets = append(r.targets, submissionID)
	hook := r.onInput
	r.mu.Unlock()
	if hook != nil {
		hook()
	}
	return actor.InputResult{SubmissionID: submissionID, InputID: "in-sub", Accepted: true}, nil
}
func (r *subagentDeliveryRuntime) inputsSnapshot() []actor.InputRequest {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]actor.InputRequest(nil), r.inputs...)
}

func TestSubagentChildSettlementDeliveryAndCancellationCascade(t *testing.T) {
	ctx, db, conn := setupNotifyTest(t)
	clearSubagentEnv(t)
	server := newConfigRevisionServer(t, ctx, db, nil, nil)
	agentA := register(t, server.URL, "integration", "subagent-settle-a")
	agentB := register(t, server.URL, "integration", "subagent-settle-b")
	activateSubagentAliases(t, server.URL, agentA.Agent.ID, "rev-a",
		map[string]uuid.UUID{"analyst": agentB.Agent.ID})
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))

	// Parent wait result path: child completes -> parent wait resolved with
	// output/usage -> WaitDeliverer injects /input kind:"result" -> parent done.
	parent := createSubagentParent(t, ctx, db, conn, agentA.Agent.ID, "settle-result-parent", "default", 700)
	observePending(t, ctx, db, conn, parent.ID, 700,
		subagentPending("p-result", "analyst", "do the work"))
	parentWaitID := domain.SubagentWaitID(parent.ID, "p-result")
	parentWait := loadSubagentWait(t, ctx, conn, parentWaitID)
	if parentWait.State != "open" || !parentWait.ChildRequestID.Valid {
		t.Fatalf("result parent wait = %+v", parentWait)
	}
	childID := parentWait.ChildRequestID.UUID
	admitSubagentChild(t, ctx, conn, childID, 701)
	if err := db.SettleRequest(ctx, domain.SettleRequestInput{
		ID: childID, Status: "completed",
		Result: json.RawMessage(`{"status":"done","answerEntry":{"model":[{"provider":"p","model":"m","content":[{"type":"text","text":"42"}]}]},"usage":[{"model":"m","inputTokens":3,"outputTokens":4}]}`),
	}); err != nil {
		t.Fatal(err)
	}
	parentWait = loadSubagentWait(t, ctx, conn, parentWaitID)
	if parentWait.State != "resolved" || !parentWait.ResolutionKind.Valid || parentWait.ResolutionKind.String != "result" ||
		!parentWait.ResolutionSource.Valid || parentWait.ResolutionSource.String != "subagent" ||
		!parentWait.ResolvedBy.Valid || parentWait.ResolvedBy.String != childID.String() {
		t.Fatalf("parent wait after child completion = %+v", parentWait)
	}
	var resultPayload struct {
		Output string          `json:"output"`
		Usage  json.RawMessage `json:"usage"`
	}
	if err := json.Unmarshal(parentWait.Resolution, &resultPayload); err != nil ||
		resultPayload.Output != "42" || len(resultPayload.Usage) == 0 {
		t.Fatalf("parent wait result payload = %s err=%v", parentWait.Resolution, err)
	}

	runtime := &subagentDeliveryRuntime{}
	deliverer := &worker.WaitDeliverer{
		Store: db, Handlers: worker.NewResolutionHandlers(db, fixedResolver{runtime}, nil, logger),
		Logger: logger, MaxAttempts: 5, Lease: time.Minute,
	}
	if err := deliverer.Once(ctx); err != nil {
		t.Fatal(err)
	}
	inputs := runtime.inputsSnapshot()
	if len(inputs) != 1 {
		t.Fatalf("runtime inputs = %+v, want 1", inputs)
	}
	if inputs[0].Kind != "result" || inputs[0].Target != "p-result" ||
		inputs[0].IdempotencyKey != "cpw:"+parentWaitID.String() {
		t.Fatalf("delivered result input = %+v", inputs[0])
	}
	var deliveredPayload struct {
		Output string `json:"output"`
	}
	if err := json.Unmarshal(inputs[0].Payload, &deliveredPayload); err != nil || deliveredPayload.Output != "42" {
		t.Fatalf("delivered payload = %s err=%v", inputs[0].Payload, err)
	}
	if wait := loadSubagentWait(t, ctx, conn, parentWaitID); wait.State != "accepted" {
		t.Fatalf("parent wait after delivery = %+v", wait)
	}
	reconciler := &worker.Reconciler{Store: db, Resolver: fixedResolver{runtime}, Interval: 10 * time.Millisecond, Logger: logger}
	runCtx, stopReconciler := context.WithCancel(ctx)
	defer stopReconciler()
	go func() { _ = reconciler.Run(runCtx) }()
	eventually(t, 3*time.Second, func() bool {
		current, err := db.GetRequestByID(ctx, parent.ID)
		return err == nil && current.Status == "completed"
	})
	stopReconciler()
	parentWait = loadSubagentWait(t, ctx, conn, parentWaitID)
	if parentWait.State != "accepted" || !parentWait.ClearedAt.Valid || len(parentWait.Resolution) != 0 {
		t.Fatalf("parent wait after parent completed = %+v", parentWait)
	}

	// Child failed without cancel intent -> parent error code failed.
	parentFail := createSubagentParent(t, ctx, db, conn, agentA.Agent.ID, "settle-fail-parent", "default", 710)
	observePending(t, ctx, db, conn, parentFail.ID, 710,
		subagentPending("p-fail", "analyst", "will fail"))
	failWait := loadSubagentWait(t, ctx, conn, domain.SubagentWaitID(parentFail.ID, "p-fail"))
	admitSubagentChild(t, ctx, conn, failWait.ChildRequestID.UUID, 711)
	if err := db.SettleRequest(ctx, domain.SettleRequestInput{
		ID: failWait.ChildRequestID.UUID, Status: "failed",
		Result: json.RawMessage(`{"status":"unanswered","reason":"boom"}`), LastError: "child blew up",
	}); err != nil {
		t.Fatal(err)
	}
	failParentWait := loadSubagentWait(t, ctx, conn, domain.SubagentWaitID(parentFail.ID, "p-fail"))
	if code := waitErrorCode(t, failParentWait); code != "failed" {
		t.Fatalf("failed child parent code = %q, want failed", code)
	}
	var failError struct {
		Code    string `json:"code"`
		Message string `json:"message"`
	}
	if err := json.Unmarshal(failParentWait.Resolution, &failError); err != nil ||
		failError.Code != "failed" || failError.Message != "child blew up" {
		t.Fatalf("failed parent payload = %s err=%v", failParentWait.Resolution, err)
	}
	errorRuntime := &subagentDeliveryRuntime{}
	errorDeliverer := &worker.WaitDeliverer{
		Store: db, Handlers: worker.NewResolutionHandlers(db, fixedResolver{errorRuntime}, nil, logger),
		Logger: logger, MaxAttempts: 5, Lease: time.Minute,
	}
	if err := errorDeliverer.Once(ctx); err != nil {
		t.Fatal(err)
	}
	errorInputs := errorRuntime.inputsSnapshot()
	if len(errorInputs) != 1 || errorInputs[0].Kind != "error" || errorInputs[0].Target != "p-fail" ||
		errorInputs[0].IdempotencyKey != "cpw:"+domain.SubagentWaitID(parentFail.ID, "p-fail").String() {
		t.Fatalf("delivered error input = %+v", errorInputs)
	}
	var deliveredError struct {
		Code    string `json:"code"`
		Message string `json:"message"`
	}
	if err := json.Unmarshal(errorInputs[0].Payload, &deliveredError); err != nil ||
		deliveredError.Code != "failed" || deliveredError.Message != "child blew up" {
		t.Fatalf("delivered error payload = %s err=%v", errorInputs[0].Payload, err)
	}
	if wait := loadSubagentWait(t, ctx, conn, domain.SubagentWaitID(parentFail.ID, "p-fail")); wait.State != "accepted" {
		t.Fatalf("failed parent wait after delivery = %+v", wait)
	}

	// Child cancelled (cancel intent set) -> parent error code cancelled.
	parentCancelChild := createSubagentParent(t, ctx, db, conn, agentA.Agent.ID, "settle-cancel-child-parent", "default", 720)
	observePending(t, ctx, db, conn, parentCancelChild.ID, 720,
		subagentPending("p-cancel-child", "analyst", "will be cancelled"))
	cancelChildWait := loadSubagentWait(t, ctx, conn, domain.SubagentWaitID(parentCancelChild.ID, "p-cancel-child"))
	admitSubagentChild(t, ctx, conn, cancelChildWait.ChildRequestID.UUID, 721)
	if _, err := conn.Exec(ctx, `UPDATE vela.agent_requests SET cancel_requested_at=clock_timestamp(), cancel_reason='cancelled_child' WHERE id=$1`,
		cancelChildWait.ChildRequestID.UUID); err != nil {
		t.Fatal(err)
	}
	if err := db.SettleRequest(ctx, domain.SettleRequestInput{
		ID: cancelChildWait.ChildRequestID.UUID, Status: "failed",
		Result: json.RawMessage(`{"status":"unanswered","reason":"aborted"}`), LastError: "cancelled",
	}); err != nil {
		t.Fatal(err)
	}
	cancelledParentWait := loadSubagentWait(t, ctx, conn, domain.SubagentWaitID(parentCancelChild.ID, "p-cancel-child"))
	if code := waitErrorCode(t, cancelledParentWait); code != "cancelled" {
		t.Fatalf("cancelled child parent code = %q, want cancelled", code)
	}

	// Parent wait void cascades cancel intent to the child; the canceler
	// settles the queued child and never re-opens the parent wait.
	parentVoid := createSubagentParent(t, ctx, db, conn, agentA.Agent.ID, "void-parent", "default", 730)
	observePending(t, ctx, db, conn, parentVoid.ID, 730,
		subagentPending("p-void", "analyst", "void child"))
	voidWaitID := domain.SubagentWaitID(parentVoid.ID, "p-void")
	voidWait := loadSubagentWait(t, ctx, conn, voidWaitID)
	voidChildID := voidWait.ChildRequestID.UUID
	if ok, err := db.VoidWait(ctx, voidWaitID, "cancel"); err != nil || !ok {
		t.Fatalf("void wait ok=%v err=%v", ok, err)
	}
	var childCancelAt pgtype.Timestamptz
	var childCancelReason pgtype.Text
	if err := conn.QueryRow(ctx, `SELECT cancel_requested_at, cancel_reason FROM vela.agent_requests WHERE id=$1`, voidChildID).
		Scan(&childCancelAt, &childCancelReason); err != nil ||
		!childCancelAt.Valid || !childCancelReason.Valid || childCancelReason.String != "parent_wait_void" {
		t.Fatalf("void child cancel = %+v/%+v err=%v", childCancelAt, childCancelReason, err)
	}
	canceler := &worker.Canceler{Store: db, Logger: logger, Batch: 20}
	if err := canceler.Once(ctx); err != nil {
		t.Fatal(err)
	}
	voidChild := loadSubagentChild(t, ctx, conn, voidChildID)
	if voidChild.Status != "failed" {
		t.Fatalf("void child after canceler status=%q", voidChild.Status)
	}
	if wait := loadSubagentWait(t, ctx, conn, voidWaitID); wait.State != "void" || !wait.ClearedAt.Valid {
		t.Fatalf("void wait after child cancellation = %+v", wait)
	}

	// Parent wait timeout resolves error expired and writes cancel intent; the
	// canceler settles the child without overwriting the expired parent wait.
	parentTimeout := createSubagentParent(t, ctx, db, conn, agentA.Agent.ID, "timeout-parent", "default", 740)
	observePending(t, ctx, db, conn, parentTimeout.ID, 740,
		subagentPending("p-timeout", "analyst", "timeout child"))
	timeoutWaitID := domain.SubagentWaitID(parentTimeout.ID, "p-timeout")
	timeoutWait := loadSubagentWait(t, ctx, conn, timeoutWaitID)
	timeoutChildID := timeoutWait.ChildRequestID.UUID
	if _, err := conn.Exec(ctx, `UPDATE vela.request_waits
		SET deadline_at=clock_timestamp()-interval '1 minute' WHERE id=$1`, timeoutWaitID); err != nil {
		t.Fatal(err)
	}
	if err := (&worker.WaitTimeoutScanner{Store: db, Logger: logger, Batch: 20}).Once(ctx); err != nil {
		t.Fatal(err)
	}
	if err := canceler.Once(ctx); err != nil {
		t.Fatal(err)
	}
	expiredParentWait := loadSubagentWait(t, ctx, conn, timeoutWaitID)
	if expiredParentWait.State != "resolved" || expiredParentWait.ResolutionKind.String != "error" ||
		expiredParentWait.ResolutionSource.String != "timeout" {
		t.Fatalf("expired parent wait = %+v", expiredParentWait)
	}
	if code := waitErrorCode(t, expiredParentWait); code != "expired" {
		t.Fatalf("expired parent code = %q, want expired", code)
	}
	if child := loadSubagentChild(t, ctx, conn, timeoutChildID); child.Status != "failed" {
		t.Fatalf("timeout child status=%q", child.Status)
	}

	// Parent terminal settlement cascades cancel intent to children and voids
	// its wait; the canceler settles the queued child (no orphan children).
	parentTerminal := createSubagentParent(t, ctx, db, conn, agentA.Agent.ID, "terminal-parent", "default", 750)
	observePending(t, ctx, db, conn, parentTerminal.ID, 750,
		subagentPending("p-terminal", "analyst", "terminal child"))
	terminalWaitID := domain.SubagentWaitID(parentTerminal.ID, "p-terminal")
	terminalWait := loadSubagentWait(t, ctx, conn, terminalWaitID)
	terminalChildID := terminalWait.ChildRequestID.UUID
	if err := db.SettleRequest(ctx, domain.SettleRequestInput{
		ID: parentTerminal.ID, Status: "failed",
		Result: json.RawMessage(`{"status":"unanswered","reason":"aborted"}`), LastError: "parent cancelled",
	}); err != nil {
		t.Fatal(err)
	}
	if err := canceler.Once(ctx); err != nil {
		t.Fatal(err)
	}
	if wait := loadSubagentWait(t, ctx, conn, terminalWaitID); wait.State != "void" || !wait.ClearedAt.Valid {
		t.Fatalf("terminal parent wait = %+v", wait)
	}
	if child := loadSubagentChild(t, ctx, conn, terminalChildID); child.Status != "failed" {
		t.Fatalf("terminal child status=%q", child.Status)
	}
	var openChildren int
	if err := conn.QueryRow(ctx, `SELECT count(*) FROM vela.agent_requests
		WHERE root_request_id=$1 AND origin='subagent' AND status IN ('queued','admitted')`,
		parentTerminal.ID).Scan(&openChildren); err != nil || openChildren != 0 {
		t.Fatalf("orphan children after parent termination = %d err=%v", openChildren, err)
	}
}

func TestSubagentAPIParentViewAndOutboxDispatch(t *testing.T) {
	ctx, db, conn := setupNotifyTest(t)
	clearSubagentEnv(t)
	server := newConfigRevisionServer(t, ctx, db, nil, nil)
	agentA := register(t, server.URL, "integration", "subagent-api-a")
	agentB := register(t, server.URL, "integration", "subagent-api-b")
	activateSubagentAliases(t, server.URL, agentA.Agent.ID, "rev-a",
		map[string]uuid.UUID{"analyst": agentB.Agent.ID})
	parent := createSubagentParent(t, ctx, db, conn, agentA.Agent.ID, "api-parent", "agg-x", 800)
	observePending(t, ctx, db, conn, parent.ID, 800,
		subagentPending("p-api", "analyst", "api child prompt"))
	waitID := domain.SubagentWaitID(parent.ID, "p-api")
	wait := loadSubagentWait(t, ctx, conn, waitID)
	if wait.State != "open" || !wait.ChildRequestID.Valid {
		t.Fatalf("api parent wait = %+v", wait)
	}
	childID := wait.ChildRequestID.UUID
	child := loadSubagentChild(t, ctx, conn, childID)
	if child.AggregateID != "agg-x" || child.AgentID != agentB.Agent.ID {
		t.Fatalf("api child = %+v", child)
	}

	status, body := rawGet(t, server.URL, "/v1/requests/"+parent.ID.String(), testAPIToken)
	if status != 200 {
		t.Fatalf("parent detail status=%d body=%s", status, body)
	}
	var parentView struct {
		Request struct {
			Waiting       bool `json:"waiting"`
			PendingInputs []struct {
				ID             string    `json:"id"`
				Kind           string    `json:"kind"`
				ChildRequestID uuid.UUID `json:"childRequestId"`
			} `json:"pendingInputs"`
		} `json:"request"`
	}
	decodeBody(t, body, &parentView)
	if !parentView.Request.Waiting || len(parentView.Request.PendingInputs) != 1 ||
		parentView.Request.PendingInputs[0].ID != "p-api" ||
		parentView.Request.PendingInputs[0].Kind != "subagent_call" ||
		parentView.Request.PendingInputs[0].ChildRequestID != childID {
		t.Fatalf("parent view = %s", body)
	}
	status, childBody := rawGet(t, server.URL, "/v1/requests/"+childID.String(), testAPIToken)
	if status != 200 {
		t.Fatalf("child detail status=%d body=%s", status, childBody)
	}
	var childView struct {
		Request struct {
			ParentRequestID *uuid.UUID `json:"parentRequestId"`
			RequestID       string     `json:"requestId"`
			AggregateID     string     `json:"aggregateId"`
			AgentID         uuid.UUID  `json:"agentId"`
		} `json:"request"`
	}
	decodeBody(t, childBody, &childView)
	if childView.Request.ParentRequestID == nil || *childView.Request.ParentRequestID != parent.ID ||
		childView.Request.RequestID != "sub:"+waitID.String() ||
		childView.Request.AggregateID != "agg-x" || childView.Request.AgentID != agentB.Agent.ID {
		t.Fatalf("child view = %s", childBody)
	}

	// Child flows through the normal outbox -> Redis stream -> dispatcher path.
	if countSubagentOutbox(t, ctx, conn, childID) != 1 {
		t.Fatal("child outbox event missing")
	}
	redisStream, err := stream.Open(ctx, testRedisAddr, "", 0, "test:subagent:requests", "test-subagents", "worker")
	if err != nil {
		t.Fatal(err)
	}
	defer redisStream.Close()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	runCtx, stop := context.WithCancel(ctx)
	defer stop()
	go func() {
		_ = (&worker.Relay{Store: db, Stream: redisStream, Interval: 10 * time.Millisecond, Logger: logger}).Run(runCtx)
	}()
	go func() {
		_ = (&worker.Dispatcher{
			Store: db, Stream: redisStream, Resolver: routedResolver{db},
			MinIdle: 100 * time.Millisecond, Logger: logger,
		}).Run(runCtx)
	}()
	eventually(t, 5*time.Second, func() bool {
		current, err := db.GetRequestByID(ctx, childID)
		return err == nil && current.Status == "admitted" && current.ActorSubmissionID != nil
	})
	stop()
	admitted := loadSubagentChild(t, ctx, conn, childID)
	if admitted.Status != "admitted" || admitted.AgentID != agentB.Agent.ID || admitted.Origin != "subagent" {
		t.Fatalf("dispatched child = %+v", admitted)
	}

	// Parent still waiting with its pending input until the child settles.
	status, body = rawGet(t, server.URL, "/v1/requests/"+parent.ID.String(), testAPIToken)
	if status != 200 || !strings.Contains(string(body), `"waiting":true`) {
		t.Fatalf("parent view after child dispatch status=%d body=%s", status, body)
	}
}
