//go:build integration

package integration

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/actor"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/ai-hermes/vela/control-plane/internal/store"
	"github.com/ai-hermes/vela/control-plane/internal/worker"
	"github.com/ai-hermes/vela/control-plane/migrations"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
)

type waitRow struct {
	ID               uuid.UUID
	State            string
	ResolutionKind   pgtype.Text
	ResolutionSource pgtype.Text
	Resolution       []byte
	Display          []byte
	ClearedAt        pgtype.Timestamptz
	DeadlineAt       time.Time
	ResolutionKey    pgtype.Text
	ResolutionHash   pgtype.Text
	ResolvedBy       pgtype.Text
}

func createAdmittedRequest(t *testing.T, ctx context.Context, db *store.Store, conn *pgx.Conn, requestID string, submissionID int64) domain.Request {
	t.Helper()
	agentID, err := db.DefaultAgent(ctx, "integration")
	if err != nil {
		t.Fatal(err)
	}
	request, created, err := db.CreateRequest(ctx, "integration", agentID, requestID, "default", "hello")
	if err != nil || !created {
		t.Fatalf("create request: created=%v err=%v", created, err)
	}
	if _, err := conn.Exec(ctx,
		`UPDATE vela.agent_requests SET status='admitted', actor_submission_id=$2 WHERE id=$1`,
		request.ID, submissionID); err != nil {
		t.Fatal(err)
	}
	current, err := db.GetRequestByID(ctx, request.ID)
	if err != nil {
		t.Fatal(err)
	}
	return current
}

func getWaitByPending(t *testing.T, ctx context.Context, conn *pgx.Conn, requestID uuid.UUID, pendingID string) (waitRow, error) {
	t.Helper()
	var row waitRow
	err := conn.QueryRow(ctx, `SELECT id, state, resolution_kind, resolution_source, resolution, display,
		cleared_at, deadline_at, resolution_key, resolution_hash, resolved_by
		FROM vela.request_waits WHERE request_uuid=$1 AND pending_id=$2`, requestID, pendingID).Scan(
		&row.ID, &row.State, &row.ResolutionKind, &row.ResolutionSource, &row.Resolution,
		&row.Display, &row.ClearedAt, &row.DeadlineAt, &row.ResolutionKey, &row.ResolutionHash, &row.ResolvedBy)
	return row, err
}

func displayHasArguments(display []byte) bool {
	var value map[string]any
	if err := json.Unmarshal(display, &value); err != nil {
		return false
	}
	arguments, ok := value["arguments"]
	return ok && arguments != nil
}

func int64Ptr(value int64) *int64 { return &value }

func insertSubmissionWait(t *testing.T, ctx context.Context, conn *pgx.Conn, request domain.Request, pendingID, kind, display string, deadline time.Time) uuid.UUID {
	t.Helper()
	var id uuid.UUID
	if err := conn.QueryRow(ctx, `INSERT INTO vela.request_waits
		(tenant_id, agent_id, subject_type, request_uuid, submission_id, pending_id, kind, name, display, state, deadline_at)
		VALUES ($1, $2, 'submission_input', $3, $4, $5, $6, $6, $7::jsonb, 'open', $8)
		RETURNING id`,
		request.TenantID, request.AgentID, request.ID, *request.ActorSubmissionID,
		pendingID, kind, display, deadline).Scan(&id); err != nil {
		t.Fatal(err)
	}
	return id
}

func insertSubagentChild(t *testing.T, ctx context.Context, conn *pgx.Conn, parent domain.Request, requestID string, parentWaitID uuid.UUID, status string, submissionID int64, cancelRequested bool) uuid.UUID {
	t.Helper()
	id := uuid.New()
	var submission any
	if submissionID > 0 {
		submission = submissionID
	}
	if _, err := conn.Exec(ctx, `INSERT INTO vela.agent_requests
		(id, tenant_id, harness_id, request_id, prompt, prompt_hash, status, actor_submission_id,
		 agent_id, binding_id, aggregate_id, origin, parent_request_id, root_request_id,
		 parent_wait_id, call_depth, call_path, cancel_requested_at, cancel_reason)
		VALUES ($1, $2, $3, $4, 'child prompt', 'child-hash', $5, $6,
		 $7, $8, $9, 'subagent', $10, $10, $11, 1, ARRAY[$7::uuid],
		 CASE WHEN $12::boolean THEN clock_timestamp() ELSE NULL END,
		 CASE WHEN $12::boolean THEN 'published' ELSE NULL END)`,
		id, parent.TenantID, parent.HarnessID, requestID, status, submission,
		parent.AgentID, parent.BindingID, parent.AggregateID, parent.ID, parentWaitID, cancelRequested); err != nil {
		t.Fatal(err)
	}
	return id
}

func insertQueuedWait(t *testing.T, ctx context.Context, conn *pgx.Conn, request domain.Request, pendingID, kind, display string) uuid.UUID {
	t.Helper()
	var id uuid.UUID
	if err := conn.QueryRow(ctx, `INSERT INTO vela.request_waits
		(tenant_id, agent_id, subject_type, request_uuid, submission_id, pending_id, kind, name, display, state, deadline_at)
		VALUES ($1, $2, 'submission_input', $3, 999, $4, $5, $5, $6::jsonb, 'open', clock_timestamp() + interval '1 hour')
		RETURNING id`,
		request.TenantID, request.AgentID, request.ID, pendingID, kind, display).Scan(&id); err != nil {
		t.Fatal(err)
	}
	return id
}

func TestRequestWaitsMigrationAndConstraints(t *testing.T) {
	ctx, db, conn := setupNotifyTest(t)
	request := createAdmittedRequest(t, ctx, db, conn, "waits-constraints", 71)
	var version int
	if err := conn.QueryRow(ctx, `SELECT max(version) FROM vela.schema_migrations`).Scan(&version); err != nil {
		t.Fatal(err)
	}
	if version != migrations.Version {
		t.Fatalf("schema version = %d, want %d", version, migrations.Version)
	}

	// Preserve 003 route/payload immutability.
	if _, err := conn.Exec(ctx, `UPDATE vela.agent_requests SET prompt='changed' WHERE id=$1`, request.ID); err == nil ||
		!strings.Contains(err.Error(), "immutable") {
		t.Fatalf("prompt update error = %v, want immutable", err)
	}
	// Tenant/agent consistency: a wait cannot point at another agent's request.
	var otherAgent uuid.UUID
	if err := conn.QueryRow(ctx, `INSERT INTO vela.agents (id, tenant_id, name) VALUES (gen_random_uuid(), 'integration', 'other-agent') RETURNING id`).Scan(&otherAgent); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.Exec(ctx, `INSERT INTO vela.request_waits
		(tenant_id, agent_id, subject_type, request_uuid, submission_id, pending_id, kind, state, deadline_at)
		VALUES ('integration', $1, 'submission_input', $2, 71, 'bad-agent', 'tool_approval', 'open', clock_timestamp() + interval '1 hour')`,
		otherAgent, request.ID); err == nil {
		t.Fatal("tenant/agent-scoped wait FK did not reject a mismatched agent")
	}

	// Unique pending id per (request_uuid, pending_id).
	waitDeadline := time.Now().Add(time.Hour)
	parentWait := insertSubmissionWait(t, ctx, conn, request, "sub-1", "subagent_call",
		`{"id":"sub-1","kind":"subagent_call","name":"call_agent"}`, waitDeadline)
	if _, err := conn.Exec(ctx, `INSERT INTO vela.request_waits
		(tenant_id, agent_id, subject_type, request_uuid, submission_id, pending_id, kind, state, deadline_at)
		VALUES ($1, $2, 'submission_input', $3, 71, 'sub-1', 'subagent_call', 'open', $4)`,
		request.TenantID, request.AgentID, request.ID, waitDeadline); err == nil {
		t.Fatal("duplicate (request_uuid, pending_id) wait was accepted")
	}

	// Call-tree columns are immutable and cancel_requested_at is one-way.
	child := insertSubagentChild(t, ctx, conn, request, "waits-child", parentWait, "admitted", 72, false)
	if _, err := conn.Exec(ctx, `UPDATE vela.agent_requests SET call_depth=2 WHERE id=$1`, child); err == nil ||
		!strings.Contains(err.Error(), "call tree is immutable") {
		t.Fatalf("call tree update error = %v, want immutable", err)
	}
	if _, err := conn.Exec(ctx, `UPDATE vela.agent_requests SET cancel_requested_at=clock_timestamp(), cancel_reason='test' WHERE id=$1`, child); err != nil {
		t.Fatalf("null -> non-null cancel_requested_at failed: %v", err)
	}
	if _, err := conn.Exec(ctx, `UPDATE vela.agent_requests SET cancel_requested_at=NULL WHERE id=$1`, child); err == nil ||
		!strings.Contains(err.Error(), "cancel intent is immutable") {
		t.Fatalf("clearing cancel_requested_at error = %v, want immutable", err)
	}
	if _, err := conn.Exec(ctx, `INSERT INTO vela.agent_requests
		(id, tenant_id, harness_id, request_id, prompt, prompt_hash, status, agent_id, binding_id, aggregate_id, origin, call_depth)
		VALUES (gen_random_uuid(), $1, $2, 'bad-shape', 'p', 'h', 'queued', $3, $4, $5, 'subagent', 1)`,
		request.TenantID, request.HarnessID, request.AgentID, request.BindingID, request.AggregateID); err == nil {
		t.Fatal("subagent request without parent columns passed shape check")
	}

	// Receipt uniqueness is independent of state and permanent while key is set.
	if _, err := conn.Exec(ctx, `INSERT INTO vela.request_waits
		(tenant_id, agent_id, subject_type, request_uuid, submission_id, pending_id, kind, state,
		 deadline_at, resolution_kind, resolution_key, resolution_hash)
		VALUES ($1, $2, 'submission_input', $3, 71, 'receipt-1', 'tool_approval', 'resolved',
		 clock_timestamp() + interval '1 hour', 'approve', 'idem-1', 'hash-1')`,
		request.TenantID, request.AgentID, request.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.Exec(ctx, `INSERT INTO vela.request_waits
		(tenant_id, agent_id, subject_type, request_uuid, submission_id, pending_id, kind, state,
		 deadline_at, resolution_kind, resolution_key, resolution_hash)
		VALUES ($1, $2, 'submission_input', $3, 71, 'receipt-2', 'tool_approval', 'void',
		 clock_timestamp() + interval '1 hour', 'approve', 'idem-1', 'hash-2')`,
		request.TenantID, request.AgentID, request.ID); err == nil {
		t.Fatal("duplicate (request_uuid, resolution_key) receipt was accepted")
	}
	_ = parentWait
}

// Synthetic GET fields (state/seq) are used here to exercise forward-safe
// ordering/cleanup; the current runtime GET does not return them yet.
func TestObserveRequestWithSyntheticSeqOrdering(t *testing.T) {
	ctx, db, conn := setupNotifyTest(t)
	t.Setenv("CONTROL_WAIT_TTL_TOOL_APPROVAL", "24h")
	t.Setenv("CONTROL_WAIT_TTL_CLARIFICATION", "2h")
	request := createAdmittedRequest(t, ctx, db, conn, "observe-ordered", 77)
	if _, err := conn.Exec(ctx, `UPDATE vela.agent_requests SET updated_at=clock_timestamp() - interval '1 minute' WHERE id=$1`, request.ID); err != nil {
		t.Fatal(err)
	}
	started := time.Now()
	expiresAt := started.Add(30 * time.Minute).UnixMilli()
	observation := domain.RequestObservation{
		RequestID: request.ID, SubmissionID: 77, Seq: int64Ptr(5), RuntimeState: "interrupted",
		PendingInputs: []domain.PendingInput{
			{
				ID: "pi_1", Kind: "tool_approval", CallID: "call_1", Name: "bash",
				Arguments: json.RawMessage(`{"command":"ls"}`), Summary: "approve",
				ExpiresAt: json.RawMessage(fmt.Sprintf(`%d`, expiresAt)),
			},
			{ID: "pi_2", Kind: "clarification", Name: "question"},
		},
	}
	obsResult, err := db.ObserveRequest(ctx, observation)
	if err != nil || !obsResult.Applied || len(obsResult.Opened) != 2 {
		t.Fatalf("observe first: result=%+v err=%v", obsResult, err)
	}
	pi1, err := getWaitByPending(t, ctx, conn, request.ID, "pi_1")
	if err != nil {
		t.Fatal(err)
	}
	if pi1.State != "open" || !displayHasArguments(pi1.Display) {
		t.Fatalf("pi_1 wait = %+v", pi1)
	}
	if pi1.DeadlineAt.Before(started.Add(29*time.Minute)) || pi1.DeadlineAt.After(started.Add(31*time.Minute)) {
		t.Fatalf("pi_1 deadline = %v, want runtime expiresAt min TTL", pi1.DeadlineAt)
	}
	pi2, err := getWaitByPending(t, ctx, conn, request.ID, "pi_2")
	if err != nil {
		t.Fatal(err)
	}
	if pi2.State != "open" || pi2.DeadlineAt.Before(started.Add(119*time.Minute)) || pi2.DeadlineAt.After(started.Add(121*time.Minute)) {
		t.Fatalf("pi_2 deadline = %v, want 2h kind TTL", pi2.DeadlineAt)
	}
	var runtimeState pgtype.Text
	var observedSeq pgtype.Int8
	var observedAt pgtype.Timestamptz
	var updatedAt time.Time
	if err := conn.QueryRow(ctx, `SELECT runtime_state, observed_seq, runtime_observed_at, updated_at
		FROM vela.agent_requests WHERE id=$1`, request.ID).Scan(&runtimeState, &observedSeq, &observedAt, &updatedAt); err != nil {
		t.Fatal(err)
	}
	if !runtimeState.Valid || runtimeState.String != "interrupted" || !observedSeq.Valid || observedSeq.Int64 != 5 || !observedAt.Valid {
		t.Fatalf("request observation state = %+v / %+v / %+v", runtimeState, observedSeq, observedAt)
	}
	if !updatedAt.After(started) {
		t.Fatalf("request updated_at was not bumped by wait changes: %v", updatedAt)
	}
	firstUpdatedAt := updatedAt

	// Repeating the same observation is idempotent and performs no request
	// update at all (xmin/runtime_observed_at/updated_at stay unchanged).
	var xminBefore, runtimeObservedBefore string
	if err := conn.QueryRow(ctx, `SELECT xmin::text, runtime_observed_at::text FROM vela.agent_requests WHERE id=$1`, request.ID).
		Scan(&xminBefore, &runtimeObservedBefore); err != nil {
		t.Fatal(err)
	}
	obsResult, err = db.ObserveRequest(ctx, observation)
	if err != nil || !obsResult.Applied || len(obsResult.Opened) != 0 {
		t.Fatalf("repeat observe: result=%+v err=%v", obsResult, err)
	}
	var waitCount int
	if err := conn.QueryRow(ctx, `SELECT count(*) FROM vela.request_waits WHERE request_uuid=$1`, request.ID).Scan(&waitCount); err != nil || waitCount != 2 {
		t.Fatalf("wait count after repeat = %d err=%v, want 2", waitCount, err)
	}
	var xminAfter, runtimeObservedAfter string
	if err := conn.QueryRow(ctx, `SELECT xmin::text, runtime_observed_at::text, updated_at FROM vela.agent_requests WHERE id=$1`, request.ID).
		Scan(&xminAfter, &runtimeObservedAfter, &updatedAt); err != nil {
		t.Fatal(err)
	}
	if xminAfter != xminBefore || runtimeObservedAfter != runtimeObservedBefore {
		t.Fatalf("identical observation performed a request update: xmin %s->%s observed %s->%s",
			xminBefore, xminAfter, runtimeObservedBefore, runtimeObservedAfter)
	}
	if !updatedAt.Equal(firstUpdatedAt) {
		t.Fatalf("idempotent observation bumped updated_at: %v -> %v", firstUpdatedAt, updatedAt)
	}

	// Older seq is discarded entirely.
	stale := observation
	stale.Seq = int64Ptr(4)
	stale.RuntimeState = "running"
	stale.PendingInputs = []domain.PendingInput{{ID: "pi_stale", Kind: "custom"}}
	obsResult, err = db.ObserveRequest(ctx, stale)
	if err != nil || obsResult.Applied {
		t.Fatalf("stale observe: result=%+v err=%v, want discarded", obsResult, err)
	}
	if _, err := getWaitByPending(t, ctx, conn, request.ID, "pi_stale"); !errors.Is(err, pgx.ErrNoRows) {
		t.Fatalf("stale observation inserted a wait: err=%v", err)
	}
	if err := conn.QueryRow(ctx, `SELECT observed_seq, runtime_state FROM vela.agent_requests WHERE id=$1`, request.ID).Scan(&observedSeq, &runtimeState); err != nil {
		t.Fatal(err)
	}
	if observedSeq.Int64 != 5 || runtimeState.String != "interrupted" {
		t.Fatalf("stale observation changed request state: %+v / %+v", observedSeq, runtimeState)
	}

	// A pending disappearing from the runtime is voided/cleared.
	observation.Seq = int64Ptr(6)
	observation.PendingInputs = observation.PendingInputs[1:]
	obsResult, err = db.ObserveRequest(ctx, observation)
	if err != nil || !obsResult.Applied {
		t.Fatalf("observe disappearance: result=%+v err=%v", obsResult, err)
	}
	pi1, err = getWaitByPending(t, ctx, conn, request.ID, "pi_1")
	if err != nil {
		t.Fatal(err)
	}
	if pi1.State != "void" || !pi1.ClearedAt.Valid || !pi1.ResolutionSource.Valid ||
		pi1.ResolutionSource.String != "runtime" || displayHasArguments(pi1.Display) {
		t.Fatalf("disappeared wait = %+v", pi1)
	}
	pi2, err = getWaitByPending(t, ctx, conn, request.ID, "pi_2")
	if err != nil || pi2.State != "open" {
		t.Fatalf("remaining wait = %+v err=%v", pi2, err)
	}

	// Empty/absent pendingInputs clears the last open wait cleanly.
	observation.Seq = int64Ptr(7)
	observation.PendingInputs = nil
	obsResult, err = db.ObserveRequest(ctx, observation)
	if err != nil || !obsResult.Applied {
		t.Fatalf("observe empty: result=%+v err=%v", obsResult, err)
	}
	pi2, err = getWaitByPending(t, ctx, conn, request.ID, "pi_2")
	if err != nil || pi2.State != "void" || !pi2.ClearedAt.Valid {
		t.Fatalf("cleared last wait = %+v err=%v", pi2, err)
	}

	// Invalid observations are discarded: cancel intent, wrong submission, queued.
	cancelled := createAdmittedRequest(t, ctx, db, conn, "observe-cancelled", 78)
	if _, err := conn.Exec(ctx, `UPDATE vela.agent_requests SET cancel_requested_at=clock_timestamp() WHERE id=$1`, cancelled.ID); err != nil {
		t.Fatal(err)
	}
	if result, err := db.ObserveRequest(ctx, domain.RequestObservation{
		RequestID: cancelled.ID, SubmissionID: 78, RuntimeState: "interrupted",
		PendingInputs: []domain.PendingInput{{ID: "pi_x", Kind: "tool_approval"}},
	}); err != nil || result.Applied {
		t.Fatalf("cancel-intent observe = result:%+v err:%v", result, err)
	}
	wrongSubmission := createAdmittedRequest(t, ctx, db, conn, "observe-submission", 79)
	if result, err := db.ObserveRequest(ctx, domain.RequestObservation{
		RequestID: wrongSubmission.ID, SubmissionID: 999, RuntimeState: "interrupted",
		PendingInputs: []domain.PendingInput{{ID: "pi_y", Kind: "tool_approval"}},
	}); err != nil || result.Applied {
		t.Fatalf("wrong-submission observe = result:%+v err:%v", result, err)
	}
	var discarded int
	if err := conn.QueryRow(ctx, `SELECT count(*) FROM vela.request_waits WHERE request_uuid IN ($1, $2)`,
		cancelled.ID, wrongSubmission.ID).Scan(&discarded); err != nil || discarded != 0 {
		t.Fatalf("discarded observations created waits: count=%d err=%v", discarded, err)
	}
}

func TestSettleRequestCleansWaitsAndPropagates(t *testing.T) {
	ctx, db, conn := setupNotifyTest(t)
	parent := createAdmittedRequest(t, ctx, db, conn, "settle-parent", 81)
	deadline := time.Now().Add(time.Hour)
	subWait := insertSubmissionWait(t, ctx, conn, parent, "sub-1", "subagent_call",
		`{"id":"sub-1","kind":"subagent_call","name":"call_agent"}`, deadline)
	extraWait := insertSubmissionWait(t, ctx, conn, parent, "sub-2", "subagent_call",
		`{"id":"sub-2","kind":"subagent_call","name":"call_agent"}`, deadline)
	approvalWait := insertSubmissionWait(t, ctx, conn, parent, "approval-1", "tool_approval",
		`{"id":"approval-1","kind":"tool_approval","arguments":{"command":"rm -rf /tmp/x"}}`, deadline)
	child := insertSubagentChild(t, ctx, conn, parent, "settle-child", subWait, "admitted", 82, false)
	otherChild := insertSubagentChild(t, ctx, conn, parent, "settle-child-2", extraWait, "admitted", 83, false)
	if _, err := conn.Exec(ctx, `UPDATE vela.request_waits SET child_request_id=$2 WHERE id=$1`, subWait, child); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.Exec(ctx, `UPDATE vela.request_waits SET child_request_id=$2 WHERE id=$1`, extraWait, otherChild); err != nil {
		t.Fatal(err)
	}

	// First-writer-wins resolution and receipt lookup.
	if _, err := conn.Exec(ctx, `UPDATE vela.agent_requests SET updated_at=clock_timestamp() - interval '1 minute' WHERE id=$1`, parent.ID); err != nil {
		t.Fatal(err)
	}
	resolved, err := db.ResolveWait(ctx, domain.ResolveWaitParams{
		ID: approvalWait, RequestUUID: parent.ID, ResolutionKind: "approve", ResolutionSource: "user",
		Resolution: json.RawMessage(`{}`), ResolutionKey: stringPtr("idem-approval"), ResolutionHash: stringPtr("hash-a"),
		ResolvedBy: stringPtr("api-key-1"),
	})
	if err != nil || !resolved {
		t.Fatalf("first ResolveWait: resolved=%v err=%v", resolved, err)
	}
	resolved, err = db.ResolveWait(ctx, domain.ResolveWaitParams{
		ID: approvalWait, RequestUUID: parent.ID, ResolutionKind: "reject", ResolutionSource: "user",
		Resolution: json.RawMessage(`{}`), ResolutionKey: stringPtr("idem-other"), ResolutionHash: stringPtr("hash-b"),
	})
	if err != nil || resolved {
		t.Fatalf("second ResolveWait must lose first-writer-wins: resolved=%v err=%v", resolved, err)
	}
	receipt, err := db.LookupWaitReceipt(ctx, parent.ID, "idem-approval")
	if err != nil || receipt.ID != approvalWait || receipt.State != "resolved" ||
		receipt.ResolutionHash == nil || *receipt.ResolutionHash != "hash-a" {
		t.Fatalf("receipt lookup = %+v err=%v", receipt, err)
	}

	// Child completed -> parent wait resolved with result output/usage and parent touched.
	var parentUpdatedBefore time.Time
	if err := conn.QueryRow(ctx, `SELECT updated_at FROM vela.agent_requests WHERE id=$1`, parent.ID).Scan(&parentUpdatedBefore); err != nil {
		t.Fatal(err)
	}
	if err := db.SettleRequest(ctx, domain.SettleRequestInput{
		ID: child, Status: "completed",
		Result: json.RawMessage(`{"status":"done","answer":17,"answerEntry":{"model":[{"provider":"p","model":"m","content":[{"type":"thinking","thinking":"hidden"},{"type":"text","text":"4"},{"type":"text","text":"2"}]}]},"usage":[{"model":"m","inputTokens":1,"outputTokens":2}]}`),
	}); err != nil {
		t.Fatal(err)
	}
	var childStatus string
	if err := conn.QueryRow(ctx, `SELECT status FROM vela.agent_requests WHERE id=$1`, child).Scan(&childStatus); err != nil || childStatus != "completed" {
		t.Fatalf("child status = %q err=%v", childStatus, err)
	}
	parentWait, err := getWaitByPending(t, ctx, conn, parent.ID, "sub-1")
	if err != nil {
		t.Fatal(err)
	}
	if parentWait.State != "resolved" || !parentWait.ResolutionKind.Valid || parentWait.ResolutionKind.String != "result" ||
		!parentWait.ResolutionSource.Valid || parentWait.ResolutionSource.String != "subagent" ||
		!parentWait.ResolvedBy.Valid || parentWait.ResolvedBy.String != child.String() {
		t.Fatalf("parent wait after child completion = %+v", parentWait)
	}
	var payload struct {
		Output json.RawMessage `json:"output"`
		Usage  json.RawMessage `json:"usage"`
	}
	if err := json.Unmarshal(parentWait.Resolution, &payload); err != nil {
		t.Fatal(err)
	}
	var usage []struct {
		Model        string `json:"model"`
		InputTokens  int    `json:"inputTokens"`
		OutputTokens int    `json:"outputTokens"`
	}
	if err := json.Unmarshal(payload.Usage, &usage); err != nil || string(payload.Output) != `"42"` ||
		len(usage) != 1 || usage[0].Model != "m" || usage[0].InputTokens != 1 || usage[0].OutputTokens != 2 {
		t.Fatalf("parent wait resolution payload = %s", parentWait.Resolution)
	}
	var parentUpdatedAfter time.Time
	if err := conn.QueryRow(ctx, `SELECT updated_at FROM vela.agent_requests WHERE id=$1`, parent.ID).Scan(&parentUpdatedAfter); err != nil {
		t.Fatal(err)
	}
	if !parentUpdatedAfter.After(parentUpdatedBefore) {
		t.Fatalf("parent request updated_at not bumped by wait result: %v -> %v", parentUpdatedBefore, parentUpdatedAfter)
	}

	// Settling the parent voids/cleans its waits, cancels its live child, and keeps receipts.
	if err := db.SettleRequest(ctx, domain.SettleRequestInput{
		ID: parent.ID, Status: "completed", Result: json.RawMessage(`{"status":"done"}`),
	}); err != nil {
		t.Fatal(err)
	}
	var parentStatus string
	var parentResult []byte
	if err := conn.QueryRow(ctx, `SELECT status, result FROM vela.agent_requests WHERE id=$1`, parent.ID).Scan(&parentStatus, &parentResult); err != nil || parentStatus != "completed" {
		t.Fatalf("parent status = %q err=%v", parentStatus, err)
	}
	for _, pendingID := range []string{"sub-1", "sub-2", "approval-1"} {
		wait, err := getWaitByPending(t, ctx, conn, parent.ID, pendingID)
		if err != nil {
			t.Fatal(err)
		}
		if wait.State != "void" || !wait.ClearedAt.Valid || len(wait.Resolution) != 0 || displayHasArguments(wait.Display) {
			t.Fatalf("settled parent wait %s = %+v", pendingID, wait)
		}
	}
	var cancelRequested pgtype.Timestamptz
	var cancelReason pgtype.Text
	if err := conn.QueryRow(ctx, `SELECT cancel_requested_at, cancel_reason FROM vela.agent_requests WHERE id=$1`, otherChild).Scan(&cancelRequested, &cancelReason); err != nil {
		t.Fatal(err)
	}
	if !cancelRequested.Valid || !cancelReason.Valid || cancelReason.String != "parent_settled" {
		t.Fatalf("child cancel intent = %+v / %+v", cancelRequested, cancelReason)
	}
	receipt, err = db.LookupWaitReceipt(ctx, parent.ID, "idem-approval")
	if err != nil || receipt.ID != approvalWait || receipt.State != "void" ||
		receipt.ResolutionHash == nil || *receipt.ResolutionHash != "hash-a" ||
		len(receipt.Resolution) != 0 || receipt.ClearedAt == nil {
		t.Fatalf("receipt after terminal cleanup = %+v err=%v", receipt, err)
	}

	// A failed/cancelled child resolves its parent wait as an error with code cancelled.
	parent2 := createAdmittedRequest(t, ctx, db, conn, "settle-parent-2", 84)
	wait2 := insertSubmissionWait(t, ctx, conn, parent2, "sub-fail", "subagent_call",
		`{"id":"sub-fail","kind":"subagent_call","name":"call_agent"}`, deadline)
	failedChild := insertSubagentChild(t, ctx, conn, parent2, "settle-child-failed", wait2, "admitted", 85, true)
	if err := db.SettleRequest(ctx, domain.SettleRequestInput{
		ID: failedChild, Status: "failed", Result: json.RawMessage(`{"status":"unanswered","reason":"aborted"}`),
		LastError: "actor submission failed",
	}); err != nil {
		t.Fatal(err)
	}
	parentWait2, err := getWaitByPending(t, ctx, conn, parent2.ID, "sub-fail")
	if err != nil {
		t.Fatal(err)
	}
	if parentWait2.State != "resolved" || parentWait2.ResolutionKind.String != "error" ||
		parentWait2.ResolutionSource.String != "subagent" {
		t.Fatalf("parent wait after child failure = %+v", parentWait2)
	}
	var errorPayload struct {
		Code    string `json:"code"`
		Message string `json:"message"`
	}
	if err := json.Unmarshal(parentWait2.Resolution, &errorPayload); err != nil || errorPayload.Code != "cancelled" ||
		errorPayload.Message != "actor submission failed" {
		t.Fatalf("error resolution payload = %s err=%v", parentWait2.Resolution, err)
	}

	// ResolveWait error resolution also records cancel intent on the wait's child.
	if _, err := db.ResolveWait(ctx, domain.ResolveWaitParams{
		ID: wait2, RequestUUID: parent2.ID, ResolutionKind: "approve", ResolutionSource: "user",
	}); err != nil {
		t.Fatal(err)
	}
	// wait2 was already resolved by SettleRequest, so this is a no-op first-writer loss.
	wait2After, err := getWaitByPending(t, ctx, conn, parent2.ID, "sub-fail")
	if err != nil || wait2After.State != "resolved" || wait2After.ResolutionKind.String != "error" {
		t.Fatalf("failed wait was overwritten: %+v err=%v", wait2After, err)
	}

	// OpenAI-agents string answer fallback for parent wait result payload.
	parent3 := createAdmittedRequest(t, ctx, db, conn, "settle-parent-3", 86)
	wait3 := insertSubmissionWait(t, ctx, conn, parent3, "sub-fallback", "subagent_call",
		`{"id":"sub-fallback","kind":"subagent_call","name":"call_agent"}`, deadline)
	child3 := insertSubagentChild(t, ctx, conn, parent3, "settle-child-fallback", wait3, "admitted", 87, false)
	if err := db.SettleRequest(ctx, domain.SettleRequestInput{
		ID: child3, Status: "completed",
		Result: json.RawMessage(`{"status":"done","answer":"fallback answer"}`),
	}); err != nil {
		t.Fatal(err)
	}
	parentWait3, err := getWaitByPending(t, ctx, conn, parent3.ID, "sub-fallback")
	if err != nil {
		t.Fatal(err)
	}
	var payload3 struct {
		Output json.RawMessage `json:"output"`
	}
	if err := json.Unmarshal(parentWait3.Resolution, &payload3); err != nil || string(payload3.Output) != `"fallback answer"` {
		t.Fatalf("fallback answer payload = %s err=%v", parentWait3.Resolution, err)
	}

	// Queued child failure: settles queued->failed, cleans its own waits and
	// display arguments, and resolves the parent wait as cancelled.
	parent4 := createAdmittedRequest(t, ctx, db, conn, "settle-parent-4", 88)
	wait4 := insertSubmissionWait(t, ctx, conn, parent4, "sub-queued", "subagent_call",
		`{"id":"sub-queued","kind":"subagent_call","name":"call_agent"}`, deadline)
	queuedChild := insertSubagentChild(t, ctx, conn, parent4, "settle-child-queued", wait4, "queued", 0, true)
	queuedChildRequest, err := db.GetRequestByID(ctx, queuedChild)
	if err != nil {
		t.Fatal(err)
	}
	childWaitID := insertQueuedWait(t, ctx, conn, queuedChildRequest, "child-approval", "tool_approval",
		`{"id":"child-approval","kind":"tool_approval","arguments":{"command":"secret"}}`)
	queuedGrandchild := insertSubagentChild(t, ctx, conn, queuedChildRequest, "settle-grandchild-queued",
		childWaitID, "queued", 0, false)
	if err := db.SettleRequest(ctx, domain.SettleRequestInput{
		ID: queuedChild, Status: "failed", Result: json.RawMessage(`{"status":"actor_failed"}`),
		LastError: "actor unavailable",
	}); err != nil {
		t.Fatal(err)
	}
	var queuedStatus string
	var queuedResult []byte
	var queuedNext pgtype.Timestamptz
	if err := conn.QueryRow(ctx, `SELECT status, result, dispatch_next_attempt_at FROM vela.agent_requests WHERE id=$1`, queuedChild).
		Scan(&queuedStatus, &queuedResult, &queuedNext); err != nil || queuedStatus != "failed" || queuedNext.Valid {
		t.Fatalf("queued child settle = status:%q next:%+v err:%v", queuedStatus, queuedNext, err)
	}
	childWait, err := getWaitByPending(t, ctx, conn, queuedChild, "child-approval")
	if err != nil || childWait.State != "void" || !childWait.ClearedAt.Valid || displayHasArguments(childWait.Display) {
		t.Fatalf("queued child wait after settle = %+v err=%v", childWait, err)
	}
	parentWait4, err := getWaitByPending(t, ctx, conn, parent4.ID, "sub-queued")
	if err != nil || parentWait4.State != "resolved" || parentWait4.ResolutionKind.String != "error" {
		t.Fatalf("queued child parent wait = %+v err=%v", parentWait4, err)
	}
	var queuedError struct {
		Code    string `json:"code"`
		Message string `json:"message"`
	}
	if err := json.Unmarshal(parentWait4.Resolution, &queuedError); err != nil ||
		queuedError.Code != "cancelled" || queuedError.Message != "actor unavailable" {
		t.Fatalf("queued child parent error payload = %s err=%v", parentWait4.Resolution, err)
	}
	var grandchildCancel pgtype.Timestamptz
	if err := conn.QueryRow(ctx, `SELECT cancel_requested_at FROM vela.agent_requests WHERE id=$1`, queuedGrandchild).
		Scan(&grandchildCancel); err != nil || !grandchildCancel.Valid {
		t.Fatalf("queued child settlement did not record grandchild cancel intent: %+v err=%v", grandchildCancel, err)
	}
}

func stringPtr(value string) *string { return &value }

type reconcilerTestRuntime struct {
	mu      sync.Mutex
	answers map[int64]reconcilerTestAnswer
}

type reconcilerTestAnswer struct {
	raw    string
	status string
}

func (r *reconcilerTestRuntime) set(submissionID int64, raw, status string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.answers == nil {
		r.answers = make(map[int64]reconcilerTestAnswer)
	}
	r.answers[submissionID] = reconcilerTestAnswer{raw: raw, status: status}
}

func (r *reconcilerTestRuntime) Ready(context.Context) error { return nil }
func (r *reconcilerTestRuntime) Submit(context.Context, string, string, string) (actor.Submission, error) {
	return actor.Submission{}, errors.New("not used")
}
func (r *reconcilerTestRuntime) Query(_ context.Context, submissionID int64) (json.RawMessage, string, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	answer, ok := r.answers[submissionID]
	if !ok {
		return nil, "", errors.New("not found")
	}
	return json.RawMessage(answer.raw), answer.status, nil
}

func TestReconcilerMirrorsPendingInputsAndSettles(t *testing.T) {
	ctx, db, conn := setupNotifyTest(t)
	request := createAdmittedRequest(t, ctx, db, conn, "reconciler-waits", 91)
	runtime := &reconcilerTestRuntime{}
	// Realistic current GET response: pendingInputs but no progress state/seq.
	runtime.set(91, `{"status":"placed","pendingInputs":[{"id":"pi_1","kind":"tool_approval","name":"bash","arguments":{"command":"ls"}}]}`, "placed")
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	runCtx, stop := context.WithCancel(ctx)
	defer stop()
	go (&worker.Reconciler{
		Store: db, Resolver: fixedResolver{runtime}, Interval: 10 * time.Millisecond, Logger: logger,
	}).Run(runCtx)
	eventually(t, 5*time.Second, func() bool {
		wait, err := getWaitByPending(t, ctx, conn, request.ID, "pi_1")
		return err == nil && wait.State == "open" && displayHasArguments(wait.Display)
	})
	var runtimeState pgtype.Text
	var observedSeq pgtype.Int8
	if err := conn.QueryRow(ctx, `SELECT runtime_state, observed_seq FROM vela.agent_requests WHERE id=$1`,
		request.ID).Scan(&runtimeState, &observedSeq); err != nil {
		t.Fatal(err)
	}
	if runtimeState.Valid || observedSeq.Valid {
		t.Fatalf("current GET without state/seq must leave cache NULL: %+v / %+v", runtimeState, observedSeq)
	}
	var beforeXmin string
	if err := conn.QueryRow(ctx, `SELECT xmin::text FROM vela.agent_requests WHERE id=$1`, request.ID).Scan(&beforeXmin); err != nil {
		t.Fatal(err)
	}
	time.Sleep(50 * time.Millisecond)
	var count int
	if err := conn.QueryRow(ctx, `SELECT count(*) FROM vela.request_waits WHERE request_uuid=$1`, request.ID).Scan(&count); err != nil || count != 1 {
		t.Fatalf("repeated reconciliation created %d waits err=%v, want 1", count, err)
	}
	var afterXmin string
	if err := conn.QueryRow(ctx, `SELECT xmin::text FROM vela.agent_requests WHERE id=$1`, request.ID).Scan(&afterXmin); err != nil {
		t.Fatal(err)
	}
	if afterXmin != beforeXmin {
		t.Fatalf("repeated identical poll updated request row: xmin %s->%s", beforeXmin, afterXmin)
	}

	// Without seq, an empty pending observation must not auto-void an open wait.
	runtime.set(91, `{"status":"placed"}`, "placed")
	time.Sleep(50 * time.Millisecond)
	wait, err := getWaitByPending(t, ctx, conn, request.ID, "pi_1")
	if err != nil || wait.State != "open" || !displayHasArguments(wait.Display) {
		t.Fatalf("empty no-seq observation auto-voided wait: %+v err=%v", wait, err)
	}

	runtime.set(91, `{"status":"done","answer":"ok"}`, "done")
	eventually(t, 5*time.Second, func() bool {
		current, err := db.GetRequestByID(ctx, request.ID)
		return err == nil && current.Status == "completed"
	})
	wait, err = getWaitByPending(t, ctx, conn, request.ID, "pi_1")
	if err != nil || wait.State != "void" || !wait.ClearedAt.Valid || displayHasArguments(wait.Display) {
		t.Fatalf("wait after terminal = %+v err=%v", wait, err)
	}
}

func TestMigration014UpgradesFromVersion13(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	resetInfrastructure(t, ctx)
	conn, err := pgx.Connect(ctx, testDatabaseURL)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(context.Background())
	if _, err := conn.Exec(ctx, `CREATE SCHEMA IF NOT EXISTS vela;
CREATE TABLE IF NOT EXISTS vela.schema_migrations(version integer PRIMARY KEY, applied_at timestamptz NOT NULL DEFAULT clock_timestamp());`); err != nil {
		t.Fatal(err)
	}
	files := []string{
		"001_initial.sql", "002_registry.sql", "003_pinned_routes.sql", "004_aggregate_id.sql",
		"005_drop_legacy.sql", "006_dispatch_retry.sql", "007_request_notify.sql",
		"008_dedicated_actors.sql", "009_dedicated_phase2.sql", "010_console_sessions.sql",
		"011_dedicated_phase3.sql", "012_agent_harness_adapter.sql", "013_harness_adapter_names.sql",
	}
	for i, file := range files {
		raw, readErr := migrations.Files.ReadFile(file)
		if readErr != nil {
			t.Fatal(readErr)
		}
		if _, err := conn.Exec(ctx, string(raw)); err != nil {
			t.Fatalf("apply %s: %v", file, err)
		}
		if _, err := conn.Exec(ctx, `INSERT INTO vela.schema_migrations(version) VALUES($1)`, i+1); err != nil {
			t.Fatal(err)
		}
	}
	agentID := uuid.New()
	bindingID := uuid.New()
	requestID := uuid.New()
	if _, err := conn.Exec(ctx, `INSERT INTO vela.tenants (id) VALUES ('integration')`); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.Exec(ctx, `INSERT INTO vela.agents (id, tenant_id, name, is_default) VALUES ($1, 'integration', 'legacy', true)`, agentID); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.Exec(ctx, `INSERT INTO vela.actor_bindings
		(id, tenant_id, agent_id, cluster_id, atespace, actor_name, actor_uid, harness_id, credential_ref)
		VALUES ($1, 'integration', $2, 'substrate', 'test', 'actor-1', 'uid-1', 'test:test/actor-1', 'vela')`, bindingID, agentID); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.Exec(ctx, `INSERT INTO vela.agent_requests
		(id, tenant_id, harness_id, request_id, prompt, prompt_hash, status, agent_id, binding_id)
		VALUES ($1, 'integration', 'test:test/actor-1', 'legacy-request', 'hello', 'hash', 'queued', $2, $3)`,
		requestID, agentID, bindingID); err != nil {
		t.Fatal(err)
	}
	db, err := store.Open(ctx, testDatabaseURL)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err := db.Migrate(ctx); err != nil {
		t.Fatalf("upgrade to 014: %v", err)
	}
	if err := db.CheckSchema(ctx); err != nil {
		t.Fatal(err)
	}
	var version int
	if err := conn.QueryRow(ctx, `SELECT max(version) FROM vela.schema_migrations`).Scan(&version); err != nil || version != 14 {
		t.Fatalf("schema version = %d err=%v, want 14", version, err)
	}
	var origin string
	var callDepth int
	var observedSeq pgtype.Int8
	if err := conn.QueryRow(ctx, `SELECT origin, call_depth, observed_seq FROM vela.agent_requests WHERE id=$1`, requestID).
		Scan(&origin, &callDepth, &observedSeq); err != nil {
		t.Fatal(err)
	}
	if origin != "tenant" || callDepth != 0 || observedSeq.Valid {
		t.Fatalf("upgraded request defaults = origin:%q depth:%d seq:%+v", origin, callDepth, observedSeq)
	}
	if _, err := conn.Exec(ctx, `UPDATE vela.agent_requests SET origin='subagent' WHERE id=$1`, requestID); err == nil ||
		!strings.Contains(err.Error(), "immutable") {
		t.Fatalf("migration 014 trigger not active after upgrade: %v", err)
	}
	if _, err := conn.Exec(ctx, `INSERT INTO vela.request_waits
		(tenant_id, agent_id, subject_type, request_uuid, submission_id, pending_id, kind, state, deadline_at)
		VALUES ('integration', $1, 'submission_input', $2, 1, 'upgrade-pending', 'tool_approval', 'open', clock_timestamp() + interval '1 hour')`,
		agentID, requestID); err != nil {
		t.Fatalf("request_waits constraints not usable after upgrade: %v", err)
	}
}

func TestObserveRequestWithoutSeqDoesNotAutoVoid(t *testing.T) {
	ctx, db, conn := setupNotifyTest(t)
	request := createAdmittedRequest(t, ctx, db, conn, "observe-no-seq", 95)
	observation := domain.RequestObservation{
		RequestID: request.ID, SubmissionID: 95,
		PendingInputs: []domain.PendingInput{
			{ID: "pi_new", Kind: "tool_approval", Arguments: json.RawMessage(`{"command":"ls"}`)},
		},
	}
	result, err := db.ObserveRequest(ctx, observation)
	if err != nil || !result.Applied || len(result.Opened) != 1 {
		t.Fatalf("observe pending: result=%+v err=%v", result, err)
	}
	// An older/concurrent empty observation without seq must not void the newer pending.
	empty := domain.RequestObservation{RequestID: request.ID, SubmissionID: 95}
	result, err = db.ObserveRequest(ctx, empty)
	if err != nil || !result.Applied {
		t.Fatalf("observe empty no-seq: result=%+v err=%v", result, err)
	}
	wait, err := getWaitByPending(t, ctx, conn, request.ID, "pi_new")
	if err != nil || wait.State != "open" || !displayHasArguments(wait.Display) {
		t.Fatalf("no-seq empty observation voided pending wait: %+v err=%v", wait, err)
	}
	// Re-observing the same pending is idempotent; no duplicate/reopen.
	result, err = db.ObserveRequest(ctx, observation)
	if err != nil || !result.Applied || len(result.Opened) != 0 {
		t.Fatalf("repeat no-seq pending: result=%+v err=%v", result, err)
	}
	var count int
	if err := conn.QueryRow(ctx, `SELECT count(*) FROM vela.request_waits WHERE request_uuid=$1`, request.ID).Scan(&count); err != nil || count != 1 {
		t.Fatalf("wait count = %d err=%v, want 1", count, err)
	}
	// Explicit terminal settlement still cleans the wait.
	if err := db.SettleRequest(ctx, domain.SettleRequestInput{
		ID: request.ID, Status: "failed", Result: json.RawMessage(`{"status":"unknown_submission"}`),
		LastError: "actor no longer has this submission",
	}); err != nil {
		t.Fatal(err)
	}
	wait, err = getWaitByPending(t, ctx, conn, request.ID, "pi_new")
	if err != nil || wait.State != "void" || !wait.ClearedAt.Valid || displayHasArguments(wait.Display) {
		t.Fatalf("terminal settle did not clean wait: %+v err=%v", wait, err)
	}
}

func TestObserveRequestSeqVoidsOnlyOpenWaits(t *testing.T) {
	ctx, db, conn := setupNotifyTest(t)
	request := createAdmittedRequest(t, ctx, db, conn, "observe-void-range", 96)
	deadline := time.Now().Add(time.Hour)
	openWait := insertSubmissionWait(t, ctx, conn, request, "p-open", "tool_approval",
		`{"id":"p-open","kind":"tool_approval","arguments":{"command":"ls"}}`, deadline)
	var resolvedWait, deliveringWait uuid.UUID
	if err := conn.QueryRow(ctx, `INSERT INTO vela.request_waits
		(tenant_id, agent_id, subject_type, request_uuid, submission_id, pending_id, kind, state,
		 deadline_at, resolution_kind, resolution)
		VALUES ($1, $2, 'submission_input', $3, 96, 'p-resolved', 'tool_approval', 'resolved',
		 $4, 'approve', '{"kind":"approve"}') RETURNING id`,
		request.TenantID, request.AgentID, request.ID, deadline).Scan(&resolvedWait); err != nil {
		t.Fatal(err)
	}
	if err := conn.QueryRow(ctx, `INSERT INTO vela.request_waits
		(tenant_id, agent_id, subject_type, request_uuid, submission_id, pending_id, kind, state,
		 deadline_at, resolution_kind, resolution, claim_gen)
		VALUES ($1, $2, 'submission_input', $3, 96, 'p-delivering', 'tool_approval', 'delivering',
		 $4, 'approve', '{"kind":"approve"}', 1) RETURNING id`,
		request.TenantID, request.AgentID, request.ID, deadline).Scan(&deliveringWait); err != nil {
		t.Fatal(err)
	}
	result, err := db.ObserveRequest(ctx, domain.RequestObservation{
		RequestID: request.ID, SubmissionID: 96, Seq: int64Ptr(1),
	})
	if err != nil || !result.Applied {
		t.Fatalf("observe empty seq: result=%+v err=%v", result, err)
	}
	openRow, err := getWaitByPending(t, ctx, conn, request.ID, "p-open")
	if err != nil || openRow.ID != openWait || openRow.State != "void" || !openRow.ClearedAt.Valid {
		t.Fatalf("open wait after seq disappearance = %+v err=%v", openRow, err)
	}
	resolvedRow, err := getWaitByPending(t, ctx, conn, request.ID, "p-resolved")
	if err != nil || resolvedRow.ID != resolvedWait || resolvedRow.State != "resolved" || resolvedRow.ClearedAt.Valid {
		t.Fatalf("resolved wait must not be voided = %+v err=%v", resolvedRow, err)
	}
	deliveringRow, err := getWaitByPending(t, ctx, conn, request.ID, "p-delivering")
	if err != nil || deliveringRow.ID != deliveringWait || deliveringRow.State != "delivering" || deliveringRow.ClearedAt.Valid {
		t.Fatalf("delivering wait must not be voided = %+v err=%v", deliveringRow, err)
	}
}

func TestObserveRequestIdenticalPollDoesNotUpdateOrNotify(t *testing.T) {
	ctx, db, conn := setupNotifyTest(t)
	request := createAdmittedRequest(t, ctx, db, conn, "observe-no-churn", 97)
	observation := domain.RequestObservation{
		RequestID: request.ID, SubmissionID: 97,
		PendingInputs: []domain.PendingInput{{ID: "pi_1", Kind: "tool_approval", Arguments: json.RawMessage(`{"command":"ls"}`)}},
	}
	result, err := db.ObserveRequest(ctx, observation)
	if err != nil || !result.Applied || len(result.Opened) != 1 {
		t.Fatalf("first observe: result=%+v err=%v", result, err)
	}
	listener, err := pgx.Connect(ctx, testDatabaseURL)
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close(context.Background())
	if _, err := listener.Exec(ctx, "LISTEN "+requestNotifyChannelForTest); err != nil {
		t.Fatal(err)
	}
	var xminBefore, observedBefore string
	var updatedBefore time.Time
	if err := conn.QueryRow(ctx, `SELECT xmin::text, runtime_observed_at::text, updated_at
		FROM vela.agent_requests WHERE id=$1`, request.ID).Scan(&xminBefore, &observedBefore, &updatedBefore); err != nil {
		t.Fatal(err)
	}
	result, err = db.ObserveRequest(ctx, observation)
	if err != nil || !result.Applied || len(result.Opened) != 0 {
		t.Fatalf("repeat observe: result=%+v err=%v", result, err)
	}
	var xminAfter, observedAfter string
	var updatedAfter time.Time
	if err := conn.QueryRow(ctx, `SELECT xmin::text, runtime_observed_at::text, updated_at
		FROM vela.agent_requests WHERE id=$1`, request.ID).Scan(&xminAfter, &observedAfter, &updatedAfter); err != nil {
		t.Fatal(err)
	}
	if xminAfter != xminBefore || observedAfter != observedBefore || !updatedAfter.Equal(updatedBefore) {
		t.Fatalf("identical poll changed request: xmin %s->%s observed %s->%s updated %v->%v",
			xminBefore, xminAfter, observedBefore, observedAfter, updatedBefore, updatedAfter)
	}
	waitCtx, cancel := context.WithTimeout(ctx, 250*time.Millisecond)
	_, waitErr := listener.WaitForNotification(waitCtx)
	cancel()
	if waitErr == nil {
		t.Fatal("identical observation emitted a NOTIFY")
	}

	// A seq-only advance persists ordering metadata without bumping updated_at or notifying.
	seqObservation := observation
	seqObservation.Seq = int64Ptr(1)
	if result, err := db.ObserveRequest(ctx, seqObservation); err != nil || !result.Applied {
		t.Fatalf("seq-only observe: result=%+v err=%v", result, err)
	}
	var seq pgtype.Int8
	if err := conn.QueryRow(ctx, `SELECT observed_seq, updated_at FROM vela.agent_requests WHERE id=$1`, request.ID).
		Scan(&seq, &updatedAfter); err != nil {
		t.Fatal(err)
	}
	if !seq.Valid || seq.Int64 != 1 || !updatedAfter.Equal(updatedBefore) {
		t.Fatalf("seq-only observe state: seq=%+v updated=%v want %v", seq, updatedAfter, updatedBefore)
	}
	waitCtx, cancel = context.WithTimeout(ctx, 250*time.Millisecond)
	_, waitErr = listener.WaitForNotification(waitCtx)
	cancel()
	if waitErr == nil {
		t.Fatal("internal observation-only update emitted a NOTIFY")
	}
}

func TestTerminalWritersRouteThroughSettleRequest(t *testing.T) {
	ctx, db, conn := setupNotifyTest(t)
	agentID, err := db.DefaultAgent(ctx, "integration")
	if err != nil {
		t.Fatal(err)
	}
	admitted := createAdmittedRequest(t, ctx, db, conn, "terminal-admitted", 98)
	insertSubmissionWait(t, ctx, conn, admitted, "admitted-wait", "tool_approval",
		`{"id":"admitted-wait","kind":"tool_approval","arguments":{"command":"secret"}}`, time.Now().Add(time.Hour))
	queued, created, err := db.CreateRequest(ctx, "integration", agentID, "terminal-queued", "default", "hello")
	if err != nil || !created {
		t.Fatalf("create queued: created=%v err=%v", created, err)
	}
	insertQueuedWait(t, ctx, conn, queued, "queued-wait", "tool_approval",
		`{"id":"queued-wait","kind":"tool_approval","arguments":{"command":"secret"}}`)
	settled, err := db.FailBindingRequests(ctx, admitted.BindingID,
		json.RawMessage(`{"status":"actor_failed","reason":"actor_lost"}`), "actor lost")
	if err != nil || settled != 2 {
		t.Fatalf("FailBindingRequests settled=%d err=%v, want 2", settled, err)
	}
	for _, item := range []struct {
		request domain.Request
		pending string
	}{
		{admitted, "admitted-wait"},
		{queued, "queued-wait"},
	} {
		current, err := db.GetRequestByID(ctx, item.request.ID)
		if err != nil || current.Status != "failed" || current.DispatchNextAttemptAt != nil {
			t.Fatalf("binding failure request %s = %+v err=%v", item.pending, current, err)
		}
		wait, err := getWaitByPending(t, ctx, conn, item.request.ID, item.pending)
		if err != nil || wait.State != "void" || !wait.ClearedAt.Valid || displayHasArguments(wait.Display) {
			t.Fatalf("binding failure wait %s = %+v err=%v", item.pending, wait, err)
		}
	}

	queued2, created, err := db.CreateRequest(ctx, "integration", agentID, "terminal-queued-2", "default", "hello")
	if err != nil || !created {
		t.Fatalf("create queued2: created=%v err=%v", created, err)
	}
	insertQueuedWait(t, ctx, conn, queued2, "queued-wait-2", "tool_approval",
		`{"id":"queued-wait-2","kind":"tool_approval","arguments":{"command":"secret"}}`)
	if err := db.MarkQueuedFailed(ctx, queued2.ID, "dispatch failed"); err != nil {
		t.Fatal(err)
	}
	current, err := db.GetRequestByID(ctx, queued2.ID)
	if err != nil || current.Status != "failed" || len(current.Result) != 0 ||
		current.LastError == nil || *current.LastError != "dispatch failed" || current.DispatchNextAttemptAt != nil {
		t.Fatalf("MarkQueuedFailed request = %+v err=%v", current, err)
	}
	wait, err := getWaitByPending(t, ctx, conn, queued2.ID, "queued-wait-2")
	if err != nil || wait.State != "void" || !wait.ClearedAt.Valid || displayHasArguments(wait.Display) {
		t.Fatalf("MarkQueuedFailed wait = %+v err=%v", wait, err)
	}
	if err := db.MarkQueuedFailed(ctx, queued2.ID, "again"); err == nil {
		t.Fatal("second queued->failed transition succeeded")
	}
}

const requestNotifyChannelForTest = "vela_requests"
