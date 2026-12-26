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

func dbClock(t *testing.T, ctx context.Context, conn *pgx.Conn) time.Time {
	t.Helper()
	var now time.Time
	if err := conn.QueryRow(ctx, `SELECT clock_timestamp()`).Scan(&now); err != nil {
		t.Fatal(err)
	}
	return now
}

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

func TestObserveRequestOrdersByIssuedAtAndTracksRuntimeState(t *testing.T) {
	ctx, db, conn := setupNotifyTest(t)
	t.Setenv("CONTROL_WAIT_TTL_TOOL_APPROVAL", "24h")
	t.Setenv("CONTROL_WAIT_TTL_CLARIFICATION", "2h")
	request := createAdmittedRequest(t, ctx, db, conn, "observe-ordered", 77)
	if _, err := conn.Exec(ctx, `UPDATE vela.agent_requests SET updated_at=clock_timestamp() - interval '1 minute' WHERE id=$1`, request.ID); err != nil {
		t.Fatal(err)
	}
	started := time.Now()
	expiresAt := started.Add(30 * time.Minute).UnixMilli()
	issued := dbClock(t, ctx, conn)
	observation := domain.RequestObservation{
		RequestID: request.ID, SubmissionID: 77, IssuedAt: issued, RuntimeState: "interrupted",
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
	var observedAt pgtype.Timestamptz
	var updatedAt time.Time
	if err := conn.QueryRow(ctx, `SELECT runtime_state, runtime_observed_at, updated_at
		FROM vela.agent_requests WHERE id=$1`, request.ID).Scan(&runtimeState, &observedAt, &updatedAt); err != nil {
		t.Fatal(err)
	}
	if !runtimeState.Valid || runtimeState.String != "interrupted" ||
		!observedAt.Valid || !observedAt.Time.Equal(issued) {
		t.Fatalf("request observation state = %+v / %+v", runtimeState, observedAt)
	}
	if !updatedAt.After(started) {
		t.Fatalf("request updated_at was not bumped by wait changes: %v", updatedAt)
	}
	firstUpdatedAt := updatedAt

	// Re-applying the same issued_at is not newer and is discarded.
	obsResult, err = db.ObserveRequest(ctx, observation)
	if err != nil || obsResult.Applied {
		t.Fatalf("equal-issued observation: result=%+v err=%v, want discarded", obsResult, err)
	}

	// A newer observation with the same pending set is idempotent for waits but
	// advances runtime_observed_at without bumping updated_at.
	refreshed := observation
	refreshed.IssuedAt = dbClock(t, ctx, conn)
	obsResult, err = db.ObserveRequest(ctx, refreshed)
	if err != nil || !obsResult.Applied || len(obsResult.Opened) != 0 {
		t.Fatalf("repeat observe: result=%+v err=%v", obsResult, err)
	}
	var waitCount int
	if err := conn.QueryRow(ctx, `SELECT count(*) FROM vela.request_waits WHERE request_uuid=$1`, request.ID).Scan(&waitCount); err != nil || waitCount != 2 {
		t.Fatalf("wait count after repeat = %d err=%v, want 2", waitCount, err)
	}
	if err := conn.QueryRow(ctx, `SELECT runtime_state, runtime_observed_at, updated_at
		FROM vela.agent_requests WHERE id=$1`, request.ID).Scan(&runtimeState, &observedAt, &updatedAt); err != nil {
		t.Fatal(err)
	}
	if !observedAt.Valid || !observedAt.Time.Equal(refreshed.IssuedAt) {
		t.Fatalf("refreshed runtime_observed_at = %+v, want %v", observedAt, refreshed.IssuedAt)
	}
	if !updatedAt.Equal(firstUpdatedAt) {
		t.Fatalf("idempotent observation bumped updated_at: %v -> %v", firstUpdatedAt, updatedAt)
	}

	// Older issued_at is discarded entirely.
	stale := refreshed
	stale.IssuedAt = issued
	stale.RuntimeState = "running"
	stale.PendingInputs = []domain.PendingInput{{ID: "pi_stale", Kind: "custom"}}
	obsResult, err = db.ObserveRequest(ctx, stale)
	if err != nil || obsResult.Applied {
		t.Fatalf("stale observe: result=%+v err=%v, want discarded", obsResult, err)
	}
	if _, err := getWaitByPending(t, ctx, conn, request.ID, "pi_stale"); !errors.Is(err, pgx.ErrNoRows) {
		t.Fatalf("stale observation inserted a wait: err=%v", err)
	}
	if err := conn.QueryRow(ctx, `SELECT runtime_state, runtime_observed_at FROM vela.agent_requests WHERE id=$1`, request.ID).
		Scan(&runtimeState, &observedAt); err != nil {
		t.Fatal(err)
	}
	if runtimeState.String != "interrupted" || !observedAt.Time.Equal(refreshed.IssuedAt) {
		t.Fatalf("stale observation changed request state: %+v / %+v", runtimeState, observedAt)
	}

	// A pending disappearing from the runtime is voided/cleared.
	disappearing := refreshed
	disappearing.IssuedAt = dbClock(t, ctx, conn)
	disappearing.RuntimeState = "waiting"
	disappearing.PendingInputs = refreshed.PendingInputs[1:]
	obsResult, err = db.ObserveRequest(ctx, disappearing)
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

	// Empty/absent pendingInputs clears the last open wait; omitted GET state
	// writes NULL (unknown) instead of preserving the previous cache value.
	empty := refreshed
	empty.IssuedAt = dbClock(t, ctx, conn)
	empty.RuntimeState = ""
	empty.PendingInputs = nil
	obsResult, err = db.ObserveRequest(ctx, empty)
	if err != nil || !obsResult.Applied {
		t.Fatalf("observe empty: result=%+v err=%v", obsResult, err)
	}
	pi2, err = getWaitByPending(t, ctx, conn, request.ID, "pi_2")
	if err != nil || pi2.State != "void" || !pi2.ClearedAt.Valid {
		t.Fatalf("cleared last wait = %+v err=%v", pi2, err)
	}
	if err := conn.QueryRow(ctx, `SELECT runtime_state FROM vela.agent_requests WHERE id=$1`, request.ID).Scan(&runtimeState); err != nil {
		t.Fatal(err)
	}
	if runtimeState.Valid {
		t.Fatalf("omitted GET state left previous runtime_state cached: %+v", runtimeState)
	}

	// Invalid observations are discarded: cancel intent, wrong submission, queued.
	cancelled := createAdmittedRequest(t, ctx, db, conn, "observe-cancelled", 78)
	if _, err := conn.Exec(ctx, `UPDATE vela.agent_requests SET cancel_requested_at=clock_timestamp() WHERE id=$1`, cancelled.ID); err != nil {
		t.Fatal(err)
	}
	if result, err := db.ObserveRequest(ctx, domain.RequestObservation{
		RequestID: cancelled.ID, SubmissionID: 78, IssuedAt: dbClock(t, ctx, conn), RuntimeState: "interrupted",
		PendingInputs: []domain.PendingInput{{ID: "pi_x", Kind: "tool_approval"}},
	}); err != nil || result.Applied {
		t.Fatalf("cancel-intent observe = result:%+v err:%v", result, err)
	}
	wrongSubmission := createAdmittedRequest(t, ctx, db, conn, "observe-submission", 79)
	if result, err := db.ObserveRequest(ctx, domain.RequestObservation{
		RequestID: wrongSubmission.ID, SubmissionID: 999, IssuedAt: dbClock(t, ctx, conn), RuntimeState: "interrupted",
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
	// Realistic GET response with pendingInputs and optional state omitted.
	runtime.set(91, `{"status":"placed","pendingInputs":[{"id":"pi_1","kind":"tool_approval","name":"bash","arguments":{"command":"ls"}}]}`, "placed")
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	runCtx, stop := context.WithCancel(ctx)
	defer stop()
	go (&worker.Reconciler{
		Store: db, Resolver: fixedResolver{runtime}, Interval: 10 * time.Millisecond, Logger: logger,
	}).Run(runCtx)
	go (&worker.Harvester{Store: db, Resolver: fixedResolver{runtime}, Interval: 10 * time.Millisecond, Logger: logger}).Run(runCtx)
	eventually(t, 5*time.Second, func() bool {
		wait, err := getWaitByPending(t, ctx, conn, request.ID, "pi_1")
		return err == nil && wait.State == "open" && displayHasArguments(wait.Display)
	})
	var runtimeState pgtype.Text
	var observedAt pgtype.Timestamptz
	var updatedBefore time.Time
	if err := conn.QueryRow(ctx, `SELECT runtime_state, runtime_observed_at, updated_at FROM vela.agent_requests WHERE id=$1`,
		request.ID).Scan(&runtimeState, &observedAt, &updatedBefore); err != nil {
		t.Fatal(err)
	}
	if runtimeState.Valid {
		t.Fatalf("GET without state must leave runtime_state NULL: %+v", runtimeState)
	}
	if !observedAt.Valid {
		t.Fatal("reconciler observation did not persist runtime_observed_at")
	}
	time.Sleep(50 * time.Millisecond)
	var count int
	var updatedAfter time.Time
	if err := conn.QueryRow(ctx, `SELECT count(*) FROM vela.request_waits WHERE request_uuid=$1`, request.ID).Scan(&count); err != nil || count != 1 {
		t.Fatalf("repeated reconciliation created %d waits err=%v, want 1", count, err)
	}
	if err := conn.QueryRow(ctx, `SELECT updated_at FROM vela.agent_requests WHERE id=$1`, request.ID).Scan(&updatedAfter); err != nil {
		t.Fatal(err)
	}
	if !updatedAfter.Equal(updatedBefore) {
		t.Fatalf("repeated identical poll bumped updated_at: %v -> %v", updatedBefore, updatedAfter)
	}
	if err := conn.QueryRow(ctx, `SELECT runtime_state FROM vela.agent_requests WHERE id=$1`, request.ID).Scan(&runtimeState); err != nil {
		t.Fatal(err)
	}
	if runtimeState.Valid {
		t.Fatalf("repeated GET without state cached a value: %+v", runtimeState)
	}

	// Explicit GET state is cached without bumping visible updated_at.
	runtime.set(91, `{"status":"placed","state":"interrupted","pendingInputs":[{"id":"pi_1","kind":"tool_approval","name":"bash","arguments":{"command":"ls"}}]}`, "placed")
	eventually(t, 5*time.Second, func() bool {
		var state pgtype.Text
		err := conn.QueryRow(ctx, `SELECT runtime_state FROM vela.agent_requests WHERE id=$1`, request.ID).Scan(&state)
		return err == nil && state.Valid && state.String == "interrupted"
	})
	if err := conn.QueryRow(ctx, `SELECT updated_at FROM vela.agent_requests WHERE id=$1`, request.ID).Scan(&updatedAfter); err != nil {
		t.Fatal(err)
	}
	if !updatedAfter.Equal(updatedBefore) {
		t.Fatalf("runtime_state cache update bumped updated_at: %v -> %v", updatedBefore, updatedAfter)
	}
	wait, err := getWaitByPending(t, ctx, conn, request.ID, "pi_1")
	if err != nil || wait.State != "open" || !displayHasArguments(wait.Display) {
		t.Fatalf("wait changed on state-only observation: %+v err=%v", wait, err)
	}

	// A newer observation where the pending disappeared voids/cleans the wait.
	runtime.set(91, `{"status":"placed","state":"running"}`, "placed")
	eventually(t, 5*time.Second, func() bool {
		wait, err := getWaitByPending(t, ctx, conn, request.ID, "pi_1")
		return err == nil && wait.State == "void" && wait.ClearedAt.Valid && !displayHasArguments(wait.Display)
	})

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
	if err := conn.QueryRow(ctx, `SELECT max(version) FROM vela.schema_migrations`).Scan(&version); err != nil || version != migrations.Version {
		t.Fatalf("schema version = %d err=%v, want %d", version, err, migrations.Version)
	}
	var origin string
	var callDepth int
	var runtimeState pgtype.Text
	var runtimeObservedAt pgtype.Timestamptz
	if err := conn.QueryRow(ctx, `SELECT origin, call_depth, runtime_state, runtime_observed_at FROM vela.agent_requests WHERE id=$1`, requestID).
		Scan(&origin, &callDepth, &runtimeState, &runtimeObservedAt); err != nil {
		t.Fatal(err)
	}
	if origin != "tenant" || callDepth != 0 || runtimeState.Valid || runtimeObservedAt.Valid {
		t.Fatalf("upgraded request defaults = origin:%q depth:%d state:%+v observed:%+v", origin, callDepth, runtimeState, runtimeObservedAt)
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

func TestObserveRequestDisappearanceCutoffProtectsNewerWaits(t *testing.T) {
	ctx, db, conn := setupNotifyTest(t)
	request := createAdmittedRequest(t, ctx, db, conn, "observe-cutoff", 95)
	firstIssued := dbClock(t, ctx, conn)
	result, err := db.ObserveRequest(ctx, domain.RequestObservation{
		RequestID: request.ID, SubmissionID: 95, IssuedAt: firstIssued,
		PendingInputs: []domain.PendingInput{{ID: "pi_old", Kind: "tool_approval", Arguments: json.RawMessage(`{"command":"ls"}`)}},
	})
	if err != nil || !result.Applied || len(result.Opened) != 1 {
		t.Fatalf("observe old wait: result=%+v err=%v", result, err)
	}
	cutoff := dbClock(t, ctx, conn)
	deadline := time.Now().Add(time.Hour)
	insertSubmissionWait(t, ctx, conn, request, "pi_new", "tool_approval",
		`{"id":"pi_new","kind":"tool_approval","arguments":{"command":"pwd"}}`, deadline)

	// An empty observation issued before pi_new existed voids the older wait
	// but must not touch the newer wait.
	result, err = db.ObserveRequest(ctx, domain.RequestObservation{
		RequestID: request.ID, SubmissionID: 95, IssuedAt: cutoff,
	})
	if err != nil || !result.Applied {
		t.Fatalf("observe cutoff empty: result=%+v err=%v", result, err)
	}
	oldWait, err := getWaitByPending(t, ctx, conn, request.ID, "pi_old")
	if err != nil || oldWait.State != "void" || !oldWait.ClearedAt.Valid || displayHasArguments(oldWait.Display) {
		t.Fatalf("old wait after cutoff observation = %+v err=%v", oldWait, err)
	}
	newWait, err := getWaitByPending(t, ctx, conn, request.ID, "pi_new")
	if err != nil || newWait.State != "open" || !displayHasArguments(newWait.Display) {
		t.Fatalf("newer wait was voided by older empty observation = %+v err=%v", newWait, err)
	}

	// A newer observation lists pi_new and advances runtime_observed_at.
	newIssued := dbClock(t, ctx, conn)
	result, err = db.ObserveRequest(ctx, domain.RequestObservation{
		RequestID: request.ID, SubmissionID: 95, IssuedAt: newIssued,
		PendingInputs: []domain.PendingInput{{ID: "pi_new", Kind: "tool_approval"}},
	})
	if err != nil || !result.Applied || len(result.Opened) != 0 {
		t.Fatalf("observe newer listing: result=%+v err=%v", result, err)
	}
	// A stale empty observation with an older issued_at is discarded entirely.
	result, err = db.ObserveRequest(ctx, domain.RequestObservation{
		RequestID: request.ID, SubmissionID: 95, IssuedAt: cutoff,
	})
	if err != nil || result.Applied {
		t.Fatalf("stale empty observation: result=%+v err=%v, want discarded", result, err)
	}
	newWait, err = getWaitByPending(t, ctx, conn, request.ID, "pi_new")
	if err != nil || newWait.State != "open" {
		t.Fatalf("stale empty observation voided newer wait = %+v err=%v", newWait, err)
	}

	// A fresh empty observation issued after pi_new was created voids it.
	result, err = db.ObserveRequest(ctx, domain.RequestObservation{
		RequestID: request.ID, SubmissionID: 95, IssuedAt: dbClock(t, ctx, conn),
	})
	if err != nil || !result.Applied {
		t.Fatalf("observe fresh empty: result=%+v err=%v", result, err)
	}
	newWait, err = getWaitByPending(t, ctx, conn, request.ID, "pi_new")
	if err != nil || newWait.State != "void" || !newWait.ClearedAt.Valid {
		t.Fatalf("newer wait after fresh disappearance = %+v err=%v", newWait, err)
	}
}

func TestObserveRequestClearsMissingAcceptedOnlyBeforeIssuedAt(t *testing.T) {
	ctx, db, conn := setupNotifyTest(t)
	request := createAdmittedRequest(t, ctx, db, conn, "observe-accepted-cutoff", 96)
	var oldAccepted, oldVoid uuid.UUID
	if err := conn.QueryRow(ctx, `INSERT INTO vela.request_waits
		(tenant_id, agent_id, subject_type, request_uuid, submission_id, pending_id, kind, display,
		 state, deadline_at, resolution_kind, resolution_source, resolution, accepted_at)
		VALUES ($1, $2, 'submission_input', $3, 96, 'p-acc-old', 'tool_approval',
		 '{"id":"p-acc-old","kind":"tool_approval","arguments":{"command":"ls"}}',
		 'accepted', clock_timestamp() + interval '1 hour', 'approve', 'user', '{"kind":"approve"}', clock_timestamp())
		RETURNING id`, request.TenantID, request.AgentID, request.ID).Scan(&oldAccepted); err != nil {
		t.Fatal(err)
	}
	if err := conn.QueryRow(ctx, `INSERT INTO vela.request_waits
		(tenant_id, agent_id, subject_type, request_uuid, submission_id, pending_id, kind, display,
		 state, deadline_at, resolution_source)
		VALUES ($1, $2, 'submission_input', $3, 96, 'p-void-old', 'tool_approval',
		 '{"id":"p-void-old","kind":"tool_approval","arguments":{"command":"ls"}}',
		 'void', clock_timestamp() + interval '1 hour', 'runtime')
		RETURNING id`, request.TenantID, request.AgentID, request.ID).Scan(&oldVoid); err != nil {
		t.Fatal(err)
	}
	cutoff := dbClock(t, ctx, conn)
	var newAccepted uuid.UUID
	if err := conn.QueryRow(ctx, `INSERT INTO vela.request_waits
		(tenant_id, agent_id, subject_type, request_uuid, submission_id, pending_id, kind, display,
		 state, deadline_at, resolution_kind, resolution_source, resolution, accepted_at)
		VALUES ($1, $2, 'submission_input', $3, 96, 'p-acc-new', 'tool_approval',
		 '{"id":"p-acc-new","kind":"tool_approval","arguments":{"command":"pwd"}}',
		 'accepted', clock_timestamp() + interval '1 hour', 'approve', 'user', '{"kind":"approve"}', clock_timestamp())
		RETURNING id`, request.TenantID, request.AgentID, request.ID).Scan(&newAccepted); err != nil {
		t.Fatal(err)
	}
	result, err := db.ObserveRequest(ctx, domain.RequestObservation{
		RequestID: request.ID, SubmissionID: 96, IssuedAt: cutoff,
	})
	if err != nil || !result.Applied {
		t.Fatalf("observe cutoff empty: result=%+v err=%v", result, err)
	}
	oldAccRow, err := getWaitByPending(t, ctx, conn, request.ID, "p-acc-old")
	if err != nil || oldAccRow.ID != oldAccepted || oldAccRow.State != "accepted" ||
		!oldAccRow.ClearedAt.Valid || len(oldAccRow.Resolution) != 0 || displayHasArguments(oldAccRow.Display) {
		t.Fatalf("old accepted wait after disappearance = %+v err=%v", oldAccRow, err)
	}
	oldVoidRow, err := getWaitByPending(t, ctx, conn, request.ID, "p-void-old")
	if err != nil || oldVoidRow.ID != oldVoid || oldVoidRow.State != "void" ||
		!oldVoidRow.ClearedAt.Valid || displayHasArguments(oldVoidRow.Display) {
		t.Fatalf("old void wait after disappearance = %+v err=%v", oldVoidRow, err)
	}
	newAccRow, err := getWaitByPending(t, ctx, conn, request.ID, "p-acc-new")
	if err != nil || newAccRow.ID != newAccepted || newAccRow.State != "accepted" ||
		newAccRow.ClearedAt.Valid || len(newAccRow.Resolution) == 0 || !displayHasArguments(newAccRow.Display) {
		t.Fatalf("newer accepted wait was cleared early = %+v err=%v", newAccRow, err)
	}
	result, err = db.ObserveRequest(ctx, domain.RequestObservation{
		RequestID: request.ID, SubmissionID: 96, IssuedAt: dbClock(t, ctx, conn),
	})
	if err != nil || !result.Applied {
		t.Fatalf("observe fresh empty: result=%+v err=%v", result, err)
	}
	newAccRow, err = getWaitByPending(t, ctx, conn, request.ID, "p-acc-new")
	if err != nil || !newAccRow.ClearedAt.Valid || len(newAccRow.Resolution) != 0 || displayHasArguments(newAccRow.Display) {
		t.Fatalf("newer accepted wait after fresh disappearance = %+v err=%v", newAccRow, err)
	}
}

func TestObserveRequestVoidsOnlyOpenWaits(t *testing.T) {
	ctx, db, conn := setupNotifyTest(t)
	request := createAdmittedRequest(t, ctx, db, conn, "observe-void-range", 97)
	deadline := time.Now().Add(time.Hour)
	openWait := insertSubmissionWait(t, ctx, conn, request, "p-open", "tool_approval",
		`{"id":"p-open","kind":"tool_approval","arguments":{"command":"ls"}}`, deadline)
	var resolvedWait, deliveringWait uuid.UUID
	if err := conn.QueryRow(ctx, `INSERT INTO vela.request_waits
		(tenant_id, agent_id, subject_type, request_uuid, submission_id, pending_id, kind, state,
		 deadline_at, resolution_kind, resolution)
		VALUES ($1, $2, 'submission_input', $3, 97, 'p-resolved', 'tool_approval', 'resolved',
		 $4, 'approve', '{"kind":"approve"}') RETURNING id`,
		request.TenantID, request.AgentID, request.ID, deadline).Scan(&resolvedWait); err != nil {
		t.Fatal(err)
	}
	if err := conn.QueryRow(ctx, `INSERT INTO vela.request_waits
		(tenant_id, agent_id, subject_type, request_uuid, submission_id, pending_id, kind, state,
		 deadline_at, resolution_kind, resolution, claim_gen)
		VALUES ($1, $2, 'submission_input', $3, 97, 'p-delivering', 'tool_approval', 'delivering',
		 $4, 'approve', '{"kind":"approve"}', 1) RETURNING id`,
		request.TenantID, request.AgentID, request.ID, deadline).Scan(&deliveringWait); err != nil {
		t.Fatal(err)
	}
	result, err := db.ObserveRequest(ctx, domain.RequestObservation{
		RequestID: request.ID, SubmissionID: 97, IssuedAt: dbClock(t, ctx, conn),
	})
	if err != nil || !result.Applied {
		t.Fatalf("observe empty: result=%+v err=%v", result, err)
	}
	openRow, err := getWaitByPending(t, ctx, conn, request.ID, "p-open")
	if err != nil || openRow.ID != openWait || openRow.State != "void" || !openRow.ClearedAt.Valid {
		t.Fatalf("open wait after disappearance = %+v err=%v", openRow, err)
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

func TestObserveRequestNoOpPollAdvancesObservationWithoutVisibleUpdateOrNotify(t *testing.T) {
	ctx, db, conn := setupNotifyTest(t)
	request := createAdmittedRequest(t, ctx, db, conn, "observe-no-churn", 98)
	observation := domain.RequestObservation{
		RequestID: request.ID, SubmissionID: 98, IssuedAt: dbClock(t, ctx, conn),
		RuntimeState:  "interrupted",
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
	var updatedBefore time.Time
	if err := conn.QueryRow(ctx, `SELECT updated_at FROM vela.agent_requests WHERE id=$1`, request.ID).Scan(&updatedBefore); err != nil {
		t.Fatal(err)
	}
	refreshed := observation
	refreshed.IssuedAt = dbClock(t, ctx, conn)
	result, err = db.ObserveRequest(ctx, refreshed)
	if err != nil || !result.Applied || len(result.Opened) != 0 {
		t.Fatalf("refresh observe: result=%+v err=%v", result, err)
	}
	var runtimeState pgtype.Text
	var observedAt pgtype.Timestamptz
	var updatedAfter time.Time
	if err := conn.QueryRow(ctx, `SELECT runtime_state, runtime_observed_at, updated_at
		FROM vela.agent_requests WHERE id=$1`, request.ID).Scan(&runtimeState, &observedAt, &updatedAfter); err != nil {
		t.Fatal(err)
	}
	if !observedAt.Valid || !observedAt.Time.Equal(refreshed.IssuedAt) {
		t.Fatalf("issued_at advancement not persisted: %+v want %v", observedAt, refreshed.IssuedAt)
	}
	if runtimeState.String != "interrupted" || !updatedAfter.Equal(updatedBefore) {
		t.Fatalf("no-op poll state = %+v updated %v want %v", runtimeState, updatedAfter, updatedBefore)
	}
	waitCtx, cancel := context.WithTimeout(ctx, 250*time.Millisecond)
	_, waitErr := listener.WaitForNotification(waitCtx)
	cancel()
	if waitErr == nil {
		t.Fatal("no-op observation emitted a NOTIFY")
	}

	// A runtime_state-only cache update also avoids updated_at and NOTIFY.
	stateChange := refreshed
	stateChange.IssuedAt = dbClock(t, ctx, conn)
	stateChange.RuntimeState = "waiting"
	result, err = db.ObserveRequest(ctx, stateChange)
	if err != nil || !result.Applied || len(result.Opened) != 0 {
		t.Fatalf("state-only observe: result=%+v err=%v", result, err)
	}
	if err := conn.QueryRow(ctx, `SELECT runtime_state, runtime_observed_at, updated_at
		FROM vela.agent_requests WHERE id=$1`, request.ID).Scan(&runtimeState, &observedAt, &updatedAfter); err != nil {
		t.Fatal(err)
	}
	if runtimeState.String != "waiting" || !observedAt.Time.Equal(stateChange.IssuedAt) || !updatedAfter.Equal(updatedBefore) {
		t.Fatalf("state-only observe state=%+v observed=%+v updated=%v", runtimeState, observedAt, updatedAfter)
	}
	waitCtx, cancel = context.WithTimeout(ctx, 250*time.Millisecond)
	_, waitErr = listener.WaitForNotification(waitCtx)
	cancel()
	if waitErr == nil {
		t.Fatal("state-only observation emitted a NOTIFY")
	}

	// Older observations are discarded and cannot void the newer wait.
	stale := stateChange
	stale.IssuedAt = observation.IssuedAt
	stale.PendingInputs = nil
	if result, err := db.ObserveRequest(ctx, stale); err != nil || result.Applied {
		t.Fatalf("stale observe: result=%+v err=%v, want discarded", result, err)
	}
	wait, err := getWaitByPending(t, ctx, conn, request.ID, "pi_1")
	if err != nil || wait.State != "open" {
		t.Fatalf("stale observation voided wait: %+v err=%v", wait, err)
	}
}

func TestAcceptWaitClearsRuntimeStateAndRejectsStaleObservations(t *testing.T) {
	ctx, db, conn := setupNotifyTest(t)
	request := createAdmittedRequest(t, ctx, db, conn, "accept-wait", 99)
	var waitID uuid.UUID
	if err := conn.QueryRow(ctx, `INSERT INTO vela.request_waits
		(tenant_id, agent_id, subject_type, request_uuid, submission_id, pending_id, kind, display,
		 state, deadline_at, resolution_kind, resolution_source, resolution, claim_gen)
		VALUES ($1, $2, 'submission_input', $3, 99, 'p-accept', 'tool_approval',
		 '{"id":"p-accept","kind":"tool_approval","arguments":{"command":"ls"}}',
		 'delivering', clock_timestamp() + interval '1 hour', 'approve', 'user', '{"kind":"approve"}', 2)
		RETURNING id`, request.TenantID, request.AgentID, request.ID).Scan(&waitID); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.Exec(ctx, `UPDATE vela.agent_requests
		SET runtime_state='interrupted',
		    runtime_observed_at=clock_timestamp() - interval '1 minute',
		    updated_at=clock_timestamp() - interval '1 minute'
		WHERE id=$1`, request.ID); err != nil {
		t.Fatal(err)
	}
	var staleObserved time.Time
	var updatedBefore time.Time
	if err := conn.QueryRow(ctx, `SELECT runtime_observed_at, updated_at FROM vela.agent_requests WHERE id=$1`, request.ID).
		Scan(&staleObserved, &updatedBefore); err != nil {
		t.Fatal(err)
	}
	for _, mutation := range []struct {
		name     string
		claimGen int64
		want     bool
	}{
		{name: "wrong claim generation", claimGen: 1, want: false},
		{name: "matching claim generation", claimGen: 2, want: true},
		{name: "already accepted", claimGen: 2, want: false},
	} {
		accepted, err := db.AcceptWait(ctx, waitID, mutation.claimGen)
		if err != nil || accepted != mutation.want {
			t.Fatalf("%s: accepted=%v err=%v, want %v", mutation.name, accepted, err, mutation.want)
		}
	}
	wait, err := getWaitByPending(t, ctx, conn, request.ID, "p-accept")
	if err != nil || wait.ID != waitID || wait.State != "accepted" || wait.ClearedAt.Valid {
		t.Fatalf("accepted wait = %+v err=%v", wait, err)
	}
	var resolution map[string]string
	if err := json.Unmarshal(wait.Resolution, &resolution); err != nil || resolution["kind"] != "approve" ||
		wait.ResolutionKind.String != "approve" || wait.ResolutionSource.String != "user" ||
		!displayHasArguments(wait.Display) {
		t.Fatalf("accepted wait lost resolution/display: %+v err=%v", wait, err)
	}
	var acceptedAt pgtype.Timestamptz
	var claimGen int64
	if err := conn.QueryRow(ctx, `SELECT accepted_at, claim_gen FROM vela.request_waits WHERE id=$1`, waitID).
		Scan(&acceptedAt, &claimGen); err != nil {
		t.Fatal(err)
	}
	if !acceptedAt.Valid || claimGen != 2 {
		t.Fatalf("accepted_at=%+v claim_gen=%d", acceptedAt, claimGen)
	}
	var runtimeState pgtype.Text
	var observedAt pgtype.Timestamptz
	var updatedAfter time.Time
	if err := conn.QueryRow(ctx, `SELECT runtime_state, runtime_observed_at, updated_at FROM vela.agent_requests WHERE id=$1`, request.ID).
		Scan(&runtimeState, &observedAt, &updatedAfter); err != nil {
		t.Fatal(err)
	}
	if runtimeState.Valid || !observedAt.Valid || !observedAt.Time.After(staleObserved) || !updatedAfter.After(updatedBefore) {
		t.Fatalf("accept request state=%+v observed=%+v (before %v) updated=%v (before %v)",
			runtimeState, observedAt, staleObserved, updatedAfter, updatedBefore)
	}

	// A pre-acceptance observation (even empty/interrupted) cannot clear the
	// runtime_state cache or void the accepted wait.
	acceptedObservedAt := observedAt.Time
	result, err := db.ObserveRequest(ctx, domain.RequestObservation{
		RequestID: request.ID, SubmissionID: 99, IssuedAt: staleObserved, RuntimeState: "interrupted",
	})
	if err != nil || result.Applied {
		t.Fatalf("pre-acceptance observation: result=%+v err=%v, want discarded", result, err)
	}
	if err := conn.QueryRow(ctx, `SELECT runtime_state, runtime_observed_at FROM vela.agent_requests WHERE id=$1`, request.ID).
		Scan(&runtimeState, &observedAt); err != nil {
		t.Fatal(err)
	}
	if runtimeState.Valid || !observedAt.Time.Equal(acceptedObservedAt) {
		t.Fatalf("stale observation changed accepted request: state=%+v observed=%+v want %v", runtimeState, observedAt, acceptedObservedAt)
	}
	wait, err = getWaitByPending(t, ctx, conn, request.ID, "p-accept")
	if err != nil || wait.State != "accepted" || wait.ClearedAt.Valid {
		t.Fatalf("stale observation cleared accepted wait: %+v err=%v", wait, err)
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
