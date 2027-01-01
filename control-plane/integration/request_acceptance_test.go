//go:build integration

package integration

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/actor"
	"github.com/ai-hermes/vela/control-plane/internal/api"
	"github.com/ai-hermes/vela/control-plane/internal/store"
	"github.com/ai-hermes/vela/control-plane/migrations"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

func TestMigration052PreservesHistoricalAdmissionAndRecordsNewAdmission(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	resetInfrastructure(t, ctx)
	conn, err := pgx.Connect(ctx, testDatabaseURL)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(context.Background())
	exec := func(sql string, args ...any) {
		t.Helper()
		if _, err := conn.Exec(ctx, sql, args...); err != nil {
			t.Fatal(err)
		}
	}
	exec(`CREATE SCHEMA vela;
CREATE TABLE vela.schema_migrations (version integer PRIMARY KEY, applied_at timestamptz NOT NULL DEFAULT clock_timestamp());`)
	for i, file := range migrations.FileNames[:51] {
		sql, err := migrations.Files.ReadFile(file)
		if err != nil {
			t.Fatal(err)
		}
		exec(string(sql))
		exec(`INSERT INTO vela.schema_migrations(version) VALUES ($1)`, i+1)
	}
	db, err := store.Open(ctx, testDatabaseURL)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	seed := testBootstrap()[0]
	exec(`INSERT INTO vela.tenants (id) VALUES ($1)`, seed.TenantID)
	agent, err := db.RegisterAgent(ctx, seed.TenantID, seed.Registration, seed.Binding)
	if err != nil {
		t.Fatal(err)
	}
	legacyID := uuid.New()
	legacyCancelAt := dbClock(t, ctx, conn)
	exec(`INSERT INTO vela.agent_requests
       (id, tenant_id, harness_id, request_id, prompt, prompt_hash, status, agent_id, binding_id,
        actor_submission_id, cancel_accepted_at)
       VALUES ($1, $2, $3, 'legacy-admission', 'hello', 'hash', 'admitted', $4, $5, 1, $6)`,
		legacyID, seed.TenantID, seed.Binding.HarnessID, agent.Agent.ID, agent.Binding.ID, legacyCancelAt)
	if err := db.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	if err := db.CheckSchema(ctx); err != nil {
		t.Fatal(err)
	}
	if got := readAdmittedAt(t, ctx, conn, legacyID); got != nil {
		t.Fatalf("migration backfilled historical admission: %v", got)
	}
	if legacy, err := db.GetRequestByID(ctx, legacyID); err != nil || legacy.CancelAcceptedAt == nil ||
		!legacy.CancelAcceptedAt.Equal(legacyCancelAt) {
		t.Fatalf("historical cancel confirmation changed: %v, %v", legacy.CancelAcceptedAt, err)
	}

	request, created, err := db.CreateRequest(ctx, seed.TenantID, agent.Agent.ID, "new-admission", "default", "hello")
	if err != nil || !created {
		t.Fatalf("create queued request: %t, %v", created, err)
	}
	if err := db.MarkAdmitted(ctx, request.ID, 0); err == nil {
		t.Fatal("admitted a request without a submission ID")
	}
	if got := readAdmittedAt(t, ctx, conn, request.ID); got != nil {
		t.Fatalf("unconfirmed admission timestamp = %v", got)
	}
	before := dbClock(t, ctx, conn)
	if err := db.MarkAdmitted(ctx, request.ID, 2); err != nil {
		t.Fatal(err)
	}
	first := readAdmittedAt(t, ctx, conn, request.ID)
	if first == nil || first.Before(before) || first.After(dbClock(t, ctx, conn)) {
		t.Fatalf("admitted_at = %v, want DB time of confirmation", first)
	}
	if err := db.MarkAdmitted(ctx, request.ID, 2); err != nil {
		t.Fatal(err)
	}
	if got := readAdmittedAt(t, ctx, conn, request.ID); got == nil || !got.Equal(*first) {
		t.Fatalf("replayed admission timestamp = %v, want %v", got, first)
	}
}

func readAdmittedAt(t *testing.T, ctx context.Context, conn *pgx.Conn, id uuid.UUID) *time.Time {
	t.Helper()
	var admittedAt *time.Time
	if err := conn.QueryRow(ctx, `SELECT admitted_at FROM vela.agent_requests WHERE id = $1`, id).Scan(&admittedAt); err != nil {
		t.Fatal(err)
	}
	return admittedAt
}

func TestSyncCancelRecordsOnlyRuntimeConfirmations(t *testing.T) {
	ctx, db, _ := newRegistry(t)
	conn, err := pgx.Connect(ctx, testDatabaseURL)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(context.Background())
	runtime := &deliveryTestRuntime{}
	server := httptest.NewServer((api.API{Store: db, Resolver: fixedResolver{runtime}}).Router())
	defer server.Close()

	for _, tc := range []struct {
		name, state string
		runtimeErr  error
		local       bool
		status      int
	}{
		{name: "aborted", state: "aborted", status: http.StatusAccepted},
		{name: "already_placed", state: "already_placed", status: http.StatusAccepted},
		{name: "runtime_settled", state: "settled", status: http.StatusOK},
		{name: "local_terminal", state: "settled", local: true, status: http.StatusOK},
		{name: "timeout", runtimeErr: context.DeadlineExceeded, status: http.StatusServiceUnavailable},
		{name: "unknown_result", runtimeErr: errors.New("invalid runtime response"), status: http.StatusServiceUnavailable},
		{name: "submission_missing", runtimeErr: actor.ErrSubmissionNotFound, status: http.StatusServiceUnavailable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			request := createAdmittedRequest(t, ctx, db, conn, tc.name, 42)
			if tc.local {
				if _, err := conn.Exec(ctx, `UPDATE vela.agent_requests SET status = 'completed' WHERE id = $1`, request.ID); err != nil {
					t.Fatal(err)
				}
				request.Status = "completed"
			}
			runtime.setCancel(actor.CancelResult{State: tc.state}, tc.runtimeErr)
			path := "/v1/requests/" + request.ID.String() + "/cancel"
			calls := runtime.cancelCount()
			before := dbClock(t, ctx, conn)
			var result struct {
				Cancel  map[string]string
				Request map[string]any
			}
			call(t, server.URL, http.MethodPost, path, testAPIToken, nil, tc.status, &result)
			if result.Cancel["state"] != tc.state || (tc.state != "" && result.Request["status"] != request.Status) {
				t.Fatalf("cancel response = %+v", result)
			}
			if _, exposed := result.Request["cancelAcceptedAt"]; exposed {
				t.Fatal("cancel response exposes internal timestamp")
			}
			if !tc.local {
				calls++
			}
			if got := runtime.cancelCount(); got != calls {
				t.Fatalf("runtime cancel calls = %d, want %d", got, calls)
			}
			current, err := db.GetRequestByID(ctx, request.ID)
			if err != nil {
				t.Fatal(err)
			}
			if current.Status != request.Status || !current.UpdatedAt.Equal(request.UpdatedAt) ||
				current.CancelRequestedAt != nil || current.CancelAttempts != 0 || current.CancelNextAttemptAt != nil {
				t.Fatalf("cancel changed request status or retry state: %+v", current)
			}
			first := current.CancelAcceptedAt
			if tc.local || tc.runtimeErr != nil {
				if first != nil {
					t.Fatalf("unconfirmed cancel timestamp = %v", first)
				}
				return
			}
			if first == nil || first.Before(before) || first.After(dbClock(t, ctx, conn)) {
				t.Fatalf("cancel_accepted_at = %v, want DB time of confirmation", first)
			}
			call(t, server.URL, http.MethodPost, path, testAPIToken, nil, tc.status, nil)
			current, err = db.GetRequestByID(ctx, request.ID)
			if err != nil || current.CancelAcceptedAt == nil || !current.CancelAcceptedAt.Equal(*first) {
				t.Fatalf("retried cancel timestamp = %v, want %v, error %v", current.CancelAcceptedAt, first, err)
			}
		})
	}
}
