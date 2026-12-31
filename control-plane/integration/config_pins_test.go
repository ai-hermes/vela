//go:build integration

package integration

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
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
)

func TestConfigPinDispatchAndRetry(t *testing.T) {
	ctx, db, api := newRegistry(t)
	echo := register(t, api.URL, "integration", "pin-echo")
	legacy := register(t, api.URL, "integration", "pin-legacy")
	path := "/v1/agents/" + echo.Agent.ID.String() + "/requests"
	unpinned := postRequest(t, api.URL+path, "no-active", "hello")
	activate := func(agentID uuid.UUID, name string) domain.ConfigRevision {
		rev := createPinTestRevision(t, ctx, db, agentID, name)
		call(t, api.URL, http.MethodPost, revisionPath("integration", agentID)+"/"+name+"/activate", adminToken, nil, 200, nil)
		return rev
	}
	before := activate(echo.Agent.ID, "rev-before")
	old := postRequest(t, api.URL+path, "old", "hello")
	after := activate(echo.Agent.ID, "rev-after")
	fresh := postRequest(t, api.URL+path, "new", "hello")
	for key, orig := range map[string]uuid.UUID{"old": old.Request.ID, "no-active": unpinned.Request.ID} {
		if replay := postRequest(t, api.URL+path, key, "hello"); replay.Created || replay.Request.ID != orig {
			t.Fatalf("replay %s replaced the first admission: %+v", key, replay)
		}
	}
	legacyRevision := activate(legacy.Agent.ID, "rev-legacy")
	legacyRequest := postRequest(t, api.URL+"/v1/agents/"+legacy.Agent.ID.String()+"/requests", "legacy", "hello")
	assertConfigPin(t, ctx, db, legacyRequest.Request.ID, legacyRevision)

	var mu sync.Mutex
	submissions := make(map[string][]json.RawMessage)
	runtime := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		name, _, _ := net.SplitHostPort(r.Host)
		switch r.URL.Path {
		case "/readyz", "/health":
			_ = json.NewEncoder(w).Encode(map[string]any{"state": "ready", "harnessId": "test:test/" + name,
				"identity": map[string]string{"atespace": "test", "name": name, "uid": "uid-" + name}})
		case "/capabilities":
			features := map[string]any{}
			if name == echo.Agent.Name {
				features["configRevision"] = "echo"
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"harness": "pi-durable", "features": features})
		case "/submissions":
			var input struct {
				RequestID string          `json:"requestId"`
				Config    json.RawMessage `json:"config"`
			}
			if err := json.NewDecoder(r.Body).Decode(&input); err != nil {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			mu.Lock()
			submissions[input.RequestID] = append(submissions[input.RequestID], input.Config)
			first := len(submissions[input.RequestID]) == 1
			mu.Unlock()
			if input.RequestID == "old" && first {
				w.WriteHeader(http.StatusServiceUnavailable)
				return
			}
			w.WriteHeader(http.StatusAccepted)
			_ = json.NewEncoder(w).Encode(actor.Submission{RequestID: input.RequestID, SubmissionID: 1})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer runtime.Close()
	t.Setenv("TEST_ACTOR_TOKEN", "safe-test-actor-token")
	pki := newPhase2PKI(t)
	router := startPhase2Router(t, pki, strings.TrimPrefix(runtime.URL, "http://"))
	resolver, err := actor.NewResolver(db, map[string]actor.Profile{"substrate": {
		RouterAddr: router, Port: 8787, Atespaces: []string{"test"},
		CredentialEnv: map[string]string{"vela": "TEST_ACTOR_TOKEN"},
	}}, 2*time.Second, pki.routerTLS)
	if err != nil {
		t.Fatal(err)
	}
	defer resolver.Close()
	queue, err := stream.Open(ctx, testRedisAddr, "", 0, "test:pins", "test-pin-dispatchers", "test-pin-consumer")
	if err != nil {
		t.Fatal(err)
	}
	defer queue.Close()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	runCtx, stop := context.WithCancel(ctx)
	relay := &worker.Relay{Store: db, Stream: queue, Interval: 10 * time.Millisecond, Logger: logger}
	dispatcher := &worker.Dispatcher{Store: db, Stream: queue, Resolver: resolver, MinIdle: 20 * time.Millisecond,
		RetryBase: 20 * time.Millisecond, Logger: logger}
	var workers sync.WaitGroup
	for _, run := range []func(context.Context) error{relay.Run, dispatcher.Run} {
		workers.Add(1)
		go func() {
			defer workers.Done()
			_ = run(runCtx)
		}()
	}
	defer func() {
		stop()
		workers.Wait()
	}()
	eventually(t, 8*time.Second, func() bool {
		for _, id := range []uuid.UUID{old.Request.ID, fresh.Request.ID, unpinned.Request.ID, legacyRequest.Request.ID} {
			current, err := db.GetRequestByID(ctx, id)
			if err != nil || current.Status != "admitted" {
				return false
			}
		}
		return true
	})

	mu.Lock()
	defer mu.Unlock()
	for key, expected := range map[string][]domain.ConfigRevision{
		"old": {before, before}, "new": {after}, "legacy": {{}}, "no-active": {{}},
	} {
		bodies := submissions[key]
		if len(bodies) != len(expected) {
			t.Fatalf("%s: got %d submissions, want %d", key, len(bodies), len(expected))
		}
		for i, rev := range expected {
			if rev.RevisionID == "" {
				if bodies[i] != nil {
					t.Fatalf("%s: config should be omitted, got %s", key, bodies[i])
				}
				continue
			}
			var ref domain.ConfigReference
			if err := json.Unmarshal(bodies[i], &ref); err != nil || ref.RevisionID != rev.RevisionID || ref.Digest != rev.Digest {
				t.Fatalf("%s: got config %s, want %s/%s, err=%v", key, bodies[i], rev.RevisionID, rev.Digest, err)
			}
		}
	}
}

func TestConfigPinAdmissionSerializesWithRevisionSwitch(t *testing.T) {
	ctx, db, conn := setupNotifyTest(t)
	agentID, err := db.DefaultAgent(ctx, "integration")
	if err != nil {
		t.Fatal(err)
	}
	before := createPinTestRevision(t, ctx, db, agentID, "rev-before")
	after := createPinTestRevision(t, ctx, db, agentID, "rev-after")
	if _, err := db.ActivateConfigRevision(ctx, "integration", agentID, before.RevisionID, "admin", nil); err != nil {
		t.Fatal(err)
	}
	tx, err := conn.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	// Hold activation's Agent lock with a switch that is still uncommitted.
	if _, err := tx.Exec(ctx, `SELECT id FROM vela.agents WHERE tenant_id='integration' AND id=$1 FOR UPDATE`, agentID); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, `UPDATE vela.agent_config_revisions SET status='archived' WHERE id=$1`, before.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, `UPDATE vela.agent_config_revisions SET status='active', activated_at=clock_timestamp() WHERE id=$1`, after.ID); err != nil {
		t.Fatal(err)
	}
	result := make(chan error, 1)
	go func() {
		_, _, err := db.CreateRequest(ctx, "integration", agentID, "concurrent", "default", "hello")
		result <- err
	}()
	eventually(t, 3*time.Second, func() bool {
		var waiting bool
		err := tx.QueryRow(ctx, `SELECT EXISTS (
SELECT 1 FROM pg_stat_activity WHERE pg_backend_pid() = ANY(pg_blocking_pids(pid))
AND query LIKE '%FOR KEY SHARE%')`).Scan(&waiting)
		return err == nil && waiting
	})
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if err := <-result; err != nil {
		t.Fatal(err)
	}
	req, err := db.GetRequestByNaturalKey(ctx, "integration", agentID, "concurrent")
	if err != nil {
		t.Fatal(err)
	}
	assertConfigPin(t, ctx, db, req.ID, after)

	if _, err := conn.Exec(ctx, `
CREATE FUNCTION vela.test_fail_after_config_pin() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF EXISTS (SELECT 1 FROM vela.request_config_pins WHERE request_id = NEW.aggregate_id) THEN
        RAISE EXCEPTION 'test rollback after pin';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER test_fail_after_config_pin BEFORE INSERT ON vela.outbox
FOR EACH ROW EXECUTE FUNCTION vela.test_fail_after_config_pin();`); err != nil {
		t.Fatal(err)
	}
	_, _, err = db.CreateRequest(ctx, "integration", agentID, "rollback", "default", "hello")
	if err == nil || !strings.Contains(err.Error(), "test rollback after pin") {
		t.Fatalf("expected outbox failure after writing pin, got %v", err)
	}
	if _, err := db.GetRequestByNaturalKey(ctx, "integration", agentID, "rollback"); !errors.Is(err, pgx.ErrNoRows) {
		t.Fatalf("rolled-back request is visible: %v", err)
	}
	var count int
	if err := conn.QueryRow(ctx, `SELECT count(*) FROM vela.request_config_pins`).Scan(&count); err != nil || count != 1 {
		t.Fatalf("pins after rollback = %d, want 1, err=%v", count, err)
	}
}

func createPinTestRevision(t *testing.T, ctx context.Context, db *store.Store, agentID uuid.UUID, name string) domain.ConfigRevision {
	t.Helper()
	rev, err := db.CreateConfigRevision(ctx, "integration", agentID, name, json.RawMessage(`{"prompt":"`+name+`"}`), "admin", false)
	if err != nil {
		t.Fatal(err)
	}
	return rev
}

func assertConfigPin(t *testing.T, ctx context.Context, db *store.Store, id uuid.UUID, rev domain.ConfigRevision) {
	t.Helper()
	pin, err := db.GetRequestConfigPin(ctx, id)
	if err != nil || pin == nil || pin.RevisionID != rev.RevisionID || pin.Digest != rev.Digest {
		t.Fatalf("pin = %+v, want %s/%s, err=%v", pin, rev.RevisionID, rev.Digest, err)
	}
}
