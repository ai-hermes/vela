//go:build integration

package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/actor"
	"github.com/ai-hermes/vela/control-plane/internal/api"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/ai-hermes/vela/control-plane/internal/store"
	"github.com/ai-hermes/vela/control-plane/internal/stream"
	"github.com/ai-hermes/vela/control-plane/internal/worker"
	"github.com/ai-hermes/vela/control-plane/migrations"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

const adminToken = "integration-admin-token-32-characters"

type fakeProber struct{}

func (fakeProber) Probe(_ context.Context, in domain.Registration) (domain.Binding, error) {
	if in.ActorName == "probe-failure" {
		return domain.Binding{}, errors.New("unavailable")
	}
	return domain.Binding{ClusterID: in.ClusterID, Atespace: in.Atespace, ActorName: in.ActorName,
		ActorUID: "uid-" + in.ActorName, HarnessID: "test:" + in.Atespace + "/" + in.ActorName, CredentialRef: in.CredentialRef}, nil
}

type routedRuntime struct{ name string }

func (r routedRuntime) Ready(context.Context) error {
	if r.name == "broken" {
		return errors.New("offline")
	}
	return nil
}
func (r routedRuntime) Submit(_ context.Context, input actor.SubmitRequest) (actor.Submission, error) {
	return actor.Submission{RequestID: input.RequestID, SubmissionID: 1}, nil
}
func (r routedRuntime) Query(context.Context, int64) (json.RawMessage, string, error) {
	raw, _ := json.Marshal(map[string]string{"status": "done", "actor": r.name})
	return raw, "done", nil
}

type routedResolver struct{ db *store.Store }

func (r routedResolver) Resolve(ctx context.Context, req domain.Request) (actor.Runtime, error) {
	b, err := r.db.GetBinding(ctx, req.BindingID)
	if err != nil {
		return nil, err
	}
	if b.TenantID != req.TenantID || b.AgentID != req.AgentID || b.HarnessID != req.HarnessID {
		return nil, errors.New("wrong route")
	}
	return routedRuntime{name: b.ActorName}, nil
}

func call(t *testing.T, base, method, path, token string, input any, status int, output any) {
	t.Helper()
	var body io.Reader
	if input != nil {
		raw, _ := json.Marshal(input)
		body = bytes.NewReader(raw)
	}
	req, err := http.NewRequest(method, base+path, body)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Content-Type", "application/json")
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	if res.StatusCode != status {
		// Never print response bodies: key issuance responses contain credentials.
		t.Fatalf("%s %s status=%d expected=%d", method, path, res.StatusCode, status)
	}
	if output != nil {
		if err := json.NewDecoder(res.Body).Decode(output); err != nil {
			t.Fatal(err)
		}
	}
}

func newRegistry(t *testing.T) (context.Context, *store.Store, *httptest.Server) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
	t.Cleanup(cancel)
	resetInfrastructure(t, ctx)
	db, err := store.Open(ctx, testDatabaseURL)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(db.Close)
	if err := db.MigrateWithBootstrap(ctx, testBootstrap()); err != nil {
		t.Fatal(err)
	}
	seedTestAPIKey(t, ctx)
	server := httptest.NewServer(api.API{Store: db, Health: db, AdminToken: adminToken, Prober: fakeProber{}, EventPollInterval: 10 * time.Millisecond}.Router())
	t.Cleanup(server.Close)
	return ctx, db, server
}

func register(t *testing.T, base, tenant, name string) domain.RegisteredAgent {
	t.Helper()
	var result domain.RegisteredAgent
	call(t, base, "POST", "/admin/v1/tenants/"+tenant+"/agents", adminToken, domain.Registration{
		Name: name, ActorName: name, ClusterID: "substrate", Atespace: "test", CredentialRef: "vela",
	}, 201, &result)
	return result
}

func TestRegistryTenantIsolationAndDynamicPipeline(t *testing.T) {
	ctx, db, server := newRegistry(t)
	call(t, server.URL, "POST", "/admin/v1/tenants", adminToken, map[string]string{"id": "other"}, 201, nil)
	var otherKey domain.APIKey
	call(t, server.URL, "POST", "/admin/v1/tenants/other/api-keys", adminToken, nil, 201, &otherKey)
	a := register(t, server.URL, "integration", "actor-a")
	b := register(t, server.URL, "integration", "actor-b")
	c := register(t, server.URL, "other", "actor-c")
	broken := register(t, server.URL, "integration", "broken")
	for _, path := range []string{"/v1/agents/" + a.Agent.ID.String(), "/v1/agents/" + b.Agent.ID.String()} {
		call(t, server.URL, "GET", path, otherKey.Key, nil, 404, nil)
	}
	call(t, server.URL, "POST", "/v1/agents/"+a.Agent.ID.String()+"/requests", otherKey.Key, map[string]string{"prompt": "hello"}, 404, nil)
	call(t, server.URL, "GET", "/admin/v1/tenants/integration/agents", testAPIToken, nil, 401, nil)
	call(t, server.URL, "GET", "/v1/agents", adminToken, nil, 401, nil)
	call(t, server.URL, "POST", "/v1/agents/"+a.Agent.ID.String()+"/requests", testAPIToken,
		map[string]string{"prompt": "hello", "tenantId": "other"}, 400, nil)

	redisStream, err := stream.Open(ctx, testRedisAddr, "", 0, "test:routes", "test-routes", "worker")
	if err != nil {
		t.Fatal(err)
	}
	defer redisStream.Close()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	resolver := routedResolver{db}
	stop := runWorkers(ctx,
		(&worker.Relay{Store: db, Stream: redisStream, Interval: 10 * time.Millisecond, Logger: logger}).Run,
		(&worker.Dispatcher{Store: db, Stream: redisStream, Resolver: resolver, MinIdle: 100 * time.Millisecond, Logger: logger}).Run,
		(&worker.Reconciler{Store: db, Resolver: resolver, Interval: 10 * time.Millisecond, Logger: logger}).Run,
		(&worker.Harvester{Store: db, Resolver: resolver, Interval: 10 * time.Millisecond, Logger: logger}).Run)
	defer stop()
	for _, test := range []struct {
		agent domain.RegisteredAgent
		key   string
	}{{broken, testAPIToken}, {a, testAPIToken}, {b, testAPIToken}, {c, otherKey.Key}} {
		var response struct {
			Request domain.Request `json:"request"`
		}
		path := "/v1/agents/" + test.agent.Agent.ID.String() + "/requests"
		body := map[string]string{"requestId": "same-request", "prompt": "hello"}
		call(t, server.URL, "POST", path, test.key, body, 202, &response)
		if test.agent.Agent.ID == broken.Agent.ID {
			continue
		}
		eventually(t, 5*time.Second, func() bool {
			req, err := db.GetRequestByID(ctx, response.Request.ID)
			return err == nil && req.Status == "completed" && req.ActorSubmissionID != nil && *req.ActorSubmissionID == 1 &&
				strings.Contains(string(req.Result), test.agent.Binding.ActorName)
		})
		var retry struct {
			Request domain.Request `json:"request"`
			Created bool           `json:"created"`
		}
		call(t, server.URL, "POST", path, test.key, body, 202, &retry)
		if retry.Created || retry.Request.ID != response.Request.ID {
			t.Fatal("idempotency changed request")
		}
		call(t, server.URL, "POST", path, test.key, map[string]string{"requestId": "same-request", "prompt": "changed"}, 409, nil)
		if test.key == testAPIToken {
			call(t, server.URL, "GET", "/v1/requests/"+response.Request.ID.String(), otherKey.Key, nil, 404, nil)
			call(t, server.URL, "GET", "/v1/requests/"+response.Request.ID.String()+"/events", otherKey.Key, nil, 404, nil)
		}
	}
	var public map[string]any
	call(t, server.URL, "GET", "/v1/agents", testAPIToken, nil, 200, &public)
	raw, _ := json.Marshal(public)
	if bytes.Contains(raw, []byte("credentialRef")) || bytes.Contains(raw, []byte("actorUid")) {
		t.Fatal("route exposed to tenant")
	}
	call(t, server.URL, "POST", "/admin/v1/tenants/other/agents", adminToken, domain.Registration{
		Name: "steal", ClusterID: "substrate", Atespace: "test", ActorName: "actor-a", CredentialRef: "vela",
	}, 409, nil)
	call(t, server.URL, "PATCH", "/admin/v1/tenants/integration/agents/"+a.Agent.ID.String(), adminToken,
		map[string]any{"enabled": false, "actorName": "other"}, 400, nil)
}

func TestAggregateIDValidationDefaultAndIdempotency(t *testing.T) {
	ctx, db, server := newRegistry(t)
	agentID, err := db.DefaultAgent(ctx, "integration")
	if err != nil {
		t.Fatal(err)
	}
	agentPath := "/v1/agents/" + agentID.String() + "/requests"
	conn, err := pgx.Connect(ctx, testDatabaseURL)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(ctx)

	invalid := []string{
		"",
		"Upper",
		"-lead",
		"trail-",
		"a.b",
		"a_b",
		"a:b",
		"has space",
		strings.Repeat("a", 64),
	}
	for _, aggregateID := range invalid {
		for _, path := range []string{agentPath} {
			raw, _ := json.Marshal(map[string]string{
				"requestId": "invalid", "prompt": "hello", "aggregateId": aggregateID,
			})
			req, err := http.NewRequest(http.MethodPost, server.URL+path, bytes.NewReader(raw))
			if err != nil {
				t.Fatal(err)
			}
			req.Header.Set("Authorization", "Bearer "+testAPIToken)
			req.Header.Set("Content-Type", "application/json")
			res, err := http.DefaultClient.Do(req)
			if err != nil {
				t.Fatal(err)
			}
			var body struct {
				Error string `json:"error"`
			}
			decodeErr := json.NewDecoder(res.Body).Decode(&body)
			res.Body.Close()
			if res.StatusCode != http.StatusBadRequest || decodeErr != nil || body.Error != "invalid aggregateId" {
				t.Fatalf("aggregateId %q on %s: status=%d error=%q decode=%v",
					aggregateID, path, res.StatusCode, body.Error, decodeErr)
			}
		}
	}
	var persisted int
	if err := conn.QueryRow(ctx, "SELECT count(*) FROM vela.agent_requests").Scan(&persisted); err != nil || persisted != 0 {
		t.Fatalf("invalid aggregateId persisted %d requests, err=%v", persisted, err)
	}

	var omitted struct {
		Request domain.Request `json:"request"`
		Created bool           `json:"created"`
	}
	call(t, server.URL, "POST", agentPath, testAPIToken,
		map[string]string{"requestId": "omitted", "prompt": "hello"}, 202, &omitted)
	if !omitted.Created || omitted.Request.AggregateID != "default" {
		t.Fatalf("omitted aggregateId response = %#v", omitted)
	}
	var detail struct {
		Request domain.Request `json:"request"`
	}
	call(t, server.URL, "GET", "/v1/requests/"+omitted.Request.ID.String(), testAPIToken, nil, 200, &detail)
	if detail.Request.AggregateID != "default" {
		t.Fatalf("detail aggregateId = %q", detail.Request.AggregateID)
	}

	var retry struct {
		Request domain.Request `json:"request"`
		Created bool           `json:"created"`
	}
	call(t, server.URL, "POST", agentPath, testAPIToken,
		map[string]string{"requestId": "omitted", "prompt": "hello", "aggregateId": "default"}, 202, &retry)
	if retry.Created || retry.Request.ID != omitted.Request.ID || retry.Request.AggregateID != "default" {
		t.Fatalf("explicit default retry = %#v", retry)
	}
	call(t, server.URL, "POST", agentPath, testAPIToken,
		map[string]string{"requestId": "omitted", "prompt": "hello", "aggregateId": "other"}, 409, nil)

	var explicit struct {
		Request domain.Request `json:"request"`
		Created bool           `json:"created"`
	}
	call(t, server.URL, "POST", agentPath, testAPIToken,
		map[string]string{"requestId": "grouped", "prompt": "hello", "aggregateId": "team-a"}, 202, &explicit)
	if !explicit.Created || explicit.Request.AggregateID != "team-a" {
		t.Fatalf("explicit aggregateId response = %#v", explicit)
	}
	call(t, server.URL, "POST", agentPath, testAPIToken,
		map[string]string{"requestId": "grouped", "prompt": "hello", "aggregateId": "team-a"}, 202, &retry)
	if retry.Created || retry.Request.ID != explicit.Request.ID || retry.Request.AggregateID != "team-a" {
		t.Fatalf("same payload retry = %#v", retry)
	}
	call(t, server.URL, "POST", agentPath, testAPIToken,
		map[string]string{"requestId": "grouped", "prompt": "hello", "aggregateId": "team-b"}, 409, nil)
	call(t, server.URL, "POST", agentPath, testAPIToken,
		map[string]string{"requestId": "grouped", "prompt": "changed", "aggregateId": "team-a"}, 409, nil)

	maxLabel := strings.Repeat("a", 63)
	call(t, server.URL, "POST", agentPath, testAPIToken,
		map[string]string{"requestId": "max-label", "prompt": "hello", "aggregateId": maxLabel}, 202, &explicit)
	if explicit.Request.AggregateID != maxLabel {
		t.Fatalf("max label aggregateId = %q", explicit.Request.AggregateID)
	}
}

func TestConcurrentSubmissionDisableAndImmutableRoutes(t *testing.T) {
	ctx, db, server := newRegistry(t)
	a := register(t, server.URL, "integration", "concurrent")
	var wg sync.WaitGroup
	ids := make(chan uuid.UUID, 16)
	failures := make(chan error, 16)
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			req, _, err := db.CreateRequest(ctx, "integration", a.Agent.ID, "shared", "default", "hello")
			if err != nil {
				failures <- err
				return
			}
			ids <- req.ID
		}()
	}
	wg.Wait()
	close(ids)
	close(failures)
	for err := range failures {
		t.Fatal(err)
	}
	var id uuid.UUID
	for got := range ids {
		if id != uuid.Nil && id != got {
			t.Fatal("duplicate requests")
		}
		id = got
	}
	conn, err := pgx.Connect(ctx, testDatabaseURL)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(ctx)
	var count int
	if err := conn.QueryRow(ctx, "SELECT count(*) FROM vela.outbox WHERE aggregate_id=$1", id).Scan(&count); err != nil || count != 1 {
		t.Fatalf("outbox count=%d err=%v", count, err)
	}
	if _, err := db.SetAgentEnabled(ctx, "integration", a.Agent.ID, false); err != nil {
		t.Fatal(err)
	}
	if req, created, err := db.CreateRequest(ctx, "integration", a.Agent.ID, "shared", "default", "hello"); err != nil || created || req.ID != id {
		t.Fatal("disabled retry must preserve request")
	}
	if _, _, err := db.CreateRequest(ctx, "integration", a.Agent.ID, "new", "default", "hello"); !errors.Is(err, store.ErrAgentDisabled) {
		t.Fatalf("expected disabled, got %v", err)
	}
	if _, err := conn.Exec(ctx, "UPDATE vela.actor_bindings SET actor_name='replacement' WHERE id=$1", a.Binding.ID); err == nil {
		t.Fatal("binding was mutable")
	}
	if _, err := conn.Exec(ctx, "DELETE FROM vela.actor_bindings WHERE id=$1", a.Binding.ID); err == nil {
		t.Fatal("binding was deleted")
	}
	if _, err := conn.Exec(ctx, "UPDATE vela.agent_requests SET harness_id='other' WHERE id=$1", id); err == nil {
		t.Fatal("request route was mutable")
	}
}

func TestKeyRevocationClosesSSE(t *testing.T) {
	ctx, db, server := newRegistry(t)
	key, err := db.IssueKey(ctx, "integration")
	if err != nil {
		t.Fatal(err)
	}
	id, err := db.DefaultAgent(ctx, "integration")
	if err != nil {
		t.Fatal(err)
	}
	req, _, err := db.CreateRequest(ctx, "integration", id, "stream", "default", "hello")
	if err != nil {
		t.Fatal(err)
	}
	httpReq, _ := http.NewRequestWithContext(ctx, "GET", server.URL+"/v1/requests/"+req.ID.String()+"/events", nil)
	httpReq.Header.Set("Authorization", "Bearer "+key.Key)
	res, err := http.DefaultClient.Do(httpReq)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	if res.StatusCode != 200 {
		t.Fatal("SSE not accepted")
	}
	closed := make(chan error, 1)
	go func() { _, err := io.Copy(io.Discard, res.Body); closed <- err }()
	call(t, server.URL, "DELETE", "/admin/v1/tenants/integration/api-keys/"+key.ID.String(), adminToken, nil, 204, nil)
	select {
	case err := <-closed:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("revoked SSE stayed open")
	}
	call(t, server.URL, "GET", "/v1/requests/"+req.ID.String(), key.Key, nil, 401, nil)
	call(t, server.URL, "POST", "/v1/agents/"+id.String()+"/requests", key.Key, map[string]string{"prompt": "hello"}, 401, nil)
	if _, err := db.Authenticate(ctx, testAPIToken); err != nil {
		t.Fatal("revoking one key affected other key")
	}
	current, err := db.GetRequestByID(ctx, req.ID)
	if err != nil || current.Status != "queued" {
		t.Fatal("revocation cancelled durable request")
	}
}

func TestDisableCommitSerializesWithNewSubmission(t *testing.T) {
	ctx, db, server := newRegistry(t)
	a := register(t, server.URL, "integration", "disable-race")
	conn, err := pgx.Connect(ctx, testDatabaseURL)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(ctx)
	tx, err := conn.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	// Hold the same row lock as the admin PATCH (FOR UPDATE, which conflicts
	// with admission's FOR KEY SHARE); submission must wait for commit and
	// observe disabled rather than using a stale enabled value.
	var locked uuid.UUID
	if err := tx.QueryRow(ctx, "SELECT id FROM vela.agents WHERE tenant_id=$1 AND id=$2 FOR UPDATE",
		"integration", a.Agent.ID).Scan(&locked); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, "UPDATE vela.agents SET enabled=false WHERE tenant_id=$1 AND id=$2",
		"integration", a.Agent.ID); err != nil {
		t.Fatal(err)
	}
	submitted := make(chan error, 1)
	go func() {
		_, _, err := db.CreateRequest(ctx, "integration", a.Agent.ID, "race", "default", "hello")
		submitted <- err
	}()
	eventually(t, 3*time.Second, func() bool {
		var waiting bool
		err := conn.QueryRow(ctx, `SELECT EXISTS (
SELECT 1 FROM pg_stat_activity WHERE datname=current_database()
AND pid<>pg_backend_pid() AND wait_event_type='Lock' AND query LIKE '%FOR KEY SHARE%')`).Scan(&waiting)
		return err == nil && waiting
	})
	select {
	case <-submitted:
		t.Fatal("submission bypassed disabling transaction")
	default:
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if err := <-submitted; !errors.Is(err, store.ErrAgentDisabled) {
		t.Fatalf("submission after disable commit: %v", err)
	}
	var requests int
	if err := conn.QueryRow(ctx, "SELECT count(*) FROM vela.agent_requests WHERE agent_id=$1", a.Agent.ID).
		Scan(&requests); err != nil || requests != 0 {
		t.Fatalf("disabled request persisted: count=%d err=%v", requests, err)
	}
}

func TestAgentAdmissionForKeyShareAllowsConcurrentSubmissions(t *testing.T) {
	ctx, db, server := newRegistry(t)
	// This lock regression intentionally creates more than the default
	// concurrent quota. Quota admission has its own focused coverage.
	zero := int64(0)
	if _, err := db.UpdateTenantQuota(ctx, "integration", domain.TenantQuotaPatch{
		MaxConcurrent: domain.TenantQuotaOverridePatch{Set: true, Value: &zero},
	}, "test"); err != nil {
		t.Fatal(err)
	}
	a := register(t, server.URL, "integration", "keyshare-concurrent")
	conn, err := pgx.Connect(ctx, testDatabaseURL)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(ctx)
	observer, err := pgx.Connect(ctx, testDatabaseURL)
	if err != nil {
		t.Fatal(err)
	}
	defer observer.Close(ctx)

	// Admission uses FOR KEY SHARE, so it must not block behind another
	// admission holding the same compatible lock on the Agent row.
	tx, err := conn.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	var locked uuid.UUID
	if err := tx.QueryRow(ctx, "SELECT id FROM vela.agents WHERE tenant_id=$1 AND id=$2 FOR KEY SHARE",
		"integration", a.Agent.ID).Scan(&locked); err != nil {
		t.Fatal(err)
	}
	admitted := make(chan error, 1)
	go func() {
		_, _, err := db.CreateRequest(ctx, "integration", a.Agent.ID, "keyshare-overlap", "default", "hello")
		admitted <- err
	}()
	select {
	case err := <-admitted:
		if err != nil {
			t.Fatalf("admission under FOR KEY SHARE: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("admission blocked behind FOR KEY SHARE lock")
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}

	// Concurrent submissions with different requestIds all admit exactly once.
	const n = 16
	var wg sync.WaitGroup
	ids := make(chan uuid.UUID, n)
	failures := make(chan error, n)
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			request, created, err := db.CreateRequest(ctx, "integration", a.Agent.ID,
				"keyshare-"+uuid.NewString(), "default", "hello")
			if err != nil {
				failures <- err
				return
			}
			if !created {
				failures <- errors.New("concurrent distinct requestId was not created")
				return
			}
			ids <- request.ID
		}()
	}
	wg.Wait()
	close(ids)
	close(failures)
	for err := range failures {
		t.Fatal(err)
	}
	seen := make(map[uuid.UUID]bool, n)
	for id := range ids {
		if seen[id] {
			t.Fatalf("duplicate request id %s", id)
		}
		seen[id] = true
	}
	if len(seen) != n {
		t.Fatalf("admitted requests = %d, want %d", len(seen), n)
	}
	var requests, outbox int
	if err := observer.QueryRow(ctx, "SELECT count(*) FROM vela.agent_requests WHERE agent_id=$1",
		a.Agent.ID).Scan(&requests); err != nil || requests != n+1 {
		t.Fatalf("persisted requests = %d err=%v, want %d", requests, err, n+1)
	}
	if err := observer.QueryRow(ctx, `SELECT count(*) FROM vela.outbox o
JOIN vela.agent_requests r ON r.id=o.aggregate_id WHERE r.agent_id=$1`, a.Agent.ID).Scan(&outbox); err != nil || outbox != n+1 {
		t.Fatalf("queued outbox rows = %d err=%v, want %d", outbox, err, n+1)
	}
}

func TestDisableUsesForUpdateConflictsWithKeyShareAdmission(t *testing.T) {
	ctx, db, server := newRegistry(t)
	a := register(t, server.URL, "integration", "keyshare-disable")
	conn, err := pgx.Connect(ctx, testDatabaseURL)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(ctx)
	observer, err := pgx.Connect(ctx, testDatabaseURL)
	if err != nil {
		t.Fatal(err)
	}
	defer observer.Close(ctx)

	tx, err := conn.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	var locked uuid.UUID
	if err := tx.QueryRow(ctx, "SELECT id FROM vela.agents WHERE tenant_id=$1 AND id=$2 FOR KEY SHARE",
		"integration", a.Agent.ID).Scan(&locked); err != nil {
		t.Fatal(err)
	}
	disabled := make(chan error, 1)
	go func() {
		_, err := db.SetAgentEnabled(ctx, "integration", a.Agent.ID, false)
		disabled <- err
	}()
	eventually(t, 3*time.Second, func() bool {
		var waiting bool
		err := observer.QueryRow(ctx, `SELECT EXISTS (
SELECT 1 FROM pg_stat_activity WHERE datname=current_database()
AND pid<>pg_backend_pid() AND wait_event_type='Lock'
AND query LIKE '%vela.agents%FOR UPDATE%')`).Scan(&waiting)
		return err == nil && waiting
	})
	select {
	case err := <-disabled:
		t.Fatalf("disable bypassed FOR KEY SHARE admission lock: %v", err)
	default:
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if err := <-disabled; err != nil {
		t.Fatalf("disable after admission commit: %v", err)
	}
	if _, _, err := db.CreateRequest(ctx, "integration", a.Agent.ID, "after-disable", "default", "hello"); !errors.Is(err, store.ErrAgentDisabled) {
		t.Fatalf("new request after disable commit: %v", err)
	}
	var requests int
	if err := observer.QueryRow(ctx, "SELECT count(*) FROM vela.agent_requests WHERE agent_id=$1",
		a.Agent.ID).Scan(&requests); err != nil || requests != 0 {
		t.Fatalf("requests persisted after disable: count=%d err=%v", requests, err)
	}
}

func TestConcurrentAgentEnableDisableAndAdmissionNoDeadlock(t *testing.T) {
	ctx, db, server := newRegistry(t)
	a := register(t, server.URL, "integration", "toggle-race")
	const toggles = 8
	const admissions = 16
	var wg sync.WaitGroup
	failures := make(chan error, toggles+admissions)
	for i := 0; i < toggles; i++ {
		wg.Add(1)
		go func(enabled bool) {
			defer wg.Done()
			if _, err := db.SetAgentEnabled(ctx, "integration", a.Agent.ID, enabled); err != nil {
				failures <- err
			}
		}(i%2 == 0)
	}
	for i := 0; i < admissions; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, _, err := db.CreateRequest(ctx, "integration", a.Agent.ID,
				"toggle-race-"+uuid.NewString(), "default", "hello")
			if err != nil && !errors.Is(err, store.ErrAgentDisabled) {
				failures <- err
			}
		}()
	}
	wg.Wait()
	close(failures)
	for err := range failures {
		t.Fatalf("concurrent enable/disable/admission: %v", err)
	}
	if _, err := db.SetAgentEnabled(ctx, "integration", a.Agent.ID, false); err != nil {
		t.Fatal(err)
	}
	if _, _, err := db.CreateRequest(ctx, "integration", a.Agent.ID, "post-toggle-race", "default", "hello"); !errors.Is(err, store.ErrAgentDisabled) {
		t.Fatalf("new request after final disable: %v", err)
	}
	conn, err := pgx.Connect(ctx, testDatabaseURL)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(ctx)
	var count int
	if err := conn.QueryRow(ctx, "SELECT count(*) FROM vela.agent_requests WHERE agent_id=$1", a.Agent.ID).Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count > admissions {
		t.Fatalf("persisted requests = %d, want <= %d", count, admissions)
	}
}

func TestMigrationRefusesUnmappedHistoryAndPreservesIDs(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	resetInfrastructure(t, ctx)
	conn, err := pgx.Connect(ctx, testDatabaseURL)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(ctx)
	if _, err := conn.Exec(ctx, migrations.Initial); err != nil {
		t.Fatal(err)
	}
	id := uuid.New()
	if _, err := conn.Exec(ctx, `INSERT INTO vela.agent_requests(id,tenant_id,harness_id,request_id,prompt,prompt_hash,status,actor_submission_id)
VALUES($1,'integration','substrate-vela:vela-runtime/runtime-1','legacy','hello',$2,'admitted',53)`, id, domain.HashPrompt("hello")); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.Exec(ctx, `INSERT INTO vela.outbox(aggregate_id,event_type,payload) VALUES($1,'agent.request.queued.v1','{}')`, id); err != nil {
		t.Fatal(err)
	}
	db, err := store.Open(ctx, testDatabaseURL)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err := db.Migrate(ctx); err == nil || !strings.Contains(err.Error(), "lack explicit") {
		t.Fatalf("unmapped migration result: %v", err)
	}
	var exists bool
	if err := conn.QueryRow(ctx, "SELECT to_regclass('vela.agents') IS NOT NULL").Scan(&exists); err != nil || exists {
		t.Fatal("failed migration was not rolled back")
	}
	migrateConcurrently(t, ctx, db)
	req, err := db.GetRequestByID(ctx, id)
	if err != nil || req.ActorSubmissionID == nil || *req.ActorSubmissionID != 53 || req.BindingID == uuid.Nil {
		t.Fatalf("lost legacy identity: %v", err)
	}
	retry, created, err := db.CreateRequest(ctx, "integration", req.AgentID, "legacy", "default", "hello")
	if err != nil || created || retry.ID != id {
		t.Fatal("legacy idempotency changed")
	}
	var count int
	if err := conn.QueryRow(ctx, "SELECT count(*) FROM vela.outbox WHERE aggregate_id=$1", id).Scan(&count); err != nil || count != 1 {
		t.Fatal("legacy outbox changed")
	}
	if err := db.CheckSchema(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestConcurrentRegistrationAndProbeFailure(t *testing.T) {
	ctx, db, server := newRegistry(t)
	in := domain.Registration{Name: "concurrent", ClusterID: "substrate", Atespace: "test", ActorName: "same", CredentialRef: "vela"}
	binding, _ := (fakeProber{}).Probe(ctx, in)
	results := make(chan error, 8)
	for i := 0; i < 8; i++ {
		go func() { _, err := db.RegisterAgent(ctx, "integration", in, binding); results <- err }()
	}
	success := 0
	for i := 0; i < 8; i++ {
		err := <-results
		if err == nil {
			success++
		} else if !errors.Is(err, store.ErrConflict) {
			t.Fatal(err)
		}
	}
	if success != 1 {
		t.Fatalf("successful concurrent registrations=%d", success)
	}
	call(t, server.URL, "POST", "/admin/v1/tenants/integration/agents", adminToken,
		domain.Registration{Name: "bad", ClusterID: "substrate", Atespace: "test", ActorName: "probe-failure", CredentialRef: "vela"}, 503, nil)
	agents, err := db.ListAgents(ctx, "integration")
	if err != nil || len(agents) != 2 {
		t.Fatal("failed registration left partial records")
	}
}

func runWorkers(ctx context.Context, runs ...func(context.Context) error) func() {
	ctx, cancel := context.WithCancel(ctx)
	var wg sync.WaitGroup
	for _, run := range runs {
		wg.Add(1)
		go func(run func(context.Context) error) { defer wg.Done(); _ = run(ctx) }(run)
	}
	return func() { cancel(); wg.Wait() }
}
