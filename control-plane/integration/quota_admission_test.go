//go:build integration

package integration

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/api"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/ai-hermes/vela/control-plane/internal/metrics"
	"github.com/ai-hermes/vela/control-plane/internal/store"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/prometheus/client_golang/prometheus/testutil"
)

func openQuotaStore(t *testing.T, ctx context.Context, limits domain.TenantQuotaLimits) *store.Store {
	t.Helper()
	db, err := store.Open(ctx, testDatabaseURL, store.WithTenantQuotaDefaults(limits))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(db.Close)
	return db
}

func requireQuotaRejection(t *testing.T, err error, dimension string, minRetry, maxRetry int64) {
	t.Helper()
	var rejection *store.TenantQuotaExceeded
	if !errors.As(err, &rejection) || rejection.Quota != dimension ||
		rejection.RetryAfter < minRetry || rejection.RetryAfter > maxRetry {
		t.Fatalf("quota error = %v, want %s with Retry-After in [%d,%d]", err, dimension, minRetry, maxRetry)
	}
}

func assertReplayRace(t *testing.T, ctx context.Context, create func() (domain.Request, bool, error)) uuid.UUID {
	t.Helper()
	lockConn, err := pgx.Connect(ctx, testDatabaseURL)
	if err != nil {
		t.Fatal(err)
	}
	defer lockConn.Close(ctx)
	tx, err := lockConn.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if _, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock(hashtextextended($1, 0))", "tenant-quota:integration"); err != nil {
		t.Fatal(err)
	}

	type result struct {
		request domain.Request
		created bool
		err     error
	}
	results := make(chan result, 2)
	for range 2 {
		go func() {
			request, created, err := create()
			results <- result{request: request, created: created, err: err}
		}()
	}

	monitor, err := pgx.Connect(ctx, testDatabaseURL)
	if err != nil {
		t.Fatal(err)
	}
	defer monitor.Close(ctx)
	waitErr := func() error {
		deadline := time.Now().Add(5 * time.Second)
		for time.Now().Before(deadline) {
			var waiting int
			err := monitor.QueryRow(ctx, `SELECT count(*) FROM pg_stat_activity
WHERE wait_event_type='Lock' AND application_name='vela-control-plane'`).Scan(&waiting)
			if err == nil && waiting >= 2 {
				return nil
			}
			time.Sleep(20 * time.Millisecond)
		}
		return errors.New("submissions did not both wait for the tenant quota lock")
	}()
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if waitErr != nil {
		t.Fatal(waitErr)
	}

	first, second := <-results, <-results
	if first.err != nil || second.err != nil {
		t.Fatalf("concurrent replay errors: %v / %v", first.err, second.err)
	}
	if first.created == second.created || first.request.ID != second.request.ID {
		t.Fatalf("concurrent replay results: first=%+v/%v second=%+v/%v",
			first.request.ID, first.created, second.request.ID, second.created)
	}
	return first.request.ID
}

func TestTenantQuotaReplayAfterLockSharedAndDedicated(t *testing.T) {
	t.Run("shared", func(t *testing.T) {
		ctx, db, _ := newRegistry(t)
		agentID, err := db.DefaultAgent(ctx, "integration")
		if err != nil {
			t.Fatal(err)
		}
		quotaDB := openQuotaStore(t, ctx, domain.TenantQuotaLimits{MaxConcurrent: 1})
		requestID := uuid.NewString()
		assertReplayRace(t, ctx, func() (domain.Request, bool, error) {
			return quotaDB.CreateRequest(ctx, "integration", agentID, requestID, "default", "replay")
		})
	})

	t.Run("dedicated", func(t *testing.T) {
		ctx, db, server := newDedicatedRegistry(t, &fakeDedicatedAte{})
		agent := registerAgentWithPolicy(t, server.URL, "integration", "quota-dedicated", "dedicated")
		var warmup struct {
			Request domain.Request `json:"request"`
		}
		call(t, server.URL, "POST", "/v1/agents/"+agent.Agent.ID.String()+"/requests", testAPIToken,
			map[string]string{"requestId": "warmup", "prompt": "warmup"}, 202, &warmup)
		conn, err := pgx.Connect(ctx, testDatabaseURL)
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Close(ctx)
		if _, err := conn.Exec(ctx, `UPDATE vela.agent_requests SET status='completed' WHERE id=$1`, warmup.Request.ID); err != nil {
			t.Fatal(err)
		}
		view, err := db.GetAggregateBindingView(ctx, "integration", agent.Agent.ID, "default")
		if err != nil || view.BindingID == nil {
			t.Fatalf("active aggregate binding = %+v err=%v", view, err)
		}
		quotaDB := openQuotaStore(t, ctx, domain.TenantQuotaLimits{MaxConcurrent: 1})
		requestID := uuid.NewString()
		assertReplayRace(t, ctx, func() (domain.Request, bool, error) {
			return quotaDB.CreateRequestWithBinding(ctx, "integration", agent.Agent.ID, *view.BindingID,
				requestID, "default", "replay")
		})
	})
}

func TestTenantQuotaConcurrentAdmissionAcrossReplicas(t *testing.T) {
	ctx, db, _ := newRegistry(t)
	agentID, err := db.DefaultAgent(ctx, "integration")
	if err != nil {
		t.Fatal(err)
	}
	replicas := make([]*store.Store, 4)
	for i := range replicas {
		replicas[i] = openQuotaStore(t, ctx, domain.TenantQuotaLimits{MaxConcurrent: 4})
	}
	const submissions = 24
	rejectionMetric := metrics.Default().TenantQuotaRejections.WithLabelValues("concurrent", "tenant")
	rejectionsBefore := testutil.ToFloat64(rejectionMetric)
	errs := make(chan error, submissions)
	var wg sync.WaitGroup
	for i := range submissions {
		wg.Add(1)
		go func(index int) {
			defer wg.Done()
			_, _, err := replicas[index%len(replicas)].CreateRequest(ctx, "integration", agentID,
				fmt.Sprintf("concurrent-%d", index), "default", "hello")
			errs <- err
		}(i)
	}
	wg.Wait()
	close(errs)
	created := 0
	for err := range errs {
		if err == nil {
			created++
			continue
		}
		requireQuotaRejection(t, err, "concurrent", 5, 5)
	}
	if created != 4 {
		t.Fatalf("created %d requests across replicas, want 4", created)
	}
	if got := testutil.ToFloat64(rejectionMetric); got != rejectionsBefore+submissions-4 {
		t.Fatalf("tenant quota rejection metric = %v, want %v", got, rejectionsBefore+submissions-4)
	}
}

func TestTenantQuotaDimensionsAndHTTPResponse(t *testing.T) {
	ctx, db, _ := newRegistry(t)
	agentID, err := db.DefaultAgent(ctx, "integration")
	if err != nil {
		t.Fatal(err)
	}
	quotaDB := openQuotaStore(t, ctx, domain.TenantQuotaLimits{RPM: 1, DailyTokens: 10})
	first, created, err := quotaDB.CreateRequest(ctx, "integration", agentID, "dimension-first", "default", "hello")
	if err != nil || !created {
		t.Fatalf("first request created=%v err=%v", created, err)
	}
	_, _, err = quotaDB.CreateRequest(ctx, "integration", agentID, "dimension-rpm", "default", "hello")
	requireQuotaRejection(t, err, "rpm", 1, 60)
	if _, created, err := quotaDB.CreateRequest(ctx, "integration", agentID, first.RequestID, "default", "hello"); err != nil || created {
		t.Fatalf("replay under quota pressure created=%v err=%v", created, err)
	}

	conn, err := pgx.Connect(ctx, testDatabaseURL)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(ctx)
	if _, err := conn.Exec(ctx, `INSERT INTO vela.tenant_token_usage(tenant_id,day,used_tokens)
VALUES ('integration',(clock_timestamp() AT TIME ZONE 'UTC')::date,10)`); err != nil {
		t.Fatal(err)
	}
	dailyDB := openQuotaStore(t, ctx, domain.TenantQuotaLimits{DailyTokens: 10})
	_, _, err = dailyDB.CreateRequest(ctx, "integration", agentID, "dimension-daily", "default", "hello")
	requireQuotaRejection(t, err, "daily_tokens", 1, 86400)

	server := httptest.NewServer(api.API{Store: dailyDB, Health: dailyDB}.Router())
	defer server.Close()
	body := strings.NewReader(`{"requestId":"http-quota","prompt":"hello"}`)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost,
		server.URL+"/v1/agents/"+agentID.String()+"/requests", body)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+testAPIToken)
	req.Header.Set("Content-Type", "application/json")
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusTooManyRequests || res.Header.Get("Retry-After") == "" {
		t.Fatalf("HTTP quota status=%d retry=%q", res.StatusCode, res.Header.Get("Retry-After"))
	}
	var response map[string]string
	if err := json.NewDecoder(res.Body).Decode(&response); err != nil || response["error"] != "quota exceeded" ||
		response["quota"] != "daily_tokens" {
		t.Fatalf("HTTP quota response=%v err=%v", response, err)
	}
	if _, err := conn.Exec(ctx, `UPDATE vela.tenant_token_usage SET used_tokens=100 WHERE tenant_id='integration'`); err != nil {
		t.Fatal(err)
	}
	disabled := openQuotaStore(t, ctx, domain.TenantQuotaLimits{})
	if _, created, err := disabled.CreateRequest(ctx, "integration", agentID, "dimensions-disabled", "default", "hello"); err != nil || !created {
		t.Fatalf("disabled quotas rejected request created=%v err=%v", created, err)
	}
}
