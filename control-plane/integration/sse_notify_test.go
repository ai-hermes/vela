//go:build integration

package integration

import (
	"bufio"
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/api"
	"github.com/ai-hermes/vela/control-plane/internal/store"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

func setupNotifyTest(t *testing.T, options ...store.OpenOption) (context.Context, *store.Store, *pgx.Conn) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	t.Cleanup(cancel)
	resetInfrastructure(t, ctx)
	db, err := store.Open(ctx, testDatabaseURL, options...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(db.Close)
	if err := db.MigrateWithBootstrap(ctx, testBootstrap()); err != nil {
		t.Fatal(err)
	}
	seedTestAPIKey(t, ctx)
	conn, err := pgx.Connect(ctx, testDatabaseURL)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close(context.Background()) })
	return ctx, db, conn
}

func createNotifyRequest(t *testing.T, ctx context.Context, db *store.Store, requestID string) uuid.UUID {
	t.Helper()
	agentID, err := db.DefaultAgent(ctx, "integration")
	if err != nil {
		t.Fatal(err)
	}
	request, created, err := db.CreateRequest(ctx, "integration", agentID, requestID, "default", "hello")
	if err != nil || !created {
		t.Fatalf("create request: created=%v err=%v", created, err)
	}
	return request.ID
}

func openEventsStream(t *testing.T, ctx context.Context, baseURL string, id uuid.UUID) (*http.Response, <-chan string) {
	t.Helper()
	request, err := http.NewRequestWithContext(ctx, http.MethodGet,
		baseURL+"/v1/requests/"+id.String()+"/events", nil)
	if err != nil {
		t.Fatal(err)
	}
	request.Header.Set("Authorization", "Bearer "+testAPIToken)
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	if response.StatusCode != http.StatusOK {
		_ = response.Body.Close()
		t.Fatalf("SSE status = %d", response.StatusCode)
	}
	lines := make(chan string, 256)
	go func() {
		defer close(lines)
		scanner := bufio.NewScanner(response.Body)
		for scanner.Scan() {
			lines <- scanner.Text()
		}
	}()
	return response, lines
}

func awaitSSEContains(t *testing.T, lines <-chan string, needle string, timeout time.Duration) {
	t.Helper()
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	for {
		select {
		case line, ok := <-lines:
			if !ok {
				t.Fatalf("SSE closed before %q", needle)
			}
			if strings.Contains(line, needle) {
				return
			}
		case <-timer.C:
			t.Fatalf("timed out waiting for SSE line containing %q", needle)
		}
	}
}

func awaitSSEClosed(t *testing.T, lines <-chan string, timeout time.Duration) {
	t.Helper()
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	for {
		select {
		case _, ok := <-lines:
			if !ok {
				return
			}
		case <-timer.C:
			t.Fatal("timed out waiting for SSE stream to close")
		}
	}
}

func TestEventsNotifyDrivesUpdatesAndTerminalCloses(t *testing.T) {
	ctx, db, conn := setupNotifyTest(t)
	requestID := createNotifyRequest(t, ctx, db, "notify-request")
	server := httptest.NewServer(api.API{
		Store: db, Health: db,
		// A one-minute fallback makes any prompt update prove notification delivery.
		EventPollInterval: time.Minute, HeartbeatInterval: time.Hour,
	}.Router())
	defer server.Close()

	streamCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	response, lines := openEventsStream(t, streamCtx, server.URL, requestID)
	defer response.Body.Close()
	awaitSSEContains(t, lines, `"status":"queued"`, 3*time.Second)

	started := time.Now()
	if _, err := conn.Exec(ctx,
		`UPDATE vela.agent_requests SET status='admitted', actor_submission_id=77, updated_at=clock_timestamp() WHERE id=$1`,
		requestID); err != nil {
		t.Fatal(err)
	}
	awaitSSEContains(t, lines, `"status":"admitted"`, 2*time.Second)
	if elapsed := time.Since(started); elapsed >= 2*time.Second {
		t.Fatalf("admitted frame took %v; fallback poll is one minute", elapsed)
	}

	started = time.Now()
	if _, err := conn.Exec(ctx,
		`UPDATE vela.agent_requests SET status='completed', result=$2, updated_at=clock_timestamp() WHERE id=$1`,
		requestID, `{"status":"done","answerEntry":{"model":[]}}`); err != nil {
		t.Fatal(err)
	}
	awaitSSEContains(t, lines, `"status":"completed"`, 2*time.Second)
	if elapsed := time.Since(started); elapsed >= 2*time.Second {
		t.Fatalf("terminal frame took %v; fallback poll is one minute", elapsed)
	}
	awaitSSEClosed(t, lines, 2*time.Second)
	eventually(t, 2*time.Second, func() bool { return db.ActiveRequestSubscriptions() == 0 })
}

// pollingOnlyStore hides the Store's RequestNotifier methods so the SSE
// handler has to rely on its fallback poll.
type pollingOnlyStore struct {
	api.RequestStore
}

func TestEventsFallbackPollWithoutNotifier(t *testing.T) {
	ctx, db, conn := setupNotifyTest(t)
	requestID := createNotifyRequest(t, ctx, db, "fallback-request")
	server := httptest.NewServer(api.API{
		Store: pollingOnlyStore{db}, Health: db,
		EventPollInterval: 50 * time.Millisecond, HeartbeatInterval: time.Hour,
	}.Router())
	defer server.Close()

	streamCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	response, lines := openEventsStream(t, streamCtx, server.URL, requestID)
	defer response.Body.Close()
	awaitSSEContains(t, lines, `"status":"queued"`, 3*time.Second)

	if _, err := conn.Exec(ctx,
		`UPDATE vela.agent_requests SET status='completed', result=$2, updated_at=clock_timestamp() WHERE id=$1`,
		requestID, `{"status":"done","answerEntry":{"model":[]}}`); err != nil {
		t.Fatal(err)
	}
	awaitSSEContains(t, lines, `"status":"completed"`, 2*time.Second)
	awaitSSEClosed(t, lines, 2*time.Second)
}

func TestEventsUnsubscribesOnClientDisconnect(t *testing.T) {
	ctx, db, _ := setupNotifyTest(t)
	requestID := createNotifyRequest(t, ctx, db, "disconnect-request")
	server := httptest.NewServer(api.API{
		Store: db, Health: db,
		EventPollInterval: time.Minute, HeartbeatInterval: time.Hour,
	}.Router())
	defer server.Close()

	streamCtx, cancel := context.WithCancel(ctx)
	response, lines := openEventsStream(t, streamCtx, server.URL, requestID)
	awaitSSEContains(t, lines, `"status":"queued"`, 3*time.Second)
	eventually(t, 2*time.Second, func() bool { return db.ActiveRequestSubscriptions() == 1 })

	cancel()
	_ = response.Body.Close()
	eventually(t, 2*time.Second, func() bool { return db.ActiveRequestSubscriptions() == 0 })
}

func TestEventsRevocationClosesStream(t *testing.T) {
	t.Run("on_fallback_poll", func(t *testing.T) {
		ctx, db, conn := setupNotifyTest(t)
		requestID := createNotifyRequest(t, ctx, db, "revoked-poll-request")
		server := httptest.NewServer(api.API{
			Store: db, Health: db,
			EventPollInterval: 100 * time.Millisecond, HeartbeatInterval: time.Hour,
		}.Router())
		defer server.Close()

		streamCtx, cancel := context.WithCancel(ctx)
		defer cancel()
		response, lines := openEventsStream(t, streamCtx, server.URL, requestID)
		defer response.Body.Close()
		awaitSSEContains(t, lines, `"status":"queued"`, 3*time.Second)

		if _, err := conn.Exec(ctx,
			`UPDATE vela.tenant_api_keys SET revoked_at=clock_timestamp() WHERE tenant_id='integration'`); err != nil {
			t.Fatal(err)
		}
		awaitSSEClosed(t, lines, 2*time.Second)
		eventually(t, 2*time.Second, func() bool { return db.ActiveRequestSubscriptions() == 0 })
	})

	t.Run("on_notification", func(t *testing.T) {
		ctx, db, conn := setupNotifyTest(t)
		requestID := createNotifyRequest(t, ctx, db, "revoked-notify-request")
		server := httptest.NewServer(api.API{
			Store: db, Health: db,
			EventPollInterval: time.Minute, HeartbeatInterval: time.Hour,
		}.Router())
		defer server.Close()

		streamCtx, cancel := context.WithCancel(ctx)
		defer cancel()
		response, lines := openEventsStream(t, streamCtx, server.URL, requestID)
		defer response.Body.Close()
		awaitSSEContains(t, lines, `"status":"queued"`, 3*time.Second)

		if _, err := conn.Exec(ctx,
			`UPDATE vela.tenant_api_keys SET revoked_at=clock_timestamp() WHERE tenant_id='integration'`); err != nil {
			t.Fatal(err)
		}
		if _, err := conn.Exec(ctx,
			`UPDATE vela.agent_requests SET last_error='probe', updated_at=clock_timestamp() WHERE id=$1`,
			requestID); err != nil {
			t.Fatal(err)
		}
		awaitSSEClosed(t, lines, 2*time.Second)
		eventually(t, 2*time.Second, func() bool { return db.ActiveRequestSubscriptions() == 0 })
	})
}
