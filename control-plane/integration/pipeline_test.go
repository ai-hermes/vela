//go:build integration

package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/actor"
	"github.com/ai-hermes/vela/control-plane/internal/api"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/ai-hermes/vela/control-plane/internal/store"
	"github.com/ai-hermes/vela/control-plane/internal/stream"
	"github.com/ai-hermes/vela/control-plane/internal/worker"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/redis/go-redis/v9"
)

const testAPIToken = "integration-control-token"

var (
	testDatabaseURL = integrationEnv("VELA_TEST_DATABASE_URL", "postgresql://vela:local-vela-only@127.0.0.1:55440/vela?sslmode=disable")
	testRedisAddr   = integrationEnv("VELA_TEST_REDIS_ADDR", "127.0.0.1:56379")
)

func integrationEnv(name, fallback string) string {
	if value := os.Getenv(name); value != "" {
		return value
	}
	return fallback
}

func TestEndToEndPipelineAndIdempotency(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	resetInfrastructure(t, ctx)

	db, err := store.Open(ctx, testDatabaseURL)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	migrateConcurrently(t, ctx, db)
	redisStream, err := stream.Open(ctx, testRedisAddr, "", 0,
		"test:vela:requests", "test-dispatchers", "test-consumer")
	if err != nil {
		t.Fatal(err)
	}
	defer redisStream.Close()

	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	actorClient := &completedActor{}
	runCtx, stop := context.WithCancel(ctx)
	defer stop()
	go (&worker.Relay{Store: db, Stream: redisStream, Interval: 10 * time.Millisecond, Logger: logger}).Run(runCtx)
	go (&worker.Dispatcher{Store: db, Stream: redisStream, Resolver: fixedResolver{actorClient}, MinIdle: 100 * time.Millisecond, Logger: logger}).Run(runCtx)
	go (&worker.Reconciler{Store: db, Resolver: fixedResolver{actorClient}, Interval: 10 * time.Millisecond, Logger: logger}).Run(runCtx)
	go (&worker.Harvester{Store: db, Resolver: fixedResolver{actorClient}, Interval: 10 * time.Millisecond, Logger: logger}).Run(runCtx)

	server := httptest.NewServer(api.API{
		Store: db, Health: db, EventPollInterval: 10 * time.Millisecond,
	}.Router())
	defer server.Close()

	agentID, err := db.DefaultAgent(ctx, "integration")
	if err != nil {
		t.Fatal(err)
	}
	agentPath := "/v1/agents/" + agentID.String() + "/requests"

	first := postRequest(t, server.URL+agentPath, "stable-request", "hello")
	requestID := first.Request.ID
	if !first.Created || first.Request.Status != "queued" {
		t.Fatalf("unexpected first response: %#v", first)
	}

	eventually(t, 10*time.Second, func() bool {
		current := getRequest(t, server.URL, requestID)
		return current.Request.Status == "completed" &&
			current.Request.ActorSubmissionID != nil &&
			*current.Request.ActorSubmissionID == 91
	})
	assertTerminalSSE(t, server.URL, requestID)

	duplicate := postRequest(t, server.URL+agentPath, "stable-request", "hello")
	if duplicate.Created || duplicate.Request.ID != requestID {
		t.Fatalf("idempotent retry created a new request: %#v", duplicate)
	}

	request, err := http.NewRequest(http.MethodPost, server.URL+agentPath,
		bytes.NewBufferString(`{"requestId":"stable-request","prompt":"different"}`))
	if err != nil {
		t.Fatal(err)
	}
	request.Header.Set("Authorization", "Bearer "+testAPIToken)
	request.Header.Set("Content-Type", "application/json")
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusConflict {
		body, _ := io.ReadAll(response.Body)
		t.Fatalf("payload conflict status = %d body=%s", response.StatusCode, body)
	}
}

func assertTerminalSSE(t *testing.T, baseURL string, id uuid.UUID) {
	t.Helper()
	request, err := http.NewRequest(http.MethodGet,
		baseURL+"/v1/requests/"+id.String()+"/events", nil)
	if err != nil {
		t.Fatal(err)
	}
	request.Header.Set("Authorization", "Bearer "+testAPIToken)
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	body, err := io.ReadAll(response.Body)
	if err != nil {
		t.Fatal(err)
	}
	if response.StatusCode != http.StatusOK ||
		!bytes.Contains(body, []byte("event: request")) ||
		!bytes.Contains(body, []byte(`"status":"completed"`)) {
		t.Fatalf("unexpected SSE response status=%d body=%s", response.StatusCode, body)
	}
}

func TestDispatcherReclaimsPendingMessage(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	resetInfrastructure(t, ctx)

	db, err := store.Open(ctx, testDatabaseURL)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err := db.MigrateWithBootstrap(ctx, testBootstrap()); err != nil {
		t.Fatal(err)
	}
	seedTestAPIKey(t, ctx)
	redisStream, err := stream.Open(ctx, testRedisAddr, "", 0,
		"test:vela:requests", "test-dispatchers", "replacement-consumer")
	if err != nil {
		t.Fatal(err)
	}
	defer redisStream.Close()

	agentID, err := db.DefaultAgent(ctx, "integration")
	if err != nil {
		t.Fatal(err)
	}
	request, created, err := db.CreateRequest(ctx, "integration", agentID, "reclaim-request", "default", "hello")
	if err != nil || !created {
		t.Fatalf("create request: created=%v err=%v", created, err)
	}
	if _, err := redisStream.Publish(ctx, domain.OutboxEvent{
		ID: 1, AggregateID: request.ID, EventType: domain.RequestQueuedEvent,
		Payload: json.RawMessage(`{}`),
	}); err != nil {
		t.Fatal(err)
	}

	rawRedis := redis.NewClient(&redis.Options{Addr: testRedisAddr})
	defer rawRedis.Close()
	messages, err := rawRedis.XReadGroup(ctx, &redis.XReadGroupArgs{
		Group: "test-dispatchers", Consumer: "dead-consumer",
		Streams: []string{"test:vela:requests", ">"}, Count: 1,
	}).Result()
	if err != nil || len(messages) != 1 || len(messages[0].Messages) != 1 {
		t.Fatalf("make message pending: messages=%#v err=%v", messages, err)
	}
	if len(messages[0].Messages[0].Values) != 3 ||
		messages[0].Messages[0].Values["aggregate_id"] != request.ID.String() ||
		messages[0].Messages[0].Values["payload"] != nil {
		t.Fatal("stream must contain locator metadata only, never prompt or route payload")
	}
	time.Sleep(30 * time.Millisecond)

	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	runCtx, stop := context.WithCancel(ctx)
	defer stop()
	go (&worker.Dispatcher{
		Store: db, Stream: redisStream, Resolver: fixedResolver{&completedActor{}},
		MinIdle: 20 * time.Millisecond, Logger: logger,
	}).Run(runCtx)

	eventually(t, 5*time.Second, func() bool {
		current, err := db.GetRequestByID(ctx, request.ID)
		return err == nil && current.Status == "admitted" &&
			current.ActorSubmissionID != nil && *current.ActorSubmissionID == 91
	})
	pending, err := rawRedis.XPending(ctx, "test:vela:requests", "test-dispatchers").Result()
	if err != nil {
		t.Fatal(err)
	}
	if pending.Count != 0 {
		t.Fatalf("pending messages after reclaim = %d", pending.Count)
	}
}

type requestEnvelope struct {
	Request struct {
		ID                uuid.UUID `json:"id"`
		Status            string    `json:"status"`
		ActorSubmissionID *int64    `json:"actorSubmissionId"`
	} `json:"request"`
	Created bool `json:"created"`
}

func postRequest(t *testing.T, baseURL, requestID, prompt string) requestEnvelope {
	t.Helper()
	payload, _ := json.Marshal(map[string]string{"requestId": requestID, "prompt": prompt})
	request, err := http.NewRequest(http.MethodPost, baseURL, bytes.NewReader(payload))
	if err != nil {
		t.Fatal(err)
	}
	request.Header.Set("Authorization", "Bearer "+testAPIToken)
	request.Header.Set("Content-Type", "application/json")
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusAccepted {
		body, _ := io.ReadAll(response.Body)
		t.Fatalf("POST status = %d body=%s", response.StatusCode, body)
	}
	var envelope requestEnvelope
	if err := json.NewDecoder(response.Body).Decode(&envelope); err != nil {
		t.Fatal(err)
	}
	return envelope
}

func getRequest(t *testing.T, baseURL string, id uuid.UUID) requestEnvelope {
	t.Helper()
	request, err := http.NewRequest(http.MethodGet,
		baseURL+"/v1/requests/"+id.String(), nil)
	if err != nil {
		t.Fatal(err)
	}
	request.Header.Set("Authorization", "Bearer "+testAPIToken)
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(response.Body)
		t.Fatalf("GET status = %d body=%s", response.StatusCode, body)
	}
	var envelope requestEnvelope
	if err := json.NewDecoder(response.Body).Decode(&envelope); err != nil {
		t.Fatal(err)
	}
	return envelope
}

func eventually(t *testing.T, timeout time.Duration, check func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if check() {
			return
		}
		time.Sleep(25 * time.Millisecond)
	}
	t.Fatal("condition was not met before timeout")
}

func migrateConcurrently(t *testing.T, ctx context.Context, db *store.Store) {
	t.Helper()
	errors := make(chan error, 8)
	for index := 0; index < cap(errors); index++ {
		go func() { errors <- db.MigrateWithBootstrap(ctx, testBootstrap()) }()
	}
	for index := 0; index < cap(errors); index++ {
		if err := <-errors; err != nil {
			t.Fatalf("concurrent migration: %v", err)
		}
	}
	seedTestAPIKey(t, ctx)
}

// seedTestAPIKey inserts a known API key for the integration tenant, as an
// operator would through the admin API after migration.
func seedTestAPIKey(t *testing.T, ctx context.Context) {
	t.Helper()
	connection, err := pgx.Connect(ctx, testDatabaseURL)
	if err != nil {
		t.Fatal(err)
	}
	defer connection.Close(ctx)
	if _, err := connection.Exec(ctx,
		`INSERT INTO vela.tenant_api_keys (id, tenant_id, key_hash) VALUES ($1, 'integration', $2)`,
		uuid.New(), domain.HashPrompt(testAPIToken)); err != nil {
		t.Fatal(err)
	}
}

func resetInfrastructure(t *testing.T, ctx context.Context) {
	t.Helper()
	connection, err := pgx.Connect(ctx, testDatabaseURL)
	if err != nil {
		t.Fatal(err)
	}
	defer connection.Close(ctx)
	_, _ = connection.Exec(ctx, "DROP SCHEMA IF EXISTS vela CASCADE")

	client := redis.NewClient(&redis.Options{Addr: testRedisAddr})
	defer client.Close()
	if err := client.FlushDB(ctx).Err(); err != nil {
		t.Fatal(err)
	}
}

type completedActor struct{}

type fixedResolver struct{ runtime actor.Runtime }

func (r fixedResolver) Resolve(context.Context, domain.Request) (actor.Runtime, error) {
	return r.runtime, nil
}

func testBootstrap() []domain.Bootstrap {
	return []domain.Bootstrap{{
		TenantID:     "integration",
		Registration: domain.Registration{Name: "legacy", ClusterID: "substrate", Atespace: "vela-runtime", ActorName: "runtime-1", CredentialRef: "vela", IsDefault: true},
		Binding:      domain.Binding{ClusterID: "substrate", Atespace: "vela-runtime", ActorName: "runtime-1", ActorUID: "uid-1", HarnessID: "substrate-vela:vela-runtime/runtime-1", CredentialRef: "vela"},
	}}
}

func (completedActor) Ready(context.Context) error { return nil }

func (completedActor) Submit(_ context.Context, input actor.SubmitRequest) (actor.Submission, error) {
	return actor.Submission{SubmissionID: 91, RequestID: input.RequestID}, nil
}

func (completedActor) Query(_ context.Context, submissionID int64) (json.RawMessage, string, error) {
	if submissionID != 91 {
		return nil, "", fmt.Errorf("unexpected submission %d", submissionID)
	}
	return json.RawMessage(`{"status":"done","answerEntry":{"model":[]}}`), "done", nil
}
