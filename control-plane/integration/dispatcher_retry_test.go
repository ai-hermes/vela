//go:build integration

package integration

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/actor"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/ai-hermes/vela/control-plane/internal/stream"
	"github.com/ai-hermes/vela/control-plane/internal/worker"
	"github.com/jackc/pgx/v5"
	"github.com/redis/go-redis/v9"
)

type unavailableActor struct{}

func (unavailableActor) Ready(context.Context) error { return errors.New("actor identity mismatch") }
func (unavailableActor) Submit(context.Context, string, string, string) (actor.Submission, error) {
	return actor.Submission{}, errors.New("unreachable")
}
func (unavailableActor) Query(context.Context, int64) (json.RawMessage, string, error) {
	return nil, "", errors.New("unreachable")
}

func TestDispatchRetryStoreQueries(t *testing.T) {
	ctx, db, _ := newRegistry(t)
	agentID, err := db.DefaultAgent(ctx, "integration")
	if err != nil {
		t.Fatal(err)
	}
	request, created, err := db.CreateRequest(ctx, "integration", agentID, "retry-store", "default", "hello")
	if err != nil || !created {
		t.Fatalf("create request: created=%v err=%v", created, err)
	}
	attempts, next, err := db.GetDispatchState(ctx, request.ID)
	if err != nil || attempts != 0 || next != nil {
		t.Fatalf("initial dispatch state = %d / %v / %v; want 0 / nil", attempts, next, err)
	}
	scheduled := time.Now().Add(30 * time.Second)
	attempts, err = db.RecordDispatchFailure(ctx, request, "dispatch deferred; retrying the pinned Actor", scheduled)
	if err != nil || attempts != 1 {
		t.Fatalf("record failure attempts=%d err=%v; want 1", attempts, err)
	}
	current, err := db.GetRequestByID(ctx, request.ID)
	if err != nil || current.DispatchAttempts != 1 || current.DispatchNextAttemptAt == nil ||
		current.DispatchNextAttemptAt.Sub(scheduled).Abs() > time.Millisecond ||
		current.LastError == nil || *current.LastError != "dispatch deferred; retrying the pinned Actor" {
		t.Fatalf("dispatch failure state not persisted: %+v err=%v", current, err)
	}
	storedAttempts, storedNext, err := db.GetDispatchState(ctx, request.ID)
	if err != nil || storedAttempts != 1 || storedNext == nil || storedNext.Sub(scheduled).Abs() > time.Millisecond {
		t.Fatalf("dispatch state read back = %d / %v / %v", storedAttempts, storedNext, err)
	}
	deferred := scheduled.Add(time.Minute)
	if changed, err := db.DeferDispatch(ctx, request, deferred); err != nil || changed {
		t.Fatalf("stale deferral changed retry state: changed=%v err=%v", changed, err)
	}
	if changed, err := db.DeferDispatch(ctx, current, deferred); err != nil || !changed {
		t.Fatalf("current deferral failed: changed=%v err=%v", changed, err)
	}
	if _, err := db.RecordDispatchFailure(ctx, current, "stale failure", scheduled); !errors.Is(err, pgx.ErrNoRows) {
		t.Fatalf("stale failure should not overwrite the deferral: %v", err)
	}
	attempts, next, err = db.GetDispatchState(ctx, request.ID)
	if err != nil || attempts != 1 || next == nil || next.Sub(deferred).Abs() > time.Millisecond {
		t.Fatalf("dispatch state after overlap = %d / %v / %v", attempts, next, err)
	}
	reason := "dispatch failed after 2 attempts; the pinned Actor is unavailable"
	if err := db.MarkQueuedFailed(ctx, request.ID, reason); err != nil {
		t.Fatal(err)
	}
	current, err = db.GetRequestByID(ctx, request.ID)
	if err != nil || current.Status != "failed" || len(current.Result) != 0 ||
		current.LastError == nil || *current.LastError != reason ||
		current.DispatchNextAttemptAt != nil {
		t.Fatalf("queued failure state = %+v err=%v", current, err)
	}
	if err := db.MarkQueuedFailed(ctx, request.ID, reason); err == nil {
		t.Fatal("second queued->failed transition succeeded")
	}
}

func TestDispatcherRetriesWithBackoffThenFailsAndACKs(t *testing.T) {
	ctx, db, server := newRegistry(t)
	agentID, err := db.DefaultAgent(ctx, "integration")
	if err != nil {
		t.Fatal(err)
	}
	request, created, err := db.CreateRequest(ctx, "integration", agentID, "retry-fail", "default", "hello")
	if err != nil || !created {
		t.Fatalf("create request: created=%v err=%v", created, err)
	}
	redisStream, err := stream.Open(ctx, testRedisAddr, "", 0,
		"test:retry:requests", "test-retry-dispatchers", "retry-consumer")
	if err != nil {
		t.Fatal(err)
	}
	defer redisStream.Close()
	if _, err := redisStream.Publish(ctx, domain.OutboxEvent{
		ID: 1, AggregateID: request.ID, EventType: domain.RequestQueuedEvent,
		Payload: json.RawMessage(`{}`),
	}); err != nil {
		t.Fatal(err)
	}
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	runCtx, stop := context.WithCancel(ctx)
	defer stop()
	go (&worker.Dispatcher{
		Store: db, Stream: redisStream, Resolver: fixedResolver{unavailableActor{}},
		MinIdle: 20 * time.Millisecond, Logger: logger,
		MaxAttempts: 2, RetryBase: 20 * time.Millisecond, RetryMax: 40 * time.Millisecond,
	}).Run(runCtx)

	eventually(t, 5*time.Second, func() bool {
		current, err := db.GetRequestByID(ctx, request.ID)
		return err == nil && current.Status == "failed"
	})
	current, err := db.GetRequestByID(ctx, request.ID)
	if err != nil {
		t.Fatal(err)
	}
	wantReason := "dispatch failed after 2 attempts; the pinned Actor is unavailable"
	if current.DispatchAttempts != 2 || current.LastError == nil || *current.LastError != wantReason {
		t.Fatalf("terminal request = %+v", current)
	}
	rawRedis := redis.NewClient(&redis.Options{Addr: testRedisAddr})
	defer rawRedis.Close()
	pending, err := rawRedis.XPending(ctx, "test:retry:requests", "test-retry-dispatchers").Result()
	if err != nil {
		t.Fatal(err)
	}
	if pending.Count != 0 {
		t.Fatalf("pending messages after terminal failure = %d", pending.Count)
	}
	status, body := rawGet(t, server.URL, "/v1/requests/"+request.ID.String(), testAPIToken)
	if status != 200 {
		t.Fatalf("GET request status=%d body=%s", status, body)
	}
	var envelope struct {
		Request struct {
			Status    string `json:"status"`
			LastError string `json:"lastError"`
			Failure   *struct {
				Kind string `json:"kind"`
			} `json:"failure"`
		} `json:"request"`
	}
	if err := json.Unmarshal(body, &envelope); err != nil {
		t.Fatal(err)
	}
	if envelope.Request.Status != "failed" ||
		envelope.Request.Failure == nil || envelope.Request.Failure.Kind != "actor_failed" {
		t.Fatalf("tenant view = %s", body)
	}
	if envelope.Request.LastError != wantReason {
		t.Fatalf("tenant lastError = %q", envelope.Request.LastError)
	}
}
