//go:build integration

package integration

import (
	"context"
	"io"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/actor"
	"github.com/ai-hermes/vela/control-plane/internal/stream"
	"github.com/ai-hermes/vela/control-plane/internal/worker"
	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
)

func TestQueuedRecoveryEligibility(t *testing.T) {
	ctx, db, conn := setupNotifyTest(t)
	ids := make(map[string]uuid.UUID)
	for _, name := range []string{"oldest", "stale", "cancelled", "backoff", "unpublished", "fresh"} {
		ids[name] = createNotifyRequest(t, ctx, db, name)
	}
	if _, err := conn.Exec(ctx, `UPDATE vela.agent_requests SET
		created_at = CASE id WHEN $1 THEN now() - interval '3 minutes' ELSE now() - interval '2 minutes' END,
		cancel_requested_at = CASE id WHEN $2 THEN now() END,
		dispatch_next_attempt_at = CASE id WHEN $3 THEN now() + interval '5 minutes' END,
		dispatch_attempts = CASE id WHEN $3 THEN 2 ELSE 0 END
		WHERE id <> $4`, ids["oldest"], ids["cancelled"], ids["backoff"], ids["fresh"]); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.Exec(ctx, `UPDATE vela.outbox SET
		published_at = CASE WHEN aggregate_id <> $1 THEN now() END,
		next_attempt_at = now() + interval '5 minutes'`, ids["unpublished"]); err != nil {
		t.Fatal(err)
	}
	check := func(limit int32, want int64) {
		t.Helper()
		if count, err := db.ReenqueueStaleQueued(ctx, time.Minute, limit); err != nil || count != want {
			t.Fatalf("recover limit=%d: count=%d err=%v, want %d", limit, count, err, want)
		}
	}
	check(1, 1)
	// Publish the repair so the next scan must respect cooldown even when
	// there is no longer a pending event for this request.
	if rows, err := conn.Exec(ctx, `UPDATE vela.outbox SET published_at = now()
		WHERE aggregate_id = $1 AND published_at IS NULL`, ids["oldest"]); err != nil || rows.RowsAffected() != 1 {
		t.Fatalf("mark oldest repair published: %v, %v", rows, err)
	}
	start := make(chan struct{})
	type result struct {
		count int64
		err   error
	}
	results := make(chan result, 2)
	for range 2 {
		go func() {
			<-start
			count, err := db.ReenqueueStaleQueued(ctx, time.Minute, 100)
			results <- result{count, err}
		}()
	}
	close(start)
	var total int64
	for range 2 {
		r := <-results
		if r.err != nil {
			t.Fatal(r.err)
		}
		total += r.count
	}
	if total != 1 {
		t.Fatalf("concurrent scans inserted %d replacement rows, want 1", total)
	}
	check(100, 0)
	for name, id := range ids {
		var count int
		want := 1
		if name == "oldest" || name == "stale" {
			want = 2
		}
		if err := conn.QueryRow(ctx, `SELECT count(*) FROM vela.outbox WHERE aggregate_id=$1`, id).
			Scan(&count); err != nil || count != want {
			t.Fatalf("%s outbox rows = %d, %v; want %d", name, count, err, want)
		}
	}
	if _, err := conn.Exec(ctx, `UPDATE vela.agent_requests SET
		dispatch_next_attempt_at = now() - interval '1 second'
		WHERE id = $1`, ids["backoff"]); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.Exec(ctx, `UPDATE vela.agent_requests SET
		dispatch_reenqueued_at = now() - interval '2 minutes'
		WHERE id = $1`, ids["oldest"]); err != nil {
		t.Fatal(err)
	}
	check(100, 2)
	attempts, next, err := db.GetDispatchState(ctx, ids["backoff"])
	if err != nil || attempts != 2 || next == nil || next.After(time.Now()) {
		t.Fatalf("repair changed dispatch retry state: %d, %v, %v", attempts, next, err)
	}
}

func TestRecoverQueuedDispatch(t *testing.T) {
	for _, scenario := range []string{"XTRIM", "DEL", "DEL-before-group", "duplicate"} {
		t.Run(scenario, func(t *testing.T) {
			ctx, db, conn := setupNotifyTest(t)
			const streamKey, group, requestID = "test:recovery:requests", "test-recovery", "stable-recovery-id"
			logger := slog.New(slog.NewTextHandler(io.Discard, nil))
			raw := redis.NewClient(&redis.Options{Addr: testRedisAddr})
			t.Cleanup(func() { _ = raw.Close() })
			open := func(name string) *stream.Redis {
				t.Helper()
				r, err := stream.Open(ctx, testRedisAddr, "", 0, streamKey, group, name)
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = r.Close() })
				return r
			}
			first, second := open("first"), open("second")
			runtime := &replayRuntime{
				calls: make(chan string, 4), release: make(chan struct{}),
				submissions: make(map[string]int64),
			}
			wantCalls := 1
			if scenario == "duplicate" {
				wantCalls = 2
			} else {
				close(runtime.release)
			}
			startDispatchers := func() {
				for _, r := range []*stream.Redis{first, second} {
					runRecoveryTestWorker(t, ctx, (&worker.Dispatcher{
						Store: db, Stream: r, Resolver: fixedResolver{runtime},
						MinIdle: time.Hour, Logger: logger,
					}).Run)
				}
			}

			id := createNotifyRequest(t, ctx, db, requestID)
			if count, err := db.PublishOutboxBatch(ctx, 100, first.Publish); err != nil || count != 1 {
				t.Fatalf("publish original request: count=%d err=%v", count, err)
			}
			switch scenario {
			case "XTRIM":
				if count, err := raw.XTrimMaxLen(ctx, streamKey, 0).Result(); err != nil || count != 1 {
					t.Fatalf("trim original event: count=%d err=%v", count, err)
				}
				if groups, err := raw.XInfoGroups(ctx, streamKey).Result(); err != nil || len(groups) != 1 {
					t.Fatalf("expected original consumer group to survive trim: %v, %v", groups, err)
				}
			case "DEL":
				// Simulate a dead consumer that read the message before
				// either live dispatcher could submit it to the runtime.
				if _, err := raw.XReadGroup(ctx, &redis.XReadGroupArgs{
					Group: group, Consumer: "dead", Streams: []string{streamKey, ">"}, Count: 1,
				}).Result(); err != nil {
					t.Fatal(err)
				}
				startDispatchers()
				eventually(t, 5*time.Second, func() bool {
					consumers, err := raw.XInfoConsumers(ctx, streamKey, group).Result()
					return err == nil && len(consumers) == 3
				})
				fallthrough
			case "DEL-before-group":
				if count, err := raw.Del(ctx, streamKey).Result(); err != nil || count != 1 {
					t.Fatalf("delete stream and group: count=%d err=%v", count, err)
				}
			}
			if _, err := conn.Exec(ctx, `UPDATE vela.agent_requests
				SET created_at = now() - interval '2 minutes' WHERE id = $1`, id); err != nil {
				t.Fatal(err)
			}
			runRecoveryTestWorker(t, ctx, (&worker.Relay{Store: db, Stream: first, Interval: 10 * time.Millisecond, Logger: logger}).Run)
			runRecoveryTestWorker(t, ctx, (&worker.QueuedRecovery{Store: db, Interval: 10 * time.Millisecond, Logger: logger}).Run)
			if scenario != "DEL" {
				eventually(t, 5*time.Second, func() bool {
					length, err := raw.XLen(ctx, streamKey).Result()
					return err == nil && length == int64(wantCalls)
				})
				if scenario == "DEL-before-group" {
					groups, err := raw.XInfoGroups(ctx, streamKey).Result()
					if err != nil || len(groups) != 0 {
						t.Fatalf("relay should have published before group recreation: %v, %v", groups, err)
					}
				}
				startDispatchers()
			}
			for range wantCalls {
				select {
				case got := <-runtime.calls:
					if got != requestID {
						t.Fatalf("runtime requestId = %q, want %q", got, requestID)
					}
				case <-time.After(5 * time.Second):
					t.Fatal("recovered delivery did not reach the runtime")
				}
			}
			if scenario == "duplicate" {
				close(runtime.release)
			}
			eventually(t, 5*time.Second, func() bool {
				current, err := db.GetRequestByID(ctx, id)
				pending, pendingErr := raw.XPending(ctx, streamKey, group).Result()
				return err == nil && current.Status == "admitted" &&
					current.ActorSubmissionID != nil && *current.ActorSubmissionID == 91 &&
					pendingErr == nil && pending.Count == 0
			})
			runtime.mu.Lock()
			defer runtime.mu.Unlock()
			if len(runtime.submissions) != 1 || len(runtime.calls) != 0 {
				t.Fatalf("runtime submissions=%v unexpected calls=%d", runtime.submissions, len(runtime.calls))
			}
		})
	}
}

type replayRuntime struct {
	completedActor
	mu          sync.Mutex
	submissions map[string]int64
	calls       chan string
	release     chan struct{}
}

func (r *replayRuntime) Submit(ctx context.Context, requestID, _, _ string) (actor.Submission, error) {
	r.mu.Lock()
	submissionID, exists := r.submissions[requestID]
	if !exists {
		submissionID = int64(91 + len(r.submissions))
		r.submissions[requestID] = submissionID
	}
	r.mu.Unlock()
	select {
	case r.calls <- requestID:
	case <-ctx.Done():
		return actor.Submission{}, ctx.Err()
	}
	select {
	case <-r.release:
		return actor.Submission{SubmissionID: submissionID, RequestID: requestID}, nil
	case <-ctx.Done():
		return actor.Submission{}, ctx.Err()
	}
}

func runRecoveryTestWorker(t *testing.T, ctx context.Context, run func(context.Context) error) {
	t.Helper()
	ctx, cancel := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- run(ctx) }()
	t.Cleanup(func() {
		cancel()
		if err := <-done; err != nil {
			t.Error(err)
		}
	})
}
