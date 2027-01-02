//go:build integration

package integration

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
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
	list := func(limit int32) []int64 {
		t.Helper()
		rows, err := db.ListStaleQueuedDispatches(ctx, time.Minute, domain.DispatchRecoveryCandidate{}, limit)
		if err != nil {
			t.Fatal(err)
		}
		var ids []int64
		for _, row := range rows {
			ids = append(ids, row.OutboxID)
		}
		return ids
	}
	check := func(lost []int64, want int64) {
		t.Helper()
		if count, err := db.ReenqueueLostQueued(ctx, time.Minute, lost); err != nil || count != want {
			t.Fatalf("recover ids=%v: count=%d err=%v, want %d", lost, count, err, want)
		}
	}
	oldest := list(1)
	if len(oldest) != 1 {
		t.Fatalf("first page = %v, want one candidate", oldest)
	}
	check(oldest, 1)
	// Publish the repair so the next scan must respect cooldown even when
	// there is no longer a pending event for this request.
	if rows, err := conn.Exec(ctx, `UPDATE vela.outbox SET published_at = now()
		WHERE aggregate_id = $1 AND published_at IS NULL`, ids["oldest"]); err != nil || rows.RowsAffected() != 1 {
		t.Fatalf("mark oldest repair published: %v, %v", rows, err)
	}
	check(oldest, 0)
	lost := list(100)
	if len(lost) != 1 {
		t.Fatalf("next scan = %v, want one candidate", lost)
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
			count, err := db.ReenqueueLostQueued(ctx, time.Minute, lost)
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
	check(lost, 0)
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
	check(list(100), 2)
	attempts, next, err := db.GetDispatchState(ctx, ids["backoff"])
	if err != nil || attempts != 2 || next == nil || next.After(time.Now()) {
		t.Fatalf("repair changed dispatch retry state: %d, %v, %v", attempts, next, err)
	}
}

func TestRecoverQueuedDispatch(t *testing.T) {
	for _, scenario := range []string{"XTRIM", "DEL", "DEL-before-group", "overlap", "overlap-failure", "claimed-overlap"} {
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
			dispatchStore := &observedRetryStore{Store: db, writes: make(chan error, 2)}
			claimedOverlap := scenario == "claimed-overlap"
			overlap := scenario == "overlap" || scenario == "overlap-failure" || claimedOverlap
			var dispatch worker.DispatchStore = dispatchStore
			idle := time.Hour
			if claimedOverlap {
				idle = 100 * time.Millisecond
			} else if overlap {
				// Exercise concurrent retry writes from workers predating shared claims.
				dispatch = struct{ worker.DispatchStore }{dispatchStore}
			}
			if !overlap {
				close(runtime.release)
			}
			runtime.fail = scenario == "overlap-failure"
			startDispatchers := func() {
				for _, r := range []*stream.Redis{first, second} {
					runRecoveryTestWorker(t, ctx, (&worker.Dispatcher{
						Store: dispatch, Stream: r, Resolver: fixedResolver{runtime},
						MinIdle: idle, Logger: logger,
					}).Run)
				}
			}

			id := createNotifyRequest(t, ctx, db, requestID)
			waitForSubmit := func() {
				t.Helper()
				select {
				case got := <-runtime.calls:
					if got != requestID {
						t.Fatalf("runtime requestId = %q, want %q", got, requestID)
					}
				case <-time.After(5 * time.Second):
					t.Fatal("delivery did not reach the runtime")
				}
			}
			if count, err := db.PublishOutboxBatch(ctx, 100, first.Publish); err != nil || count != 1 {
				t.Fatalf("publish original request: count=%d err=%v", count, err)
			}
			switch scenario {
			case "overlap", "overlap-failure", "claimed-overlap":
				startDispatchers()
				waitForSubmit()
				fallthrough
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
			runRecoveryTestWorker(t, ctx, (&worker.QueuedRecovery{Store: db, Stream: first, Interval: 10 * time.Millisecond, Logger: logger}).Run)
			if scenario != "DEL" && !overlap {
				eventually(t, 5*time.Second, func() bool {
					length, err := raw.XLen(ctx, streamKey).Result()
					return err == nil && length == 1
				})
				if scenario == "DEL-before-group" {
					groups, err := raw.XInfoGroups(ctx, streamKey).Result()
					if err != nil || len(groups) != 0 {
						t.Fatalf("relay should have published before group recreation: %v, %v", groups, err)
					}
				}
				startDispatchers()
			}
			if claimedOverlap {
				eventually(t, 5*time.Second, func() bool {
					pending, err := raw.XPending(ctx, streamKey, group).Result()
					length, e := raw.XLen(ctx, streamKey).Result()
					return err == nil && e == nil && length == 1 && pending.Count > 0
				})
			} else {
				waitForSubmit()
			}
			if overlap {
				close(runtime.release)
			}
			if runtime.fail {
				var successfulWrites int
				for range 2 {
					select {
					case err := <-dispatchStore.writes:
						if err == nil {
							successfulWrites++
						} else if !errors.Is(err, pgx.ErrNoRows) {
							t.Fatal(err)
						}
					case <-time.After(5 * time.Second):
						t.Fatal("overlapping submissions did not record both retry outcomes")
					}
				}
				current, err := db.GetRequestByID(ctx, id)
				if err != nil || successfulWrites != 1 || current.Status != "queued" || current.DispatchAttempts != 1 {
					t.Fatalf("overlap counted %d retries, request=%+v, err=%v", successfulWrites, current, err)
				}
				return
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

func TestQueuedRecoveryPreservesLivePELAndScansPastHealthyBacklog(t *testing.T) {
	limits := domain.DefaultTenantQuotaLimits()
	limits.MaxConcurrent, limits.RPM = 200, 200
	ctx, db, conn := setupNotifyTest(t, store.WithTenantQuotaDefaults(limits))
	const streamKey, group = "test:recovery:backlog", "test-recovery"
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	r, err := stream.Open(ctx, testRedisAddr, "", 0, streamKey, group, "first")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = r.Close() })
	raw := redis.NewClient(&redis.Options{Addr: testRedisAddr})
	t.Cleanup(func() { _ = raw.Close() })
	publish := func(want int) {
		t.Helper()
		if count, err := db.PublishOutboxBatch(ctx, 200, r.Publish); err != nil || count != want {
			t.Fatalf("published %d rows, want %d, err=%v", count, want, err)
		}
	}
	pendingID := createNotifyRequest(t, ctx, db, "pel-with-one-failure")
	publish(1)
	dispatchStore := &observedRetryStore{Store: db, writes: make(chan error, 2)}
	stopDispatcher := runRecoveryTestWorker(t, ctx, (&worker.Dispatcher{
		Store: dispatchStore, Stream: r, Resolver: fixedResolver{unavailableActor{}},
		MinIdle: time.Hour, Logger: logger,
	}).Run)
	select {
	case err := <-dispatchStore.writes:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("dispatcher did not record the first failure")
	}
	stopDispatcher()

	for i := range 100 {
		createNotifyRequest(t, ctx, db, fmt.Sprintf("unread-%03d", i))
	}
	lostID := createNotifyRequest(t, ctx, db, "lost-behind-healthy-entries")
	publish(101)
	var lostEntry string
	if err := conn.QueryRow(ctx, `SELECT stream_entry_id FROM vela.outbox WHERE aggregate_id = $1`, lostID).Scan(&lostEntry); err != nil {
		t.Fatal(err)
	}
	if count, err := raw.XDel(ctx, streamKey, lostEntry).Result(); err != nil || count != 1 {
		t.Fatalf("delete lost entry: count=%d err=%v", count, err)
	}
	if _, err := conn.Exec(ctx, `UPDATE vela.agent_requests SET created_at =
		CASE WHEN id = $1 THEN now() - interval '2 minutes' ELSE now() - interval '3 minutes' END,
		dispatch_next_attempt_at = CASE WHEN id = $2 THEN now() - interval '1 second' END`,
		lostID, pendingID); err != nil {
		t.Fatal(err)
	}
	stopScanner := runRecoveryTestWorker(t, ctx, (&worker.QueuedRecovery{Store: db, Stream: r, Interval: 10 * time.Millisecond, Logger: logger}).Run)
	eventually(t, 5*time.Second, func() bool {
		var count int
		err := conn.QueryRow(ctx, `SELECT count(*) FROM vela.outbox WHERE aggregate_id = $1`, lostID).Scan(&count)
		return err == nil && count == 2
	})
	stopScanner()

	var healthyRepairs int
	if err := conn.QueryRow(ctx, `SELECT count(*) FROM vela.outbox
		WHERE aggregate_id <> $1 AND published_at IS NULL`, lostID).Scan(&healthyRepairs); err != nil || healthyRepairs != 0 {
		t.Fatalf("scanner added %d repairs for healthy entries, err=%v", healthyRepairs, err)
	}
	pending, err := raw.XPending(ctx, streamKey, group).Result()
	if err != nil || pending.Count != 1 {
		t.Fatalf("original message should remain pending: %v, %v", pending, err)
	}
	request, err := db.GetRequestByID(ctx, pendingID)
	if err != nil || request.Status != "queued" || request.DispatchAttempts != 1 {
		t.Fatalf("healthy PEL request=%+v, err=%v", request, err)
	}
}

func TestLegacyQueuedRecoveryRequiresCompleteStreamSnapshot(t *testing.T) {
	ctx, _, _ := setupNotifyTest(t)
	const key = "test:recovery:legacy"
	r, err := stream.Open(ctx, testRedisAddr, "", 0, key, "legacy", "first")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = r.Close() })
	raw := redis.NewClient(&redis.Options{Addr: testRedisAddr})
	t.Cleanup(func() { _ = raw.Close() })
	legacy := domain.DispatchRecoveryCandidate{RequestPK: uuid.New(), OutboxID: 1}
	liveID, err := r.Publish(ctx, domain.OutboxEvent{ID: 1, AggregateID: legacy.RequestPK, EventType: domain.RequestQueuedEvent})
	if err != nil {
		t.Fatal(err)
	}
	check := func(want int) {
		t.Helper()
		lost, err := r.MissingQueuedDispatches(ctx, []domain.DispatchRecoveryCandidate{legacy})
		if err != nil || len(lost) != want {
			t.Fatalf("legacy candidates lost=%v err=%v, want %d", lost, err, want)
		}
	}
	check(0)
	if err := raw.XDel(ctx, key, liveID).Err(); err != nil {
		t.Fatal(err)
	}
	check(1)
	pipe := raw.Pipeline()
	for range 1001 {
		pipe.XAdd(ctx, &redis.XAddArgs{Stream: key, Values: map[string]any{"aggregate_id": "unrelated"}})
	}
	if _, err := pipe.Exec(ctx); err != nil {
		t.Fatal(err)
	}
	check(0)
}

type replayRuntime struct {
	completedActor
	mu          sync.Mutex
	submissions map[string]int64
	calls       chan string
	release     chan struct{}
	fail        bool
}

func (r *replayRuntime) Submit(ctx context.Context, input actor.SubmitRequest) (actor.Submission, error) {
	r.mu.Lock()
	submissionID, exists := r.submissions[input.RequestID]
	if !exists {
		submissionID = int64(91 + len(r.submissions))
		r.submissions[input.RequestID] = submissionID
	}
	r.mu.Unlock()
	select {
	case r.calls <- input.RequestID:
	case <-ctx.Done():
		return actor.Submission{}, ctx.Err()
	}
	select {
	case <-r.release:
		if r.fail {
			return actor.Submission{}, errors.New("admission response failed")
		}
		return actor.Submission{SubmissionID: submissionID, RequestID: input.RequestID}, nil
	case <-ctx.Done():
		return actor.Submission{}, ctx.Err()
	}
}

type observedRetryStore struct {
	*store.Store
	writes chan error
}

func (s *observedRetryStore) RecordDispatchFailure(ctx context.Context, request domain.Request, reason string, next time.Time) (int, error) {
	count, err := s.Store.RecordDispatchFailure(ctx, request, reason, next)
	s.writes <- err
	return count, err
}

func runRecoveryTestWorker(t *testing.T, ctx context.Context, run func(context.Context) error) func() {
	t.Helper()
	ctx, cancel := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- run(ctx) }()
	stop := sync.OnceFunc(func() {
		cancel()
		if err := <-done; err != nil {
			t.Error(err)
		}
	})
	t.Cleanup(stop)
	return stop
}
