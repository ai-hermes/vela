//go:build integration

package integration

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/actor"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/ai-hermes/vela/control-plane/internal/store"
	"github.com/ai-hermes/vela/control-plane/internal/stream"
	"github.com/ai-hermes/vela/control-plane/internal/worker"
	"github.com/jackc/pgx/v5"
)

func TestSharedDispatchSerializesWithAssignmentFence(t *testing.T) {
	ctx, db, conn := setupNotifyTest(t)
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	registration := domain.Registration{
		Name: "shared-switch", ClusterID: "substrate", Atespace: "vela-runtime", ActorName: "shared-switch",
		CredentialRef: "vela", ConfigSwitchOptIn: true,
	}
	probed, err := (fakeProber{}).Probe(ctx, registration)
	must(err)
	registered, err := db.RegisterAgent(ctx, "integration", registration, probed)
	must(err)
	binding := registered.Binding
	rev, err := db.CreateConfigRevision(ctx, binding.TenantID, binding.AgentID, "old", []byte(`{}`), "test", false)
	must(err)
	_, err = db.ActivateConfigRevision(ctx, binding.TenantID, binding.AgentID, rev.RevisionID, "test", nil)
	must(err)
	version := domain.ConfigImageVolumeVersion
	// P4b supplies measured shared gate evidence. Seed it here to exercise a pinned digest.
	_, err = conn.Exec(ctx, `INSERT INTO vela.binding_config_gates (binding_id, mode, substrate_version, measured_at)
VALUES ($1, 'verify', $2, clock_timestamp())`, binding.ID, version)
	must(err)
	_, err = conn.Exec(ctx, `UPDATE vela.actor_config_assignments SET mounted_digests = ARRAY[$2::text]
WHERE binding_id = $1`, binding.ID, rev.Digest)
	must(err)
	key := store.AssignmentKey{BindingID: binding.ID, ActorUID: binding.ActorUID}
	assignment, err := db.ClaimActorConfigAssignment(ctx, key, "switch", time.Minute)
	must(err)
	lease := store.AssignmentLease{AssignmentKey: key, Owner: "switch", Epoch: assignment.FenceEpoch}
	first, _, err := db.CreateRequest(ctx, binding.TenantID, binding.AgentID, "claim-first", "first-aggregate", "hello")
	must(err)
	old, _, err := db.CreateRequest(ctx, binding.TenantID, binding.AgentID, "fence-first", "other-aggregate", "hello")
	must(err)
	monitor, err := pgx.Connect(ctx, testDatabaseURL)
	must(err)
	defer monitor.Close(ctx)
	waitForBlocked := func(blocker uint32) uint32 {
		t.Helper()
		var pid uint32
		eventually(t, 5*time.Second, func() bool {
			err := monitor.QueryRow(ctx, `SELECT COALESCE((
  SELECT pid FROM pg_stat_activity WHERE $1::int = ANY(pg_blocking_pids(pid)) LIMIT 1), 0)`,
				blocker).Scan(&pid)
			must(err)
			return pid != 0
		})
		return pid
	}

	// Stall the claim at the request row after it has acquired the assignment lock.
	requestLock, err := conn.Begin(ctx)
	must(err)
	defer requestLock.Rollback(ctx)
	_, err = requestLock.Exec(ctx, `SELECT FROM vela.agent_requests WHERE id = $1 FOR NO KEY UPDATE`, first.ID)
	must(err)
	type claimResult struct {
		claim store.DispatchClaim
		err   error
	}
	claimed := make(chan claimResult, 1)
	go func() {
		claim, err := db.ClaimDispatch(ctx, first, binding, version, time.Minute)
		claimed <- claimResult{claim, err}
	}()
	claimPID := waitForBlocked(conn.PgConn().PID())
	fenced := make(chan error, 1)
	go func() {
		ok, err := db.TransitionActorConfigAssignment(ctx, lease, store.AssignmentPending, store.AssignmentApplying, store.AssignmentUpdate{})
		if err == nil && !ok {
			err = errors.New("assignment did not enter the fence")
		}
		fenced <- err
	}()
	waitForBlocked(claimPID)
	must(requestLock.Commit(ctx))
	result := <-claimed
	must(result.err)
	must(<-fenced)
	if result.claim.Epoch != -1 || result.claim.Config == nil || result.claim.Config.Digest != rev.Digest {
		t.Fatalf("pre-fence claim = %+v, want shared epoch and original pin", result.claim)
	}
	mounted := store.AssignmentUpdate{MountedDigests: []string{rev.Digest}}
	finish := func(want bool) {
		t.Helper()
		ok, err := db.TransitionActorConfigAssignment(ctx, lease, store.AssignmentApplying, store.AssignmentReady, mounted)
		if err != nil || ok != want {
			t.Fatalf("finish fence = %t, %v, want %t, nil", ok, err, want)
		}
	}
	finish(false)
	if _, err := db.ClaimDispatch(ctx, old, binding, version, time.Minute); !errors.Is(err, domain.ErrAggregateConfigSwitching) {
		t.Fatalf("mounted digest on another aggregate crossed the binding fence: %v", err)
	}
	for _, submissionID := range []int64{0, 41} {
		if ok, err := db.UpdateClaimedDispatch(ctx, result.claim, submissionID); err != nil || !ok {
			t.Fatalf("drain pre-fence claim with submission id %d: %t, %v", submissionID, ok, err)
		}
	}
	finish(true)

	// Hold a newly written fence uncommitted while the dispatcher receives the old pin.
	switchTx, err := conn.Begin(ctx)
	must(err)
	defer switchTx.Rollback(ctx)
	_, err = switchTx.Exec(ctx, `UPDATE vela.actor_config_assignments SET status = 'applying', switch_phase = 'claimed'
WHERE binding_id = $1 AND actor_uid = $2`, binding.ID, binding.ActorUID)
	must(err)
	queue, err := stream.Open(ctx, testRedisAddr, "", 0, "shared-fence", "dispatch", "test")
	must(err)
	defer queue.Close()
	runtime := &sharedFenceRuntime{submissions: make(chan actor.SubmitRequest, 4)}
	dispatch := worker.Dispatcher{
		Store: db, Stream: queue, Resolver: sharedFenceResolver{fixedResolver{runtime}}, MinIdle: 10 * time.Millisecond,
		RetryBase: 50 * time.Millisecond, Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	}
	runCtx, stop := context.WithCancel(ctx)
	stopped := make(chan error, 1)
	go func() { stopped <- dispatch.Run(runCtx) }()
	defer func() {
		stop()
		must(<-stopped)
	}()
	publish := func(request domain.Request) {
		t.Helper()
		_, err := queue.Publish(ctx, domain.OutboxEvent{AggregateID: request.ID, EventType: "request.created"})
		must(err)
	}
	publish(old)
	waitForBlocked(conn.PgConn().PID())
	must(switchTx.Commit(ctx))
	eventually(t, 5*time.Second, func() bool {
		row, err := db.GetRequestByID(ctx, old.ID)
		must(err)
		return row.DispatchNextAttemptAt != nil
	})
	row, err := db.GetRequestByID(ctx, old.ID)
	must(err)
	if row.Status != "queued" || row.DispatchAttempts != 0 || runtime.ready.Load() != 0 {
		t.Fatalf("fenced dispatch status=%s attempts=%d Ready calls=%d", row.Status, row.DispatchAttempts, runtime.ready.Load())
	}

	echoAgent, err := db.DefaultAgent(ctx, binding.TenantID)
	must(err)
	echo, _, err := db.CreateRequest(ctx, binding.TenantID, echoAgent, "echo", "default", "hello")
	must(err)
	echoBinding, err := db.GetAgentBinding(ctx, binding.TenantID, echoAgent)
	must(err)
	echoRev := createPinTestRevision(t, ctx, db, echoAgent, "echo-pin")
	_, err = db.ActivateConfigRevision(ctx, binding.TenantID, echoAgent, echoRev.RevisionID, "test", nil)
	must(err)
	_, err = conn.Exec(ctx, `INSERT INTO vela.binding_config_gates (binding_id, mode, substrate_version, measured_at)
VALUES ($1, 'verify', $2, clock_timestamp())`, echoBinding.ID, version)
	must(err)
	pinnedEcho, _, err := db.CreateRequest(ctx, binding.TenantID, echoAgent, "pinned-echo", "default", "hello")
	must(err)
	assertConfigPin(t, ctx, db, pinnedEcho.ID, echoRev)
	if _, err := db.ClaimOptedInSharedDispatch(ctx, pinnedEcho, echoBinding, version, time.Minute); !errors.Is(err, store.ErrSharedConfigNotOptedIn) {
		t.Fatalf("shared binding without an assignment opted into dispatch fencing: %v", err)
	}
	echoClaim, err := db.ClaimDispatch(ctx, pinnedEcho, echoBinding, version, time.Minute)
	must(err)
	if echoClaim.Epoch != -1 || echoClaim.Config == nil || echoClaim.Config.Digest != echoRev.Digest {
		t.Fatalf("echo claim = %+v, want shared epoch and original pin", echoClaim)
	}
	if ok, err := db.ReleaseDispatchClaim(ctx, echoClaim); err != nil || !ok {
		t.Fatalf("release echo claim = %t, %v", ok, err)
	}
	expectSubmit := func(requestID string, digest string) {
		t.Helper()
		select {
		case input := <-runtime.submissions:
			if input.RequestID != requestID || (digest == "" && input.Config != nil) ||
				(digest != "" && (input.Config == nil || input.Config.Digest != digest)) {
				t.Fatalf("unexpected Submit: %+v, want %s with digest %q", input, requestID, digest)
			}
		case <-time.After(5 * time.Second):
			t.Fatalf("request %s did not dispatch", requestID)
		}
	}
	publish(echo)
	expectSubmit(echo.RequestID, "")
	publish(pinnedEcho)
	expectSubmit(pinnedEcho.RequestID, echoRev.Digest)
	eventually(t, 5*time.Second, func() bool {
		row, err := db.GetRequestByID(ctx, pinnedEcho.ID)
		must(err)
		return row.Status == "admitted" && row.DispatchAttempts == 0 && row.DispatchNextAttemptAt == nil
	})
	finish(true)
	expectSubmit(old.RequestID, rev.Digest)
	eventually(t, 5*time.Second, func() bool {
		row, err := db.GetRequestByID(ctx, old.ID)
		must(err)
		return row.Status == "admitted"
	})
}

type sharedFenceResolver struct{ fixedResolver }

func (sharedFenceResolver) SubstrateVersion(string) string { return domain.ConfigImageVolumeVersion }

type sharedFenceRuntime struct {
	completedActor
	ready       atomic.Int32
	submissions chan actor.SubmitRequest
}

func (r *sharedFenceRuntime) Ready(context.Context) error {
	r.ready.Add(1)
	return nil
}

func (r *sharedFenceRuntime) Submit(ctx context.Context, input actor.SubmitRequest) (actor.Submission, error) {
	select {
	case r.submissions <- input:
		return r.completedActor.Submit(ctx, input)
	case <-ctx.Done():
		return actor.Submission{}, ctx.Err()
	}
}
