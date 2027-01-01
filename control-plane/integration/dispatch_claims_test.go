//go:build integration

package integration

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/actor"
	"github.com/ai-hermes/vela/control-plane/internal/api"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/ai-hermes/vela/control-plane/internal/store"
	"github.com/ai-hermes/vela/control-plane/internal/worker"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

func TestActiveRecoveryCarriesDispatchClaimAndDrainsOthers(t *testing.T) {
	env := newPhase2Env(t, 0)
	agent := env.registerDedicated(t, "active-recovery")
	request, binding := dispatchClaimRequest(t, env, agent, "recover-owner")
	other, _ := dispatchClaimRequest(t, env, agent, "recover-other")
	own, err := env.db.ClaimDispatch(env.ctx, request, binding, "", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	competing, err := env.db.ClaimDispatch(env.ctx, other, binding, "", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	oldEpoch := own.Epoch
	_, before, _ := env.ate.counts()
	result := make(chan error, 1)
	go func() {
		result <- env.provisioner.RecoverWithDispatchClaim(env.ctx, request.TenantID, request.AgentID, request.AggregateID, &own)
	}()
	eventually(t, 4*time.Second, func() bool {
		select {
		case err := <-result:
			t.Fatalf("recovery returned before draining the other claim: %v", err)
		default:
		}
		return env.aggregateRecord(t, request.AgentID, request.AggregateID).State == "config_switching"
	})
	if _, resumes, _ := env.ate.counts(); resumes != before {
		t.Fatal("recovery issued a resume while another claim was pending")
	}
	if released, err := env.db.ReleaseDispatchClaim(env.ctx, competing); err != nil || !released {
		t.Fatalf("drain other claim: %v, %v", released, err)
	}
	select {
	case err := <-result:
		if err != nil {
			t.Fatal(err)
		}
	case <-env.ctx.Done():
		t.Fatal("recovery waited for its own dispatch claim")
	}
	if own.Epoch != oldEpoch+1 {
		t.Fatalf("dispatch epoch after recovery = %d, originally %d", own.Epoch, oldEpoch)
	}
	if ok, err := env.db.UpdateClaimedDispatch(env.ctx, own, 0); err != nil || !ok {
		t.Fatalf("continued dispatch under handed-off claim: %v, %v", ok, err)
	}
	if ok, err := env.db.UpdateClaimedDispatch(env.ctx, own, 42); err != nil || !ok {
		t.Fatalf("commit admission under handed-off claim: %v, %v", ok, err)
	}
	conn, err := pgx.Connect(env.ctx, testDatabaseURL)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(env.ctx)
	if got := readAdmittedAt(t, env.ctx, conn, own.RequestID); got == nil {
		t.Fatal("claimed admission has no timestamp")
	}
}

func TestRecoveryTakeoverRetainsExpiredOriginForReplay(t *testing.T) {
	env := newPhase2Env(t, 0)
	agent := env.registerDedicated(t, "recovery-takeover")
	request, binding := dispatchClaimRequest(t, env, agent, "recover-takeover")
	own, err := env.db.ClaimDispatch(env.ctx, request, binding, "", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if ok, err := env.db.UpdateClaimedDispatch(env.ctx, own, 0); err != nil || !ok {
		t.Fatalf("record possible Submit: %v, %v", ok, err)
	}
	if _, err := env.db.ClaimRecoverySwitch(env.ctx, binding, "crashed", time.Minute, &own); err != nil {
		t.Fatal(err)
	}
	env.exec(t, `UPDATE vela.aggregate_bindings SET lease_expires_at = clock_timestamp() WHERE active_binding_id = $1`, binding.ID)
	env.exec(t, `UPDATE vela.dispatch_claims SET expires_at = clock_timestamp() WHERE request_id = $1`, request.ID)
	if _, err := env.db.ClaimDispatchReplay(env.ctx, time.Minute); !errors.Is(err, pgx.ErrNoRows) {
		t.Fatalf("origin replay raced recovery: %v", err)
	}
	if err := env.maintainer(0).ReconcileRecovery(env.ctx, 10); err != nil {
		t.Fatal(err)
	}
	if got, err := env.db.ClaimDispatchReplay(env.ctx, time.Minute); err != nil || got.RequestID != request.ID {
		t.Fatalf("origin claim unavailable for replay after recovery: %+v, %v", got, err)
	}
}

func TestConfigDrainReplaysCancelsAndPublishesTools(t *testing.T) {
	env := newPhase2Env(t, 0)
	ctx := env.ctx
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	agent := env.registerDedicated(t, "drain-replay")
	const fork = "v1.2.0-imgvol.1"
	rev, err := env.db.CreateConfigRevision(ctx, "integration", agent.Agent.ID, "drain-config", []byte(`{}`), "test", false)
	must(err)
	server := httptest.NewServer((api.API{Store: env.db, Resolver: env.resolver, Logger: env.logger}).Router())
	t.Cleanup(server.Close)
	_, err = env.db.ActivateConfigRevision(ctx, "integration", agent.Agent.ID, rev.RevisionID, "test", nil)
	must(err)
	bindingID, err := env.provisioner.EnsureAggregateBinding(ctx, "integration", agent.Agent.ID, "default")
	must(err)
	binding, err := env.db.GetBinding(ctx, bindingID)
	must(err)
	must(env.db.ObserveBindingConfigGate(ctx, binding, domain.BindingConfigGate{Mode: "verify", SubstrateVersion: fork, MeasuredAt: time.Now()}))
	request, binding := dispatchClaimRequest(t, env, agent, "lost-response")
	if _, err := env.db.ClaimDispatch(ctx, request, binding, fork, time.Minute); !errors.Is(err, store.ErrDispatchConfigNotMounted) {
		t.Fatalf("verify without mounted config: %v", err)
	}
	env.exec(t, "INSERT INTO vela.actor_config_assignments (binding_id, actor_uid, mounted_digests) VALUES ($1, $2, ARRAY[$3::text])",
		binding.ID, binding.ActorUID, rev.Digest)
	claim, err := env.db.ClaimDispatch(ctx, request, binding, fork, time.Minute)
	must(err)
	if ok, err := env.db.UpdateClaimedDispatch(ctx, claim, 0); err != nil || !ok {
		t.Fatalf("record potential Submit: %t, %v", ok, err)
	}
	conn, err := pgx.Connect(ctx, testDatabaseURL)
	must(err)
	defer conn.Close(ctx)
	if got := readAdmittedAt(t, ctx, conn, request.ID); got != nil {
		t.Fatalf("possible Submit produced an admission timestamp: %v", got)
	}
	runtime, err := env.resolver.Resolve(ctx, request)
	must(err)
	original, err := runtime.Submit(ctx, actor.SubmitRequest{
		RequestID: request.RequestID, Prompt: request.Prompt, AggregateID: request.AggregateID,
		TenantID: request.TenantID, AgentID: request.AgentID, Config: claim.Config,
	})
	must(err)
	env.exec(t, "UPDATE vela.dispatch_claims SET expires_at = clock_timestamp() WHERE request_id = $1", request.ID)
	env.exec(t, "UPDATE vela.agent_requests SET cancel_requested_at = clock_timestamp() WHERE id = $1", request.ID)
	if got := readAdmittedAt(t, ctx, conn, request.ID); got != nil {
		t.Fatalf("lost response produced an admission timestamp: %v", got)
	}
	release := switchAggregate(t, env, request)
	before := dbClock(t, ctx, conn)
	go (&worker.Reconciler{Store: env.db, Resolver: env.resolver, Interval: 10 * time.Millisecond, Logger: env.logger}).Run(ctx)
	eventually(t, 5*time.Second, func() bool {
		row, err := env.db.GetRequestByID(ctx, request.ID)
		return err == nil && row.Status == "admitted" && row.ActorSubmissionID != nil && *row.ActorSubmissionID == original.SubmissionID
	})
	if got := readAdmittedAt(t, ctx, conn, request.ID); got == nil || got.Before(before) || got.After(dbClock(t, ctx, conn)) {
		t.Fatalf("replayed admission admitted_at = %v, want DB time of confirmation", got)
	}
	cancelWorker := &worker.Canceler{Store: env.db, Resolver: env.resolver, Logger: env.logger}
	must(cancelWorker.Once(ctx))
	if cancelled, err := env.db.GetRequestByID(ctx, request.ID); err != nil || cancelled.CancelAcceptedAt == nil {
		t.Fatalf("replayed admission cancellation was not accepted: %+v, %v", cancelled, err)
	}
	path := "/v1/requests/" + request.ID.String()
	var response struct{ Source string }
	lease := store.ConfigSwitchLease{BindingID: binding.ID, Owner: "test", Epoch: claim.Epoch + 1}
	env.actorStub.setPrepareStatus(http.StatusConflict)
	if err := env.provisioner.PrepareConfigSwitch(ctx, lease); !errors.Is(err, actor.ErrActorBusy) {
		t.Fatalf("prepare while busy: %v", err)
	}
	if _, exists, err := env.db.GetRequestToolSnapshot(ctx, request.ID); err != nil || exists {
		t.Fatalf("busy attempt published its snapshot: %t, %v", exists, err)
	}
	call(t, server.URL, "GET", path+"/tools", testAPIToken, nil, 200, &response)
	if response.Source != "live" {
		t.Fatalf("open drain tool source = %q", response.Source)
	}
	inflight, err := env.db.ClaimConfigDrain(ctx, request, time.Minute)
	must(err)
	if err := env.provisioner.PrepareConfigSwitch(ctx, lease); !errors.Is(err, domain.ErrAggregateConfigSwitching) {
		t.Fatalf("prepare with a live drain claim: %v", err)
	}
	call(t, server.URL, "POST", path+"/cancel", testAPIToken, nil, 503, nil)
	call(t, server.URL, "GET", path+"/tools", testAPIToken, nil, 503, nil)
	env.db.ReleaseConfigDrain(ctx, inflight)
	env.actorStub.setPrepareStatus(http.StatusOK)
	must(env.provisioner.PrepareConfigSwitch(ctx, lease))
	call(t, server.URL, "GET", path+"/tools", testAPIToken, nil, 200, &response)
	if response.Source != "snapshot" {
		t.Fatalf("prepared tool source = %q", response.Source)
	}
	release()
}

func TestDispatchClaimSerializesWithConfigFence(t *testing.T) {
	env := newPhase2Env(t, 0)
	ctx := env.ctx
	agent := env.registerDedicated(t, "dispatch-claim-race")
	first, binding := dispatchClaimRequest(t, env, agent, "claim-first")
	second, _ := dispatchClaimRequest(t, env, agent, "fence-first")

	claim, err := env.db.ClaimDispatch(ctx, first, binding, "", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := env.db.ClaimDispatch(ctx, first, binding, "", time.Minute); !errors.Is(err, pgx.ErrNoRows) {
		t.Fatalf("competing dispatch claim: %v", err)
	}
	releaseFence := switchAggregate(t, env, first)
	if _, err := env.db.ClaimDispatch(ctx, second, binding, "", time.Minute); !errors.Is(err, domain.ErrAggregateConfigSwitching) {
		t.Fatalf("claim after fence: %v", err)
	}
	for _, wrong := range []store.DispatchClaim{
		{RequestID: first.ID, BindingID: binding.ID, Owner: uuid.New(), Epoch: claim.Epoch},
		{RequestID: first.ID, BindingID: binding.ID, Owner: claim.Owner, Epoch: claim.Epoch + 1},
	} {
		if ok, err := env.db.ReleaseDispatchClaim(ctx, wrong); err != nil || ok {
			t.Fatalf("foreign owner or epoch released claim: %t, %v", ok, err)
		}
	}
	if ok, err := env.db.ReleaseDispatchClaim(ctx, claim); err != nil || !ok {
		t.Fatalf("pre-fence claim release: %t, %v", ok, err)
	}
	releaseFence()
	next, err := env.db.ClaimDispatch(ctx, second, binding, "", time.Minute)
	if err != nil || next.Epoch != claim.Epoch+1 {
		t.Fatalf("claim after switch = %+v, %v", next, err)
	}
	if ok, err := env.db.UpdateClaimedDispatch(ctx, next, 0); err != nil || !ok {
		t.Fatalf("start Submit = %t, %v", ok, err)
	}
	env.exec(t, `UPDATE vela.dispatch_claims SET expires_at = clock_timestamp() WHERE request_id = $1`, next.RequestID)
	if ok, err := env.db.ReleaseDispatchClaim(ctx, next); err != nil || ok {
		t.Fatalf("expired owner released claim: %t, %v", ok, err)
	}
	if _, err := env.db.ClaimDispatch(ctx, second, binding, "", time.Minute); !errors.Is(err, pgx.ErrNoRows) {
		t.Fatalf("expired claim became available for normal dispatch: %v", err)
	}
	env.exec(t, `UPDATE vela.agent_requests SET cancel_requested_at = clock_timestamp() WHERE id = $1`, second.ID)
	if settled, err := env.db.SettleQueuedCancellations(ctx, 1); err != nil || len(settled) != 0 {
		t.Fatalf("queued cancellation before replay: %+v, %v", settled, err)
	}
	releaseFence = switchAggregate(t, env, second)
	if ok, err := env.db.UpdateClaimedDispatch(ctx, next, 42); err != nil || ok {
		t.Fatalf("expired owner wrote admission: %t, %v", ok, err)
	}
	replay, err := env.db.ClaimDispatchReplay(ctx, time.Minute)
	if err != nil || replay.RequestID != next.RequestID || replay.Epoch != next.Epoch+1 || replay.Owner == next.Owner {
		t.Fatalf("replay claim = %+v, %v", replay, err)
	}
	if ok, err := env.db.UpdateClaimedDispatch(ctx, replay, 42); err != nil || !ok {
		t.Fatalf("replay admission: %t, %v", ok, err)
	}
	releaseFence()
}

func dispatchClaimRequest(t *testing.T, env *phase2Env, agent domain.RegisteredAgent, key string) (domain.Request, domain.Binding) {
	t.Helper()
	created := env.createRequest(t, agent, key, "default")
	request, err := env.db.GetRequestByID(env.ctx, created.ID)
	if err != nil {
		t.Fatal(err)
	}
	binding, err := env.db.GetBinding(env.ctx, request.BindingID)
	if err != nil {
		t.Fatal(err)
	}
	return request, binding
}
