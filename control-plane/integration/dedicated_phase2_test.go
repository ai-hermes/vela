//go:build integration

package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/actor"
	"github.com/ai-hermes/vela/control-plane/internal/provision"
	"github.com/ai-hermes/vela/control-plane/internal/stream"
	"github.com/ai-hermes/vela/control-plane/internal/worker"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

func startPhase2Pipeline(t *testing.T, env *phase2Env, withLifecycle bool) context.CancelFunc {
	t.Helper()
	redisStream, err := stream.Open(env.ctx, testRedisAddr, "", 0,
		"test:phase2:requests", "test-phase2-dispatchers", "phase2-consumer-"+uuid.NewString())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = redisStream.Close() })
	runCtx, stop := context.WithCancel(env.ctx)
	t.Cleanup(stop)
	go (&worker.Relay{Store: env.db, Stream: redisStream, Interval: 10 * time.Millisecond, Logger: env.logger}).Run(runCtx)
	go (&worker.Dispatcher{
		Store: env.db, Stream: redisStream, Resolver: env.resolver, Resumer: env.provisioner,
		MinIdle: 100 * time.Millisecond, Logger: env.logger,
	}).Run(runCtx)
	var lifecycle worker.Lifecycle
	if withLifecycle {
		lifecycle = env.maintainer(10 * time.Minute)
	}
	go (&worker.Reconciler{
		Store: env.db, Resolver: env.resolver, Lifecycle: lifecycle,
		Interval: 10 * time.Millisecond, Logger: env.logger,
	}).Run(runCtx)
	go (&worker.Harvester{Store: env.db, Resolver: env.resolver, Interval: 10 * time.Millisecond, Logger: env.logger}).Run(runCtx)
	return stop
}

func TestDedicatedIdleSuspendAndAutoResume(t *testing.T) {
	env := newPhase2Env(t, 0)
	agent := env.registerDedicated(t, "dedicated-idle")
	first := env.createRequest(t, agent, "idle-first", "agg-a")
	env.completeRequest(t, first.ID)
	before := env.aggregateRecord(t, agent.Agent.ID, "agg-a")
	if before.State != "active" || before.ActiveBindingID == nil {
		t.Fatalf("initial aggregate = %+v", before)
	}
	bindingID := *before.ActiveBindingID
	actorName := env.actorName(agent.Agent.ID, "agg-a")
	env.ageAggregate(t, agent.Agent.ID, "agg-a", 20*time.Minute)

	runCtx, stop := context.WithCancel(env.ctx)
	defer stop()
	go (&worker.Reconciler{
		Store: env.db, Resolver: env.resolver, Lifecycle: env.maintainer(10 * time.Minute),
		Interval: 10 * time.Millisecond, Logger: env.logger,
	}).Run(runCtx)
	eventually(t, 5*time.Second, func() bool {
		record := env.aggregateRecord(t, agent.Agent.ID, "agg-a")
		return record.State == "suspended" && record.SuspendedAt != nil
	})
	stop()
	suspended := env.aggregateRecord(t, agent.Agent.ID, "agg-a")
	if suspended.ActiveBindingID == nil || *suspended.ActiveBindingID != bindingID {
		t.Fatalf("suspension changed binding: before=%s after=%v", bindingID, suspended.ActiveBindingID)
	}
	if _, state, ok := env.ate.actorState(actorName); !ok || state != "ACTOR_STATE_SUSPENDED" {
		t.Fatalf("ate actor state after suspend = %q ok=%v", state, ok)
	}
	if env.actorStub.prepareCount() == 0 {
		t.Fatal("prepare-sleep was not called before suspend")
	}

	revision := createPinTestRevision(t, env.ctx, env.db, agent.Agent.ID, "rev-dedicated")
	if _, err := env.db.ActivateConfigRevision(env.ctx, "integration", agent.Agent.ID, revision.RevisionID, "admin", nil); err != nil {
		t.Fatal(err)
	}
	conn := openPhase2Conn(t, env)
	defer conn.Close(env.ctx)
	setConfigGateFixture(t, env.ctx, conn, bindingID, "verify")
	resumed := env.createRequest(t, agent, "idle-second", "agg-a")
	assertConfigPin(t, env.ctx, env.db, resumed.ID, revision)
	active := env.aggregateRecord(t, agent.Agent.ID, "agg-a")
	if active.State != "active" || active.SuspendedAt != nil || active.LeaseOwner != nil {
		t.Fatalf("aggregate after resume = %+v", active)
	}
	if active.ActiveBindingID == nil || *active.ActiveBindingID != bindingID {
		t.Fatalf("resume replaced binding: %v", active.ActiveBindingID)
	}
	if _, state, _ := env.ate.actorState(actorName); state != "ACTOR_STATE_RUNNING" {
		t.Fatalf("ate actor state after resume = %q", state)
	}
	var bindingCount int
	if err := conn.QueryRow(env.ctx, `SELECT count(*) FROM vela.actor_bindings
WHERE tenant_id='integration' AND agent_id=$1 AND aggregate_id='agg-a'`, agent.Agent.ID).Scan(&bindingCount); err != nil || bindingCount != 1 {
		t.Fatalf("binding count after resume = %d err=%v", bindingCount, err)
	}

	startPhase2Pipeline(t, env, false)
	eventually(t, 10*time.Second, func() bool {
		current, err := env.db.GetRequestByID(env.ctx, resumed.ID)
		return err == nil && current.Status == "completed"
	})
}

func TestDedicatedIdleSuspendSkippedWhenBusyOrInFlight(t *testing.T) {
	env := newPhase2Env(t, 0)
	agent := env.registerDedicated(t, "dedicated-busy")
	first := env.createRequest(t, agent, "busy-first", "agg-b")
	env.ageAggregate(t, agent.Agent.ID, "agg-b", 20*time.Minute)
	maintainer := env.maintainer(10 * time.Minute)

	// A queued request on the active binding blocks idle suspension.
	if count, err := maintainer.SuspendIdle(env.ctx, 10); err != nil || count != 0 {
		t.Fatalf("queued request suspend count=%d err=%v", count, err)
	}
	if record := env.aggregateRecord(t, agent.Agent.ID, "agg-b"); record.State != "active" {
		t.Fatalf("queued aggregate was suspended: %+v", record)
	}

	// Prepare-sleep 409 (Actor has outstanding work) also skips suspend.
	env.completeRequest(t, first.ID)
	env.ageAggregate(t, agent.Agent.ID, "agg-b", 20*time.Minute)
	env.actorStub.setPrepareStatus(http.StatusConflict)
	if count, err := maintainer.SuspendIdle(env.ctx, 10); err != nil || count != 0 {
		t.Fatalf("busy actor suspend count=%d err=%v", count, err)
	}
	if record := env.aggregateRecord(t, agent.Agent.ID, "agg-b"); record.State != "active" {
		t.Fatalf("busy aggregate was suspended: %+v", record)
	}
	if suspend, _ := env.ate.phase2Counts(); suspend != 0 {
		t.Fatalf("busy actor was suspended: calls=%d", suspend)
	}

	// An admitted request on the active binding also blocks suspension.
	env.actorStub.setPrepareStatus(http.StatusOK)
	second := env.createRequest(t, agent, "busy-second", "agg-b")
	env.exec(t, `UPDATE vela.agent_requests SET status='admitted', updated_at=clock_timestamp() WHERE id=$1`, second.ID)
	env.ageAggregate(t, agent.Agent.ID, "agg-b", 20*time.Minute)
	if count, err := maintainer.SuspendIdle(env.ctx, 10); err != nil || count != 0 {
		t.Fatalf("admitted request suspend count=%d err=%v", count, err)
	}
	if record := env.aggregateRecord(t, agent.Agent.ID, "agg-b"); record.State != "active" {
		t.Fatalf("admitted aggregate was suspended: %+v", record)
	}
}

func TestDispatcherResumesSuspendedBindingBeforeDispatch(t *testing.T) {
	env := newPhase2Env(t, 0)
	agent := env.registerDedicated(t, "dedicated-race")
	first := env.createRequest(t, agent, "race-first", "agg-race")
	env.completeRequest(t, first.ID)
	env.ageAggregate(t, agent.Agent.ID, "agg-race", 20*time.Minute)
	if count, err := env.maintainer(10*time.Minute).SuspendIdle(env.ctx, 10); err != nil || count != 1 {
		t.Fatalf("suspend count=%d err=%v", count, err)
	}
	record := env.aggregateRecord(t, agent.Agent.ID, "agg-race")
	if record.State != "suspended" || record.ActiveBindingID == nil {
		t.Fatalf("aggregate not suspended: %+v", record)
	}
	// Simulate a request already persisted while the aggregate is suspended.
	request, created, err := env.db.CreateRequestWithBinding(env.ctx, "integration", agent.Agent.ID,
		*record.ActiveBindingID, "race-second", "agg-race", "hello")
	if err != nil || !created {
		t.Fatalf("create suspended request created=%v err=%v", created, err)
	}
	if current := env.aggregateRecord(t, agent.Agent.ID, "agg-race"); current.State != "suspended" {
		t.Fatalf("request creation changed suspended state: %+v", current)
	}
	startPhase2Pipeline(t, env, false)
	eventually(t, 10*time.Second, func() bool {
		current, err := env.db.GetRequestByID(env.ctx, request.ID)
		return err == nil && current.Status == "completed"
	})
	active := env.aggregateRecord(t, agent.Agent.ID, "agg-race")
	if active.State != "active" || active.SuspendedAt != nil || active.ActiveBindingID == nil ||
		*active.ActiveBindingID != *record.ActiveBindingID {
		t.Fatalf("aggregate after dispatcher resume = %+v", active)
	}
}

func TestDedicatedProvisioningLeaseReclaimAndFailedRetryBackoff(t *testing.T) {
	env := newPhase2Env(t, 0)
	agent := env.registerDedicated(t, "dedicated-retry")
	actorName := env.actorName(agent.Agent.ID, "agg-fail")
	env.exec(t, `INSERT INTO vela.aggregate_bindings
(tenant_id, agent_id, aggregate_id, desired_actor_name, state, lease_owner, lease_expires_at, created_at, updated_at)
VALUES ('integration', $1, 'agg-fail', $2, 'provisioning', 'dead-owner',
        clock_timestamp() - interval '1 minute', clock_timestamp(), clock_timestamp())`, agent.Agent.ID, actorName)
	maintainer := env.maintainer(0)

	reclaimed, err := maintainer.ReclaimExpiredProvisioning(env.ctx)
	if err != nil || reclaimed != 1 {
		t.Fatalf("reclaim count=%d err=%v", reclaimed, err)
	}
	record := env.aggregateRecord(t, agent.Agent.ID, "agg-fail")
	if record.State != "failed" || record.LastError == nil || *record.LastError != "provisioning lease expired" ||
		record.RetryCount != 1 || record.NextRetryAt == nil || record.LeaseOwner != nil || record.LeaseExpiresAt != nil {
		t.Fatalf("reclaimed aggregate = %+v", record)
	}
	if !record.NextRetryAt.After(time.Now()) {
		t.Fatalf("retry was not scheduled in the future: %v", record.NextRetryAt)
	}
	// Not due yet: automatic retry must respect the backoff.
	if count, err := maintainer.RetryFailed(env.ctx, 10); err != nil || count != 0 {
		t.Fatalf("early retry count=%d err=%v", count, err)
	}
	if create, _, _ := env.ate.counts(); create != 0 {
		t.Fatalf("early retry called create=%d", create)
	}
	env.exec(t, `UPDATE vela.aggregate_bindings
SET next_retry_at = clock_timestamp() - interval '1 second'
WHERE tenant_id='integration' AND agent_id=$1 AND aggregate_id='agg-fail'`, agent.Agent.ID)
	if count, err := maintainer.RetryFailed(env.ctx, 10); err != nil || count != 1 {
		t.Fatalf("due retry count=%d err=%v", count, err)
	}
	active := env.aggregateRecord(t, agent.Agent.ID, "agg-fail")
	if active.State != "active" || active.RetryCount != 0 || active.NextRetryAt != nil ||
		active.LastError != nil || active.EgressTemplateHash == nil || active.ActiveBindingID == nil {
		t.Fatalf("retried aggregate = %+v", active)
	}
	if create, _, _ := env.ate.counts(); create != 1 {
		t.Fatalf("retry create calls=%d", create)
	}
	if _, state, _ := env.ate.actorState(actorName); state != "ACTOR_STATE_RUNNING" {
		t.Fatalf("retried actor state=%q", state)
	}

	// Retry count at the max attempt threshold is never automatically retried.
	maxName := env.actorName(agent.Agent.ID, "agg-max")
	env.exec(t, `INSERT INTO vela.aggregate_bindings
(tenant_id, agent_id, aggregate_id, desired_actor_name, state, retry_count, next_retry_at, last_error, created_at, updated_at)
VALUES ('integration', $1, 'agg-max', $2, 'failed', 5, clock_timestamp() - interval '1 minute', 'boom', clock_timestamp(), clock_timestamp())`, agent.Agent.ID, maxName)
	if count, err := maintainer.RetryFailed(env.ctx, 10); err != nil || count != 0 {
		t.Fatalf("max-attempt retry count=%d err=%v", count, err)
	}
	if create, _, _ := env.ate.counts(); create != 1 {
		t.Fatalf("max-attempt failed row was retried: create=%d", create)
	}
}

func TestDedicatedEgressWaitsForDispatchClaim(t *testing.T) {
	env := newPhase2Env(t, 0)
	agent := env.registerDedicated(t, "egress-dispatch")
	request, binding := dispatchClaimRequest(t, env, agent, "egress-dispatch")
	claim, err := env.db.ClaimDispatch(env.ctx, request, binding, "", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	env.profiles["substrate"] = withPhase2Egress(env.profiles["substrate"], "drain.example.com")
	maintainer := env.maintainer(0)
	if updated, err := maintainer.ReconcileEgress(env.ctx, 10); err != nil || updated != 0 ||
		env.actorStub.prepareCount() != 0 || env.aggregateRecord(t, request.AgentID, request.AggregateID).State != "config_switching" {
		t.Fatalf("egress during in-flight dispatch: updated=%d err=%v prepare=%d", updated, err, env.actorStub.prepareCount())
	}
	if released, err := env.db.ReleaseDispatchClaim(env.ctx, claim); err != nil || !released {
		t.Fatalf("release dispatch claim: %v, %v", released, err)
	}
	env.exec(t, `UPDATE vela.aggregate_bindings SET lease_expires_at = clock_timestamp() WHERE active_binding_id = $1`, binding.ID)
	if updated, err := maintainer.ReconcileEgress(env.ctx, 10); err != nil || updated != 1 ||
		env.actorStub.prepareCount() != 1 || env.aggregateRecord(t, request.AgentID, request.AggregateID).State != "active" {
		t.Fatalf("egress after dispatch drain: updated=%d err=%v prepare=%d", updated, err, env.actorStub.prepareCount())
	}
}

func TestDedicatedEgressTemplateReconciliation(t *testing.T) {
	env := newPhase2Env(t, 0)
	agent := env.registerDedicated(t, "dedicated-egress")
	first := env.createRequest(t, agent, "egress-first", "agg-e")
	env.completeRequest(t, first.ID)
	record := env.aggregateRecord(t, agent.Agent.ID, "agg-e")
	if record.EgressTemplateHash == nil {
		t.Fatal("provisioning did not record egress template hash")
	}
	actorName := env.actorName(agent.Agent.ID, "agg-e")
	maintainer := env.maintainer(0)
	if updated, err := maintainer.ReconcileEgress(env.ctx, 10); err != nil || updated != 0 {
		t.Fatalf("no-drift egress updated=%d err=%v", updated, err)
	}
	if env.actorStub.prepareCount() != 0 {
		t.Fatal("no-drift egress called prepare-sleep")
	}

	// Running actor: prepare-sleep -> suspend -> update -> resume -> probe.
	env.profiles["substrate"] = withPhase2Egress(env.profiles["substrate"], "llm.example.com")
	env.ageAggregate(t, agent.Agent.ID, "agg-e", 20*time.Minute)
	aged := env.aggregateRecord(t, agent.Agent.ID, "agg-e")
	updated, err := maintainer.ReconcileEgress(env.ctx, 10)
	if err != nil || updated != 1 {
		t.Fatalf("active egress updated=%d err=%v", updated, err)
	}
	suspend, egressUpdates := env.ate.phase2Counts()
	if suspend != 1 || egressUpdates != 1 {
		t.Fatalf("active egress ate calls suspend=%d update=%d", suspend, egressUpdates)
	}
	if env.actorStub.prepareCount() != 1 {
		t.Fatalf("active egress prepare calls=%d", env.actorStub.prepareCount())
	}
	if _, state, _ := env.ate.actorState(actorName); state != "ACTOR_STATE_RUNNING" {
		t.Fatalf("active egress left actor state=%q", state)
	}
	after := env.aggregateRecord(t, agent.Agent.ID, "agg-e")
	wantHash, _ := provision.EgressTemplateHash(env.profiles["substrate"].EgressRules)
	if after.State != "active" || after.EgressTemplateHash == nil || *after.EgressTemplateHash != wantHash {
		t.Fatalf("active egress aggregate = %+v, want hash %s", after, wantHash)
	}
	if after.LastActivityAt == nil || aged.LastActivityAt == nil ||
		!after.LastActivityAt.Equal(*aged.LastActivityAt) {
		t.Fatalf("egress update refreshed last_activity_at: before=%v after=%v", aged.LastActivityAt, after.LastActivityAt)
	}
	rules := env.ate.policyRules(actorName)
	if len(rules) != 1 || rules[0].TlsPassthrough == nil ||
		rules[0].TlsPassthrough.Hostnames[0] != "llm.example.com" {
		t.Fatalf("policy rules = %+v", rules)
	}
	if updated, err := maintainer.ReconcileEgress(env.ctx, 10); err != nil || updated != 0 {
		t.Fatalf("post-update egress updated=%d err=%v", updated, err)
	}

	// Suspended actor: update only, no prepare/suspend/resume.
	env.exec(t, `UPDATE vela.aggregate_bindings
SET state='suspended', suspended_at=clock_timestamp(), updated_at=clock_timestamp()
WHERE tenant_id='integration' AND agent_id=$1 AND aggregate_id='agg-e'`, agent.Agent.ID)
	env.ate.forceActorState(actorName, "ACTOR_STATE_SUSPENDED")
	env.profiles["substrate"] = withPhase2Egress(env.profiles["substrate"], "suspended.example.com")
	prepareBefore := env.actorStub.prepareCount()
	_, resumeBefore, _ := env.ate.counts()
	updated, err = maintainer.ReconcileEgress(env.ctx, 10)
	if err != nil || updated != 1 {
		t.Fatalf("suspended egress updated=%d err=%v", updated, err)
	}
	suspendAfter, egressUpdatesAfter := env.ate.phase2Counts()
	if suspendAfter != suspend || egressUpdatesAfter != egressUpdates+1 {
		t.Fatalf("suspended egress ate calls suspend=%d update=%d", suspendAfter, egressUpdatesAfter)
	}
	if env.actorStub.prepareCount() != prepareBefore {
		t.Fatal("suspended egress called prepare-sleep")
	}
	if _, resumeAfter, _ := env.ate.counts(); resumeAfter != resumeBefore {
		t.Fatal("suspended egress called resume")
	}
	suspended := env.aggregateRecord(t, agent.Agent.ID, "agg-e")
	wantHash, _ = provision.EgressTemplateHash(env.profiles["substrate"].EgressRules)
	if suspended.State != "suspended" || suspended.EgressTemplateHash == nil || *suspended.EgressTemplateHash != wantHash {
		t.Fatalf("suspended egress aggregate = %+v", suspended)
	}

	// Busy actor skips the round and leaves the hash unchanged.
	env.exec(t, `UPDATE vela.aggregate_bindings
SET state='active', suspended_at=NULL, updated_at=clock_timestamp()
WHERE tenant_id='integration' AND agent_id=$1 AND aggregate_id='agg-e'`, agent.Agent.ID)
	env.ate.forceActorState(actorName, "ACTOR_STATE_RUNNING")
	env.profiles["substrate"] = withPhase2Egress(env.profiles["substrate"], "busy.example.com")
	env.actorStub.setPrepareStatus(http.StatusConflict)
	prepareBefore = env.actorStub.prepareCount()
	updated, err = maintainer.ReconcileEgress(env.ctx, 10)
	if err != nil || updated != 0 {
		t.Fatalf("busy egress updated=%d err=%v", updated, err)
	}
	if env.actorStub.prepareCount() != prepareBefore+1 {
		t.Fatal("busy egress did not call prepare-sleep")
	}
	if suspendNow, egressNow := env.ate.phase2Counts(); suspendNow != suspend || egressNow != egressUpdates+1 {
		t.Fatalf("busy egress changed actor: suspend=%d update=%d", suspendNow, egressNow)
	}
	busy := env.aggregateRecord(t, agent.Agent.ID, "agg-e")
	if busy.EgressTemplateHash == nil || *busy.EgressTemplateHash != wantHash {
		t.Fatalf("busy egress changed stored hash: %+v", busy)
	}
}

func withPhase2Egress(profile actor.Profile, host string) actor.Profile {
	profile.EgressRules = phase2EgressRules(host)
	return profile
}

func TestDedicatedAggregateQuotaRejectsNewAggregateWithoutPlaceholder(t *testing.T) {
	env := newPhase2Env(t, 1)
	agent := env.registerDedicated(t, "dedicated-quota")
	env.createRequest(t, agent, "quota-a", "agg-a")
	// Existing aggregate reuse is not limited by quota.
	env.createRequest(t, agent, "quota-a2", "agg-a")

	payload, _ := json.Marshal(map[string]string{
		"requestId": "quota-b", "prompt": "hello", "aggregateId": "agg-b",
	})
	req, err := http.NewRequest(http.MethodPost,
		env.server.URL+"/v1/agents/"+agent.Agent.ID.String()+"/requests", bytes.NewReader(payload))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+testAPIToken)
	req.Header.Set("Content-Type", "application/json")
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(res.Body)
	res.Body.Close()
	if res.StatusCode != http.StatusServiceUnavailable ||
		!strings.Contains(string(body), `"error":"dedicated actor provisioning is unavailable"`) {
		t.Fatalf("quota response status=%d body=%s", res.StatusCode, body)
	}
	conn := openPhase2Conn(t, env)
	defer conn.Close(env.ctx)
	var mappings, requests int
	if err := conn.QueryRow(env.ctx, `SELECT count(*) FROM vela.aggregate_bindings
WHERE tenant_id='integration' AND agent_id=$1 AND aggregate_id='agg-b'`, agent.Agent.ID).Scan(&mappings); err != nil || mappings != 0 {
		t.Fatalf("quota rejection inserted placeholder: count=%d err=%v", mappings, err)
	}
	if err := conn.QueryRow(env.ctx, `SELECT count(*) FROM vela.agent_requests
WHERE tenant_id='integration' AND agent_id=$1 AND request_id='quota-b'`, agent.Agent.ID).Scan(&requests); err != nil || requests != 0 {
		t.Fatalf("quota rejection persisted request: count=%d err=%v", requests, err)
	}
	if create, _, _ := env.ate.counts(); create != 1 {
		t.Fatalf("quota rejection called create=%d", create)
	}
}

func openPhase2Conn(t *testing.T, env *phase2Env) *pgx.Conn {
	t.Helper()
	conn, err := pgx.Connect(env.ctx, testDatabaseURL)
	if err != nil {
		t.Fatal(err)
	}
	return conn
}
