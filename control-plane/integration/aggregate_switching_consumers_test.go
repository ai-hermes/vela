//go:build integration

package integration

import (
	"errors"
	"net/http"
	"testing"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/db"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/jackc/pgx/v5"
)

func switchAggregate(t *testing.T, env *phase2Env, request domain.Request) func() {
	t.Helper()
	conn, err := pgx.Connect(env.ctx, testDatabaseURL)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close(env.ctx) })
	queries := db.New(conn)
	current := env.aggregateRecord(t, request.AgentID, request.AggregateID)
	lease, err := queries.ClaimAggregateConfigSwitching(env.ctx, db.ClaimAggregateConfigSwitchingParams{
		TenantID: request.TenantID, AgentID: request.AgentID, AggregateID: request.AggregateID,
		BindingID: *current.ActiveBindingID, LeaseOwner: "test", LeaseMicros: time.Minute.Microseconds(), SwitchKind: "config",
	})
	if err != nil {
		t.Fatal(err)
	}
	return func() {
		t.Helper()
		rows, err := queries.ReleaseAggregateConfigSwitching(env.ctx, db.ReleaseAggregateConfigSwitchingParams{
			TenantID: request.TenantID, AgentID: request.AgentID, AggregateID: request.AggregateID,
			BindingID: *current.ActiveBindingID, LeaseOwner: "test", FenceEpoch: lease.ConfigFenceEpoch, TargetState: "active",
		})
		if err != nil || rows != 1 {
			t.Fatalf("release switch = %d, %v", rows, err)
		}
	}
}

func TestConfigSwitchReusesBindingAndDefersDispatchUntilRelease(t *testing.T) {
	env := newPhase2Env(t, 0)
	agent := env.registerDedicated(t, "switch-dispatch")
	seed := env.createRequest(t, agent, "seed", "default")
	env.completeRequest(t, seed.ID)
	createsBefore, _, resumesBefore := env.ate.counts()
	release := switchAggregate(t, env, seed)
	if candidates, err := env.db.ListEgressCandidates(env.ctx, 10); err != nil || len(candidates) != 0 {
		t.Fatalf("egress candidates while switching = %v, %v", candidates, err)
	}
	if candidates, err := env.db.ListIdentityCandidates(env.ctx, 10); err != nil || len(candidates) != 0 {
		t.Fatalf("identity candidates while switching = %v, %v", candidates, err)
	}
	for _, action := range []string{"resume", "retire", "reset", "suspend"} {
		var response map[string]string
		path := "/admin/v1/tenants/integration/agents/" + seed.AgentID.String() + "/aggregate-bindings/default/" + action
		call(t, env.server.URL, "POST", path, adminToken, nil, http.StatusConflict, &response)
		if action == "resume" && response["error"] != domain.ErrAggregateNotSuspended.Error() {
			t.Fatalf("admin resume response = %v", response)
		}
	}
	for _, wake := range []func() error{
		func() error {
			return env.provisioner.ResumeAggregate(env.ctx, seed.TenantID, seed.AgentID, seed.AggregateID)
		},
		func() error {
			return env.provisioner.RecoverAggregate(env.ctx, seed.TenantID, seed.AgentID, seed.AggregateID)
		},
	} {
		if err := wake(); !errors.Is(err, domain.ErrAggregateConfigSwitching) {
			t.Fatalf("wake during switch = %v", err)
		}
	}
	queued := env.createRequest(t, agent, "queued-during-switch", "default")
	current, err := env.db.GetRequestByID(env.ctx, queued.ID)
	record := env.aggregateRecord(t, seed.AgentID, seed.AggregateID)
	if err != nil || current.Status != "queued" || current.BindingID != *record.ActiveBindingID || queued.HarnessID != seed.HarnessID {
		t.Fatalf("admission during switch = %+v, %v", current, err)
	}
	if creates, _, resumes := env.ate.counts(); creates != createsBefore || resumes != resumesBefore || env.ate.deleteCount() != 0 {
		t.Fatalf("unexpected lifecycle RPCs: create=%d resume=%d delete=%d", creates, resumes, env.ate.deleteCount())
	}
	readyBefore := env.actorStub.readyCallCount()
	startPhase2Pipeline(t, env, false)
	eventually(t, 5*time.Second, func() bool {
		row, err := env.db.GetRequestByID(env.ctx, queued.ID)
		return err == nil && row.Status == "queued" && row.DispatchAttempts == 0 && row.DispatchNextAttemptAt != nil && row.LastError == nil
	})
	if ready := env.actorStub.readyCallCount(); ready != readyBefore {
		t.Fatalf("dispatcher called Ready while fenced: before=%d after=%d", readyBefore, ready)
	}
	release()
	eventually(t, 10*time.Second, func() bool {
		row, err := env.db.GetRequestByID(env.ctx, queued.ID)
		return err == nil && row.Status == "completed" && row.ActorSubmissionID != nil && row.DispatchAttempts == 0
	})
}

func TestConfigSwitchDefersHarvestUntilRelease(t *testing.T) {
	env := newPhase2Env(t, 0)
	agent := env.registerDedicated(t, "switch-harvest")
	pending := env.createRequest(t, agent, "already-pending", "default")
	unstaged := env.createRequest(t, agent, "unstaged", "default")
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	ctx := env.ctx
	check(env.db.MarkAdmitted(ctx, pending.ID, 1))
	check(env.db.MarkAdmitted(ctx, unstaged.ID, 2))
	input := domain.SettleRequestInput{ID: pending.ID, Status: "completed", Result: []byte(`{"status":"done"}`)}
	check(env.db.StageRequestSettlement(ctx, input, time.Minute))
	claims, err := env.db.ClaimPendingHarvests(ctx, "test", time.Minute, 1)
	if err != nil || len(claims) != 1 {
		t.Fatalf("claim pending harvest = %v, %v", claims, err)
	}
	claim := claims[0]
	release := switchAggregate(t, env, pending)
	if ok, err := env.db.CompleteHarvest(ctx, claim, []byte(`{}`), false); ok || !errors.Is(err, domain.ErrAggregateConfigSwitching) {
		t.Fatalf("complete harvest during switch = %v, %v", ok, err)
	}
	if ok, err := env.db.ReleaseHarvestClaim(ctx, claim); err != nil || !ok {
		t.Fatalf("release harvest during switch = %v, %v", ok, err)
	}
	if claims, err := env.db.ClaimPendingHarvests(ctx, "test", time.Minute, 1); err != nil || len(claims) != 0 {
		t.Fatalf("claim harvest during switch = %v, %v", claims, err)
	}
	input.ID = unstaged.ID
	if err := env.db.StageRequestSettlement(ctx, input, time.Minute); !errors.Is(err, domain.ErrAggregateConfigSwitching) {
		t.Fatalf("stage during switch = %v", err)
	}
	for _, request := range []domain.Request{pending, unstaged} {
		row, err := env.db.GetRequestByID(ctx, request.ID)
		if err != nil || row.Status != "admitted" {
			t.Fatalf("request %s during switch = %s, %v", request.ID, row.Status, err)
		}
	}
	release()
	check(env.db.StageRequestSettlement(ctx, input, time.Minute))
	claims, err = env.db.ClaimPendingHarvests(ctx, "test", time.Minute, 2)
	if err != nil || len(claims) != 2 {
		t.Fatalf("claims after release = %v, %v", claims, err)
	}
	for _, claim := range claims {
		if ok, err := env.db.CompleteHarvest(ctx, claim, []byte(`{}`), false); err != nil || !ok {
			t.Fatalf("complete harvest after release = %v, %v", ok, err)
		}
	}
}
