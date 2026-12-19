//go:build integration

package integration

import (
	"encoding/json"
	"errors"
	"net/http"
	"testing"

	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/ai-hermes/vela/control-plane/internal/metrics"
	"github.com/prometheus/client_golang/prometheus/testutil"
)

type adminBindingActionResponse struct {
	AggregateBinding domain.AggregateBinding `json:"aggregateBinding"`
}

type adminErrorResponse struct {
	Error string `json:"error"`
}

func TestAdminAggregateSuspendResume(t *testing.T) {
	env := newPhase2Env(t, 0)
	agent := env.registerDedicated(t, "dedicated-admin-suspend")
	agentPath := "/admin/v1/tenants/integration/agents/" + agent.Agent.ID.String() + "/aggregate-bindings"

	// Missing aggregate/agent is 404 for both actions.
	call(t, env.server.URL, "POST", agentPath+"/missing/suspend", adminToken, nil, 404, nil)
	call(t, env.server.URL, "POST", agentPath+"/missing/resume", adminToken, nil, 404, nil)
	call(t, env.server.URL, "POST", "/admin/v1/tenants/integration/agents/00000000-0000-4000-8000-000000000099/aggregate-bindings/default/suspend", adminToken, nil, 404, nil)

	// Active aggregate with an in-flight request rejects suspend with 409.
	first := env.createRequest(t, agent, "suspend-first", "agg-s")
	before := env.aggregateRecord(t, agent.Agent.ID, "agg-s")
	if before.State != "active" || before.ActiveBindingID == nil {
		t.Fatalf("initial aggregate = %+v", before)
	}
	bindingID := *before.ActiveBindingID
	actorName := env.actorName(agent.Agent.ID, "agg-s")
	bindingRows := phase3BindingRows(t, env, agent.Agent.ID, "agg-s")
	if len(bindingRows) != 1 {
		t.Fatalf("binding rows = %d", len(bindingRows))
	}
	actorUID := bindingRows[0].ActorUID

	var conflict adminErrorResponse
	call(t, env.server.URL, "POST", agentPath+"/agg-s/suspend", adminToken, nil, 409, &conflict)
	if conflict.Error != "aggregate has in-flight requests" {
		t.Fatalf("in-flight suspend error = %q", conflict.Error)
	}
	if record := env.aggregateRecord(t, agent.Agent.ID, "agg-s"); record.State != "active" {
		t.Fatalf("in-flight suspend changed state: %+v", record)
	}
	env.completeRequest(t, first.ID)

	// Tenant cookie and CSRF rules: tenant session cannot call admin; admin
	// cookie requires matching X-CSRF-Token.
	tenantCookie, _ := loginTenant(t, env.server.URL, testAPIToken)
	res := authRequest(t, nil, http.MethodPost, env.server.URL+agentPath+"/agg-s/suspend", nil,
		map[string]string{"Cookie": authCookieHeader(tenantCookie)})
	if res.status != http.StatusUnauthorized {
		t.Fatalf("tenant session suspend status = %d, want 401", res.status)
	}
	adminCookie, adminLogin := loginAdmin(t, env.server.URL, adminToken)
	res = authRequest(t, nil, http.MethodPost, env.server.URL+agentPath+"/agg-s/suspend", nil,
		map[string]string{"Cookie": authCookieHeader(adminCookie)})
	if res.status != http.StatusForbidden {
		t.Fatalf("missing CSRF suspend status = %d, want 403", res.status)
	}
	assertErrorBody(t, res, "invalid csrf token")

	beforeSuspendMetric := testutil.ToFloat64(metrics.Default().AggregateSuspendTotal.WithLabelValues("success"))
	res = authRequest(t, nil, http.MethodPost, env.server.URL+agentPath+"/agg-s/suspend", nil,
		map[string]string{"Cookie": authCookieHeader(adminCookie), "X-CSRF-Token": adminLogin.CSRFToken})
	if res.status != http.StatusOK {
		t.Fatalf("admin cookie suspend status = %d body=%s", res.status, res.body)
	}
	var suspended adminBindingActionResponse
	if err := json.Unmarshal(res.body, &suspended); err != nil {
		t.Fatal(err)
	}
	if suspended.AggregateBinding.State != "suspended" ||
		suspended.AggregateBinding.BindingID == nil || *suspended.AggregateBinding.BindingID != bindingID ||
		suspended.AggregateBinding.ActorUID != actorUID || suspended.AggregateBinding.ActorName != actorName ||
		suspended.AggregateBinding.Generation != 1 {
		t.Fatalf("suspend response = %+v", suspended.AggregateBinding)
	}
	if got := testutil.ToFloat64(metrics.Default().AggregateSuspendTotal.WithLabelValues("success")); got != beforeSuspendMetric+1 {
		t.Fatalf("suspend success metric = %v, want %v", got, beforeSuspendMetric+1)
	}
	if _, state, ok := env.ate.actorState(actorName); !ok || state != "ACTOR_STATE_SUSPENDED" {
		t.Fatalf("actor state after suspend = %q ok=%v", state, ok)
	}
	record := env.aggregateRecord(t, agent.Agent.ID, "agg-s")
	if record.State != "suspended" || record.ActiveBindingID == nil || *record.ActiveBindingID != bindingID ||
		record.SuspendedAt == nil {
		t.Fatalf("suspended record = %+v", record)
	}

	// Idempotent suspend does not call prepare-sleep or ate-api again.
	suspendCallsBefore, _ := env.ate.phase2Counts()
	prepareBefore := env.actorStub.prepareCount()
	var suspendedAgain adminBindingActionResponse
	call(t, env.server.URL, "POST", agentPath+"/agg-s/suspend", adminToken, nil, 200, &suspendedAgain)
	if suspendedAgain.AggregateBinding.State != "suspended" {
		t.Fatalf("idempotent suspend response = %+v", suspendedAgain.AggregateBinding)
	}
	suspendCallsAfter, _ := env.ate.phase2Counts()
	if suspendCallsAfter != suspendCallsBefore || env.actorStub.prepareCount() != prepareBefore {
		t.Fatalf("idempotent suspend performed RPC: suspend=%d->%d prepare=%d->%d",
			suspendCallsBefore, suspendCallsAfter, prepareBefore, env.actorStub.prepareCount())
	}

	// Resume via admin cookie requires CSRF, wakes the Actor and keeps the
	// pinned UID/binding/generation.
	res = authRequest(t, nil, http.MethodPost, env.server.URL+agentPath+"/agg-s/resume", nil,
		map[string]string{"Cookie": authCookieHeader(adminCookie)})
	if res.status != http.StatusForbidden {
		t.Fatalf("missing CSRF resume status = %d, want 403", res.status)
	}
	beforeResumeMetric := testutil.ToFloat64(metrics.Default().AggregateResumeTotal.WithLabelValues("success"))
	res = authRequest(t, nil, http.MethodPost, env.server.URL+agentPath+"/agg-s/resume", nil,
		map[string]string{"Cookie": authCookieHeader(adminCookie), "X-CSRF-Token": adminLogin.CSRFToken})
	if res.status != http.StatusOK {
		t.Fatalf("admin cookie resume status = %d body=%s", res.status, res.body)
	}
	var resumed adminBindingActionResponse
	if err := json.Unmarshal(res.body, &resumed); err != nil {
		t.Fatal(err)
	}
	if resumed.AggregateBinding.State != "active" ||
		resumed.AggregateBinding.BindingID == nil || *resumed.AggregateBinding.BindingID != bindingID ||
		resumed.AggregateBinding.ActorUID != actorUID || resumed.AggregateBinding.Generation != 1 {
		t.Fatalf("resume response = %+v", resumed.AggregateBinding)
	}
	if got := testutil.ToFloat64(metrics.Default().AggregateResumeTotal.WithLabelValues("success")); got != beforeResumeMetric+1 {
		t.Fatalf("resume success metric = %v, want %v", got, beforeResumeMetric+1)
	}
	if _, state, ok := env.ate.actorState(actorName); !ok || state != "ACTOR_STATE_RUNNING" {
		t.Fatalf("actor state after resume = %q ok=%v", state, ok)
	}
	record = env.aggregateRecord(t, agent.Agent.ID, "agg-s")
	if record.State != "active" || record.SuspendedAt != nil || record.ActiveBindingID == nil || *record.ActiveBindingID != bindingID {
		t.Fatalf("resumed record = %+v", record)
	}

	// Idempotent resume on an active aggregate does not call ResumeActor.
	_, _, resumeCallsBefore := env.ate.counts()
	var resumedAgain adminBindingActionResponse
	call(t, env.server.URL, "POST", agentPath+"/agg-s/resume", adminToken, nil, 200, &resumedAgain)
	if resumedAgain.AggregateBinding.State != "active" {
		t.Fatalf("idempotent resume response = %+v", resumedAgain.AggregateBinding)
	}
	if _, _, resumeCallsAfter := env.ate.counts(); resumeCallsAfter != resumeCallsBefore {
		t.Fatalf("idempotent resume called ResumeActor: %d->%d", resumeCallsBefore, resumeCallsAfter)
	}

	// Prepare-sleep 409 maps to 409 {"error":"actor is busy"} and leaves the
	// aggregate active.
	busyReq := env.createRequest(t, agent, "suspend-busy", "agg-busy")
	env.completeRequest(t, busyReq.ID)
	env.actorStub.setPrepareStatus(http.StatusConflict)
	beforeBusyMetric := testutil.ToFloat64(metrics.Default().AggregateSuspendTotal.WithLabelValues("busy"))
	var busyConflict adminErrorResponse
	call(t, env.server.URL, "POST", agentPath+"/agg-busy/suspend", adminToken, nil, 409, &busyConflict)
	if busyConflict.Error != "actor is busy" {
		t.Fatalf("busy suspend error = %q", busyConflict.Error)
	}
	if record := env.aggregateRecord(t, agent.Agent.ID, "agg-busy"); record.State != "active" {
		t.Fatalf("busy suspend changed state: %+v", record)
	}
	if got := testutil.ToFloat64(metrics.Default().AggregateSuspendTotal.WithLabelValues("busy")); got != beforeBusyMetric+1 {
		t.Fatalf("suspend busy metric = %v, want %v", got, beforeBusyMetric+1)
	}
	env.actorStub.setPrepareStatus(http.StatusOK)

	// Non-suspended resume and non-active suspend are 409 conflicts.
	env.completeRequest(t, env.createRequest(t, agent, "retire-before-resume", "agg-retired").ID)
	call(t, env.server.URL, "POST", agentPath+"/agg-retired/retire", adminToken, nil, 200, nil)
	var notSuspended adminErrorResponse
	call(t, env.server.URL, "POST", agentPath+"/agg-retired/resume", adminToken, nil, 409, &notSuspended)
	if notSuspended.Error != "aggregate is not suspended" {
		t.Fatalf("non-suspended resume error = %q", notSuspended.Error)
	}
	var notActive adminErrorResponse
	call(t, env.server.URL, "POST", agentPath+"/agg-retired/suspend", adminToken, nil, 409, &notActive)
	if notActive.Error != "aggregate is not active" {
		t.Fatalf("non-active suspend error = %q", notActive.Error)
	}

	// Ate-api failure during suspend surfaces 503 and leaves state active.
	env.completeRequest(t, env.createRequest(t, agent, "suspend-failure", "agg-fail").ID)
	env.ate.setSuspendErr(errors.New("suspend rpc failed"))
	call(t, env.server.URL, "POST", agentPath+"/agg-fail/suspend", adminToken, nil, 503, nil)
	if record := env.aggregateRecord(t, agent.Agent.ID, "agg-fail"); record.State != "active" {
		t.Fatalf("failed suspend changed state: %+v", record)
	}
	env.ate.setSuspendErr(nil)
}
