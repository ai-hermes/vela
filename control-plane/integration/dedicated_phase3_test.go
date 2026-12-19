//go:build integration

package integration

import (
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/ateapi"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/ai-hermes/vela/control-plane/internal/metrics"
	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus/testutil"
)

func phase3BindingRows(t *testing.T, env *phase2Env, agentID uuid.UUID, aggregateID string) []domain.Binding {
	t.Helper()
	conn := openPhase2Conn(t, env)
	defer conn.Close(env.ctx)
	rows, err := conn.Query(env.ctx, `SELECT id, tenant_id, agent_id, cluster_id, atespace, actor_name, actor_uid, harness_id, credential_ref, aggregate_id
FROM vela.actor_bindings WHERE tenant_id='integration' AND agent_id=$1 AND aggregate_id=$2 ORDER BY created_at, id`, agentID, aggregateID)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var result []domain.Binding
	for rows.Next() {
		var binding domain.Binding
		var aggregate *string
		if err := rows.Scan(&binding.ID, &binding.TenantID, &binding.AgentID, &binding.ClusterID, &binding.Atespace,
			&binding.ActorName, &binding.ActorUID, &binding.HarnessID, &binding.CredentialRef, &aggregate); err != nil {
			t.Fatal(err)
		}
		if aggregate != nil {
			binding.AggregateID = *aggregate
		}
		result = append(result, binding)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return result
}

func phase3FailureReason(t *testing.T, raw json.RawMessage) string {
	t.Helper()
	var parsed struct {
		Status string `json:"status"`
		Reason string `json:"reason"`
	}
	if err := json.Unmarshal(raw, &parsed); err != nil {
		t.Fatal(err)
	}
	if parsed.Status != "actor_failed" {
		t.Fatalf("failed request status = %q raw=%s", parsed.Status, raw)
	}
	return parsed.Reason
}

func phase3SetSuspended(t *testing.T, env *phase2Env, agentID uuid.UUID, aggregateID string, age time.Duration) {
	t.Helper()
	env.exec(t, `UPDATE vela.aggregate_bindings
SET state='suspended', suspended_at=clock_timestamp() - ($3::bigint * interval '1 microsecond'),
    last_activity_at=clock_timestamp() - ($3::bigint * interval '1 microsecond')
WHERE tenant_id='integration' AND agent_id=$1 AND aggregate_id=$2`, agentID, aggregateID, age.Microseconds())
}

func TestDedicatedPhase3MigrationConstraintsAndRegistration(t *testing.T) {
	env := newPhase2Env(t, 0)
	agent := env.registerDedicated(t, "dedicated-migration")
	req := env.createRequest(t, agent, "mig-first", "agg-m")
	env.completeRequest(t, req.ID)
	record := env.aggregateRecord(t, agent.Agent.ID, "agg-m")
	if record.State != "active" || record.ActiveBindingID == nil || record.Generation != 1 {
		t.Fatalf("initial aggregate record = %+v", record)
	}
	oldBindingID := *record.ActiveBindingID
	oldName := env.actorName(agent.Agent.ID, "agg-m")
	oldRows := phase3BindingRows(t, env, agent.Agent.ID, "agg-m")
	if len(oldRows) != 1 || oldRows[0].HarnessID != "test:test/"+oldName {
		t.Fatalf("initial binding rows = %+v", oldRows)
	}

	conn := openPhase2Conn(t, env)
	defer conn.Close(env.ctx)
	// generation has a >= 1 constraint.
	if _, err := conn.Exec(env.ctx, `UPDATE vela.aggregate_bindings SET generation=0
WHERE tenant_id='integration' AND agent_id=$1 AND aggregate_id='agg-m'`, agent.Agent.ID); err == nil {
		t.Fatal("generation=0 was accepted")
	}

	// Same aggregate + same actor name + same harness can now have a new
	// immutable binding row, and active_binding_id can switch to it.
	newBindingID := uuid.New()
	if _, err := conn.Exec(env.ctx, `INSERT INTO vela.actor_bindings
(id, tenant_id, agent_id, cluster_id, atespace, actor_name, actor_uid, harness_id, credential_ref, aggregate_id)
VALUES ($1, 'integration', $2, 'substrate', 'test', $3, $4, $5, 'vela', 'agg-m')`,
		newBindingID, agent.Agent.ID, oldName, "uid-recreated-1", oldRows[0].HarnessID); err != nil {
		t.Fatalf("same actor_name/harness rebind rejected: %v", err)
	}
	if _, err := conn.Exec(env.ctx, `UPDATE vela.aggregate_bindings SET active_binding_id=$1
WHERE tenant_id='integration' AND agent_id=$2 AND aggregate_id='agg-m'`, newBindingID, agent.Agent.ID); err != nil {
		t.Fatalf("switch active binding failed: %v", err)
	}
	rows := phase3BindingRows(t, env, agent.Agent.ID, "agg-m")
	if len(rows) != 2 {
		t.Fatalf("binding history rows = %d, want 2", len(rows))
	}
	// immutable_binding trigger still protects both old and new rows.
	for _, id := range []uuid.UUID{oldBindingID, newBindingID} {
		if _, err := conn.Exec(env.ctx, `UPDATE vela.actor_bindings SET actor_uid='mutated' WHERE id=$1`, id); err == nil {
			t.Fatal("actor binding was mutable after migration v11")
		}
		if _, err := conn.Exec(env.ctx, `DELETE FROM vela.actor_bindings WHERE id=$1`, id); err == nil {
			t.Fatal("actor binding was deletable after migration v11")
		}
	}
	// Duplicate cluster/actor_uid remains rejected.
	if _, err := conn.Exec(env.ctx, `INSERT INTO vela.actor_bindings
(id, tenant_id, agent_id, cluster_id, atespace, actor_name, actor_uid, harness_id, credential_ref, aggregate_id)
VALUES ($1, 'integration', $2, 'substrate', 'test', $3, 'uid-recreated-1', $4, 'vela', 'agg-m')`,
		uuid.New(), agent.Agent.ID, oldName, oldRows[0].HarnessID); err == nil {
		t.Fatal("duplicate actor_uid was accepted")
	}

	// Registration conflict semantics are preserved even without the DB unique:
	// the active aggregate is using this actor name.
	call(t, env.server.URL, "POST", "/admin/v1/tenants/integration/agents", adminToken, domain.Registration{
		Name: "steal-dedicated", ActorName: oldName, ClusterID: "substrate", Atespace: "test", CredentialRef: "vela",
	}, 409, nil)
}

func TestDedicatedPhase3ActorLostDetectionAndRecovery(t *testing.T) {
	env := newPhase2Env(t, 0)
	agent := env.registerDedicated(t, "dedicated-lost")
	oldLoop := env.createRequest(t, agent, "lost-old", "agg-lost")
	record := env.aggregateRecord(t, agent.Agent.ID, "agg-lost")
	if record.State != "active" || record.ActiveBindingID == nil {
		t.Fatalf("initial record = %+v", record)
	}
	oldBindingID := *record.ActiveBindingID
	oldName := env.actorName(agent.Agent.ID, "agg-lost")

	env.ate.removeActor(oldName)
	beforeLost := testutil.ToFloat64(metrics.Default().AggregateLostTotal.WithLabelValues("not_found"))
	maintainer := env.maintainer(10 * time.Minute)
	lost, err := maintainer.ReconcileIdentity(env.ctx, 10)
	if err != nil || lost != 1 {
		t.Fatalf("ReconcileIdentity lost=%d err=%v", lost, err)
	}
	failedRecord := env.aggregateRecord(t, agent.Agent.ID, "agg-lost")
	if failedRecord.State != "failed" || failedRecord.LastError == nil || *failedRecord.LastError != "actor not found" ||
		failedRecord.RetryCount != 1 || failedRecord.NextRetryAt == nil || !failedRecord.NextRetryAt.After(time.Now()) ||
		failedRecord.ActiveBindingID == nil || *failedRecord.ActiveBindingID != oldBindingID {
		t.Fatalf("lost aggregate record = %+v", failedRecord)
	}
	oldRequest, err := env.db.GetRequestByID(env.ctx, oldLoop.ID)
	if err != nil {
		t.Fatal(err)
	}
	if oldRequest.Status != "failed" || phase3FailureReason(t, oldRequest.Result) != "actor_lost" {
		t.Fatalf("old request after actor loss = status=%q result=%s", oldRequest.Status, oldRequest.Result)
	}
	var detail struct {
		Request struct {
			Failure struct {
				Kind   string `json:"kind"`
				Reason string `json:"reason"`
			} `json:"failure"`
		} `json:"request"`
	}
	call(t, env.server.URL, "GET", "/v1/requests/"+oldLoop.ID.String(), testAPIToken, nil, 200, &detail)
	if detail.Request.Failure.Kind != "actor_failed" || detail.Request.Failure.Reason != "actor_lost" {
		t.Fatalf("presented failure = %+v", detail.Request.Failure)
	}
	if got := testutil.ToFloat64(metrics.Default().AggregateLostTotal.WithLabelValues("not_found")); got != beforeLost+1 {
		t.Fatalf("lost not_found metric = %v, want %v", got, beforeLost+1)
	}
	if rows := phase3BindingRows(t, env, agent.Agent.ID, "agg-lost"); len(rows) != 1 {
		t.Fatalf("lost marking created bindings: %d", len(rows))
	}

	// Recovery uses the existing failed retry flow, recreating the same actor
	// name with a new UID and committing a new immutable binding row.
	newUID := "uid-" + oldName + "-v2"
	env.ate.setNextCreateUID(newUID)
	env.actorStub.setUID(oldName, newUID)
	env.exec(t, `UPDATE vela.aggregate_bindings SET next_retry_at=clock_timestamp() - interval '1 second'
WHERE tenant_id='integration' AND agent_id=$1 AND aggregate_id='agg-lost'`, agent.Agent.ID)
	retried, err := maintainer.RetryFailed(env.ctx, 10)
	if err != nil || retried != 1 {
		t.Fatalf("RetryFailed retried=%d err=%v", retried, err)
	}
	recovered := env.aggregateRecord(t, agent.Agent.ID, "agg-lost")
	if recovered.State != "active" || recovered.ActiveBindingID == nil || *recovered.ActiveBindingID == oldBindingID ||
		recovered.Generation != 1 || recovered.DesiredActorName != oldName ||
		recovered.RetryCount != 0 || recovered.NextRetryAt != nil || recovered.LastError != nil {
		t.Fatalf("recovered aggregate record = %+v", recovered)
	}
	newBindingID := *recovered.ActiveBindingID
	rows := phase3BindingRows(t, env, agent.Agent.ID, "agg-lost")
	if len(rows) != 2 {
		t.Fatalf("binding rows after recovery = %d, want 2", len(rows))
	}
	var oldRow, newRow domain.Binding
	for _, row := range rows {
		if row.ID == oldBindingID {
			oldRow = row
		}
		if row.ID == newBindingID {
			newRow = row
		}
	}
	if oldRow.ID == uuid.Nil || newRow.ID == uuid.Nil || newRow.ActorName != oldName || newRow.ActorUID != newUID ||
		newRow.HarnessID != oldRow.HarnessID || oldRow.ActorName != oldName {
		t.Fatalf("recovered binding rows old=%+v new=%+v", oldRow, newRow)
	}
	if uid, _, ok := env.ate.actorState(oldName); !ok || uid != newUID {
		t.Fatalf("recreated actor state uid=%q ok=%v, want %q", uid, ok, newUID)
	}
	oldRequest, err = env.db.GetRequestByID(env.ctx, oldLoop.ID)
	if err != nil || oldRequest.Status != "failed" || phase3FailureReason(t, oldRequest.Result) != "actor_lost" {
		t.Fatalf("old request changed after recovery: %+v err=%v", oldRequest, err)
	}

	// New requests use the new binding and reuse the same actor name/harness.
	fresh := env.createRequest(t, agent, "lost-new", "agg-lost")
	if fresh.HarnessID != oldRow.HarnessID {
		t.Fatalf("recovered request harness = %q, want reattached %q", fresh.HarnessID, oldRow.HarnessID)
	}
	startPhase2Pipeline(t, env, false)
	eventually(t, 10*time.Second, func() bool {
		current, err := env.db.GetRequestByID(env.ctx, fresh.ID)
		return err == nil && current.Status == "completed"
	})
	conn := openPhase2Conn(t, env)
	defer conn.Close(env.ctx)
	var requestBinding uuid.UUID
	if err := conn.QueryRow(env.ctx, `SELECT binding_id FROM vela.agent_requests WHERE id=$1`, fresh.ID).Scan(&requestBinding); err != nil || requestBinding != newBindingID {
		t.Fatalf("fresh request binding = %s err=%v, want %s", requestBinding, err, newBindingID)
	}
}

func TestDedicatedPhase3UIDDriftDetectionAndRecovery(t *testing.T) {
	env := newPhase2Env(t, 0)
	agent := env.registerDedicated(t, "dedicated-drift")
	oldReq := env.createRequest(t, agent, "drift-old", "agg-drift")
	record := env.aggregateRecord(t, agent.Agent.ID, "agg-drift")
	if record.ActiveBindingID == nil {
		t.Fatal("missing active binding")
	}
	oldBindingID := *record.ActiveBindingID
	actorName := env.actorName(agent.Agent.ID, "agg-drift")
	driftedUID := "uid-" + actorName + "-drifted"
	env.ate.setActorUID(actorName, driftedUID)
	env.actorStub.setUID(actorName, driftedUID)
	maintainer := env.maintainer(10 * time.Minute)

	// Transient ate-api errors must not mark the aggregate lost.
	env.ate.setGetActorErr(ateapi.ErrUnavailable)
	lost, err := maintainer.ReconcileIdentity(env.ctx, 10)
	if err != nil || lost != 0 {
		t.Fatalf("unavailable ReconcileIdentity lost=%d err=%v", lost, err)
	}
	if current := env.aggregateRecord(t, agent.Agent.ID, "agg-drift"); current.State != "active" {
		t.Fatalf("unavailable get actor changed state: %+v", current)
	}
	if current, err := env.db.GetRequestByID(env.ctx, oldReq.ID); err != nil || current.Status != "queued" {
		t.Fatalf("unavailable get actor failed request: %+v err=%v", current, err)
	}
	env.ate.setGetActorErr(nil)

	beforeDrift := testutil.ToFloat64(metrics.Default().AggregateLostTotal.WithLabelValues("uid_drift"))
	lost, err = maintainer.ReconcileIdentity(env.ctx, 10)
	if err != nil || lost != 1 {
		t.Fatalf("drift ReconcileIdentity lost=%d err=%v", lost, err)
	}
	failedRecord := env.aggregateRecord(t, agent.Agent.ID, "agg-drift")
	if failedRecord.State != "failed" || failedRecord.LastError == nil || *failedRecord.LastError != "actor uid drift" ||
		failedRecord.RetryCount != 1 || failedRecord.ActiveBindingID == nil || *failedRecord.ActiveBindingID != oldBindingID {
		t.Fatalf("drift aggregate record = %+v", failedRecord)
	}
	oldRequest, err := env.db.GetRequestByID(env.ctx, oldReq.ID)
	if err != nil {
		t.Fatal(err)
	}
	if oldRequest.Status != "failed" || phase3FailureReason(t, oldRequest.Result) != "actor_uid_drift" {
		t.Fatalf("old request after drift = status=%q result=%s", oldRequest.Status, oldRequest.Result)
	}
	if got := testutil.ToFloat64(metrics.Default().AggregateLostTotal.WithLabelValues("uid_drift")); got != beforeDrift+1 {
		t.Fatalf("lost uid_drift metric = %v, want %v", got, beforeDrift+1)
	}

	env.exec(t, `UPDATE vela.aggregate_bindings SET next_retry_at=clock_timestamp() - interval '1 second'
WHERE tenant_id='integration' AND agent_id=$1 AND aggregate_id='agg-drift'`, agent.Agent.ID)
	retried, err := maintainer.RetryFailed(env.ctx, 10)
	if err != nil || retried != 1 {
		t.Fatalf("drift RetryFailed retried=%d err=%v", retried, err)
	}
	recovered := env.aggregateRecord(t, agent.Agent.ID, "agg-drift")
	if recovered.State != "active" || recovered.ActiveBindingID == nil || *recovered.ActiveBindingID == oldBindingID {
		t.Fatalf("recovered drift record = %+v", recovered)
	}
	rows := phase3BindingRows(t, env, agent.Agent.ID, "agg-drift")
	if len(rows) != 2 {
		t.Fatalf("drift binding rows = %d, want 2", len(rows))
	}
	var newRow domain.Binding
	for _, row := range rows {
		if row.ID == *recovered.ActiveBindingID {
			newRow = row
		}
	}
	if newRow.ActorUID != driftedUID || newRow.ActorName != actorName || newRow.HarnessID != "test:test/"+actorName {
		t.Fatalf("drift recovered binding = %+v", newRow)
	}
}

func TestDedicatedPhase3AutoDeletePolicy(t *testing.T) {
	env := newPhase2Env(t, 0)
	agent := env.registerDedicated(t, "dedicated-delete")
	maintainer := env.maintainer(10 * time.Minute)
	maintainer.AggregateDeleteAfter = 10 * time.Minute

	// Not past threshold: must not delete.
	notDue := env.createRequest(t, agent, "delete-notdue", "agg-notdue")
	env.completeRequest(t, notDue.ID)
	env.exec(t, `UPDATE vela.aggregate_bindings SET state='suspended', suspended_at=clock_timestamp(), last_activity_at=clock_timestamp()
WHERE tenant_id='integration' AND agent_id=$1 AND aggregate_id='agg-notdue'`, agent.Agent.ID)
	// In-flight queued request blocks deletion even when aged.
	inFlight := env.createRequest(t, agent, "delete-inflight", "agg-inflight")
	phase3SetSuspended(t, env, agent.Agent.ID, "agg-inflight", time.Hour)

	beforeDeleteCalls := env.ate.deleteCount()
	if count, err := maintainer.DeleteIdle(env.ctx, 10); err != nil || count != 0 {
		t.Fatalf("not-due/in-flight DeleteIdle count=%d err=%v", count, err)
	}
	if env.ate.deleteCount() != beforeDeleteCalls {
		t.Fatal("not-due/in-flight aggregates called DeleteActor")
	}
	if current, err := env.db.GetRequestByID(env.ctx, inFlight.ID); err != nil || current.Status != "queued" {
		t.Fatalf("in-flight request changed: %+v err=%v", current, err)
	}

	// Disabled policy performs nothing even for an aged suspended aggregate.
	disabled := env.createRequest(t, agent, "delete-disabled", "agg-disabled")
	env.completeRequest(t, disabled.ID)
	phase3SetSuspended(t, env, agent.Agent.ID, "agg-disabled", time.Hour)
	maintainer.AggregateDeleteAfter = 0
	if count, err := maintainer.DeleteIdle(env.ctx, 10); err != nil || count != 0 {
		t.Fatalf("disabled DeleteIdle count=%d err=%v", count, err)
	}
	if current := env.aggregateRecord(t, agent.Agent.ID, "agg-disabled"); current.State != "suspended" {
		t.Fatalf("disabled policy changed aggregate: %+v", current)
	}
	env.exec(t, `UPDATE vela.aggregate_bindings SET state='active', suspended_at=NULL
WHERE tenant_id='integration' AND agent_id=$1 AND aggregate_id='agg-disabled'`, agent.Agent.ID)
	maintainer.AggregateDeleteAfter = 10 * time.Minute

	// Aged suspended aggregate is deleted; Actor removed, state retired,
	// active_binding_id retained, binding/history kept.
	aged := env.createRequest(t, agent, "delete-aged", "agg-aged")
	env.completeRequest(t, aged.ID)
	phase3SetSuspended(t, env, agent.Agent.ID, "agg-aged", time.Hour)
	agedBefore := env.aggregateRecord(t, agent.Agent.ID, "agg-aged")
	if agedBefore.ActiveBindingID == nil {
		t.Fatal("aged aggregate has no active binding")
	}
	agedActorName := env.actorName(agent.Agent.ID, "agg-aged")
	beforeSuccess := testutil.ToFloat64(metrics.Default().AggregateDeleteTotal.WithLabelValues("success"))
	if count, err := maintainer.DeleteIdle(env.ctx, 10); err != nil || count != 1 {
		t.Fatalf("aged DeleteIdle count=%d err=%v", count, err)
	}
	agedAfter := env.aggregateRecord(t, agent.Agent.ID, "agg-aged")
	if agedAfter.State != "retired" || agedAfter.ActiveBindingID == nil || *agedAfter.ActiveBindingID != *agedBefore.ActiveBindingID {
		t.Fatalf("aged aggregate after delete = %+v", agedAfter)
	}
	if _, _, ok := env.ate.actorState(agedActorName); ok {
		t.Fatal("aged actor still exists in ate-api")
	}
	if rows := phase3BindingRows(t, env, agent.Agent.ID, "agg-aged"); len(rows) != 1 {
		t.Fatalf("deleted aggregate lost binding history: %d", len(rows))
	}
	if got := testutil.ToFloat64(metrics.Default().AggregateDeleteTotal.WithLabelValues("success")); got != beforeSuccess+1 {
		t.Fatalf("delete success metric = %v, want %v", got, beforeSuccess+1)
	}

	// DeleteActor NotFound is tolerated.
	missing := env.createRequest(t, agent, "delete-missing", "agg-missing")
	env.completeRequest(t, missing.ID)
	phase3SetSuspended(t, env, agent.Agent.ID, "agg-missing", time.Hour)
	missingActorName := env.actorName(agent.Agent.ID, "agg-missing")
	env.ate.removeActor(missingActorName)
	beforeNotFound := testutil.ToFloat64(metrics.Default().AggregateDeleteTotal.WithLabelValues("not_found"))
	if count, err := maintainer.DeleteIdle(env.ctx, 10); err != nil || count != 1 {
		t.Fatalf("missing DeleteIdle count=%d err=%v", count, err)
	}
	if current := env.aggregateRecord(t, agent.Agent.ID, "agg-missing"); current.State != "retired" {
		t.Fatalf("missing aggregate after delete = %+v", current)
	}
	if got := testutil.ToFloat64(metrics.Default().AggregateDeleteTotal.WithLabelValues("not_found")); got != beforeNotFound+1 {
		t.Fatalf("delete not_found metric = %v, want %v", got, beforeNotFound+1)
	}

	// DeleteActor failure keeps deleting with last_error and retries later.
	failing := env.createRequest(t, agent, "delete-fail", "agg-fail")
	env.completeRequest(t, failing.ID)
	phase3SetSuspended(t, env, agent.Agent.ID, "agg-fail", time.Hour)
	env.ate.setDeleteErr(errors.New("delete unavailable"))
	beforeFailed := testutil.ToFloat64(metrics.Default().AggregateDeleteTotal.WithLabelValues("failed"))
	if count, err := maintainer.DeleteIdle(env.ctx, 10); err != nil || count != 0 {
		t.Fatalf("failing DeleteIdle count=%d err=%v", count, err)
	}
	failedDelete := env.aggregateRecord(t, agent.Agent.ID, "agg-fail")
	if failedDelete.State != "deleting" || failedDelete.LastError == nil || *failedDelete.LastError != "delete unavailable" {
		t.Fatalf("failed delete record = %+v", failedDelete)
	}
	if got := testutil.ToFloat64(metrics.Default().AggregateDeleteTotal.WithLabelValues("failed")); got != beforeFailed+1 {
		t.Fatalf("delete failed metric = %v, want %v", got, beforeFailed+1)
	}
	env.ate.setDeleteErr(nil)
	if count, err := maintainer.DeleteIdle(env.ctx, 10); err != nil || count != 1 {
		t.Fatalf("retry deleting DeleteIdle count=%d err=%v", count, err)
	}
	if current := env.aggregateRecord(t, agent.Agent.ID, "agg-fail"); current.State != "retired" {
		t.Fatalf("retried delete aggregate = %+v", current)
	}
}

type adminAggregateBindingResponse struct {
	AggregateBinding domain.AggregateBinding `json:"aggregateBinding"`
}

func TestDedicatedPhase3ManualRetireAndReset(t *testing.T) {
	env := newPhase2Env(t, 0)
	agent := env.registerDedicated(t, "dedicated-admin-lifecycle")
	agentPath := "/admin/v1/tenants/integration/agents/" + agent.Agent.ID.String() + "/aggregate-bindings"

	// Unknown aggregate/agent is 404.
	call(t, env.server.URL, "POST", agentPath+"/missing/retire", adminToken, nil, 404, nil)
	call(t, env.server.URL, "POST", agentPath+"/missing/reset", adminToken, nil, 404, nil)
	call(t, env.server.URL, "POST", "/admin/v1/tenants/integration/agents/"+uuid.NewString()+"/aggregate-bindings/default/retire", adminToken, nil, 404, nil)

	// Retire rejects in-flight requests.
	retireReq := env.createRequest(t, agent, "retire-first", "agg-retire")
	record := env.aggregateRecord(t, agent.Agent.ID, "agg-retire")
	if record.ActiveBindingID == nil {
		t.Fatal("missing active binding")
	}
	retireBindingID := *record.ActiveBindingID
	retireName := env.actorName(agent.Agent.ID, "agg-retire")
	var conflict struct {
		Error string `json:"error"`
	}
	call(t, env.server.URL, "POST", agentPath+"/agg-retire/retire", adminToken, nil, 409, &conflict)
	if conflict.Error != "aggregate has in-flight requests" {
		t.Fatalf("retire conflict error = %q", conflict.Error)
	}
	if _, _, ok := env.ate.actorState(retireName); !ok {
		t.Fatal("rejected retire deleted the actor")
	}

	env.completeRequest(t, retireReq.ID)
	beforeDelete := testutil.ToFloat64(metrics.Default().AggregateDeleteTotal.WithLabelValues("success"))
	beforeCalls := env.ate.deleteCount()
	var retired adminAggregateBindingResponse
	call(t, env.server.URL, "POST", agentPath+"/agg-retire/retire", adminToken, nil, 200, &retired)
	if retired.AggregateBinding.State != "retired" || retired.AggregateBinding.ActorName != retireName ||
		retired.AggregateBinding.Generation != 1 || retired.AggregateBinding.BindingID == nil ||
		*retired.AggregateBinding.BindingID != retireBindingID {
		t.Fatalf("retire response = %+v", retired.AggregateBinding)
	}
	if env.ate.deleteCount() != beforeCalls+1 {
		t.Fatalf("retire delete calls = %d, want %d", env.ate.deleteCount(), beforeCalls+1)
	}
	if _, _, ok := env.ate.actorState(retireName); ok {
		t.Fatal("retired actor still exists in ate-api")
	}
	retiredRecord := env.aggregateRecord(t, agent.Agent.ID, "agg-retire")
	if retiredRecord.State != "retired" || retiredRecord.ActiveBindingID == nil || *retiredRecord.ActiveBindingID != retireBindingID ||
		retiredRecord.SuspendedAt != nil || retiredRecord.LeaseOwner != nil || retiredRecord.LeaseExpiresAt != nil {
		t.Fatalf("retired record = %+v", retiredRecord)
	}
	// Idempotent retire returns the view without deleting again.
	var retiredAgain adminAggregateBindingResponse
	call(t, env.server.URL, "POST", agentPath+"/agg-retire/retire", adminToken, nil, 200, &retiredAgain)
	if retiredAgain.AggregateBinding.State != "retired" || env.ate.deleteCount() != beforeCalls+1 {
		t.Fatalf("idempotent retire = %+v calls=%d", retiredAgain.AggregateBinding, env.ate.deleteCount())
	}
	if got := testutil.ToFloat64(metrics.Default().AggregateDeleteTotal.WithLabelValues("success")); got != beforeDelete {
		t.Fatal("manual retire incremented automatic delete metric")
	}
	// Historical old binding/retired mapping no longer blocks registering the
	// same actor name (with a fresh UID).
	if _, err := env.db.RegisterAgent(env.ctx, "integration", domain.Registration{
		Name: "re-register-old-name", ClusterID: "substrate", Atespace: "test", ActorName: retireName, CredentialRef: "vela",
	}, domain.Binding{
		ClusterID: "substrate", Atespace: "test", ActorName: retireName,
		ActorUID: "uid-new-registration", HarnessID: "test:test/re-registered", CredentialRef: "vela",
	}); err != nil {
		t.Fatalf("historical retired binding blocked re-registration: %v", err)
	}

	// Reset rejects in-flight requests.
	resetReq := env.createRequest(t, agent, "reset-first", "agg-reset")
	resetRecordBefore := env.aggregateRecord(t, agent.Agent.ID, "agg-reset")
	if resetRecordBefore.ActiveBindingID == nil || resetRecordBefore.Generation != 1 {
		t.Fatalf("initial reset record = %+v", resetRecordBefore)
	}
	resetOldBindingID := *resetRecordBefore.ActiveBindingID
	resetOldName := env.actorName(agent.Agent.ID, "agg-reset")
	call(t, env.server.URL, "POST", agentPath+"/agg-reset/reset", adminToken, nil, 409, &conflict)
	if conflict.Error != "aggregate has in-flight requests" {
		t.Fatalf("reset conflict error = %q", conflict.Error)
	}

	env.completeRequest(t, resetReq.ID)
	beforeResetMetric := testutil.ToFloat64(metrics.Default().AggregateResetTotal.WithLabelValues("success"))
	beforeResetDelete := env.ate.deleteCount()
	var reset adminAggregateBindingResponse
	call(t, env.server.URL, "POST", agentPath+"/agg-reset/reset", adminToken, nil, 200, &reset)
	resetNewName := domain.DedicatedActorNameForGeneration("substrate", "test", "integration", agent.Agent.ID, "agg-reset", 2)
	if reset.AggregateBinding.State != "retired" || reset.AggregateBinding.Generation != 2 ||
		reset.AggregateBinding.ActorName != resetNewName || reset.AggregateBinding.BindingID != nil ||
		reset.AggregateBinding.ActorUID != "" || reset.AggregateBinding.HarnessID != "" ||
		reset.AggregateBinding.LastError != "" {
		t.Fatalf("reset response = %+v", reset.AggregateBinding)
	}
	if env.ate.deleteCount() != beforeResetDelete+1 {
		t.Fatalf("reset delete calls = %d, want %d", env.ate.deleteCount(), beforeResetDelete+1)
	}
	if _, _, ok := env.ate.actorState(resetOldName); ok {
		t.Fatal("reset old actor still exists in ate-api")
	}
	if got := testutil.ToFloat64(metrics.Default().AggregateResetTotal.WithLabelValues("success")); got != beforeResetMetric+1 {
		t.Fatalf("reset success metric = %v, want %v", got, beforeResetMetric+1)
	}
	resetRecord := env.aggregateRecord(t, agent.Agent.ID, "agg-reset")
	if resetRecord.Generation != 2 || resetRecord.State != "retired" || resetRecord.ActiveBindingID != nil ||
		resetRecord.SuspendedAt != nil || resetRecord.LastError != nil || resetRecord.LeaseOwner != nil ||
		resetRecord.LeaseExpiresAt != nil || resetRecord.RetryCount != 0 || resetRecord.NextRetryAt != nil ||
		resetRecord.LastActivityAt != nil || resetRecord.DesiredActorName != resetNewName {
		t.Fatalf("reset record = %+v", resetRecord)
	}
	if rows := phase3BindingRows(t, env, agent.Agent.ID, "agg-reset"); len(rows) != 1 {
		t.Fatalf("reset removed historical binding row: %d", len(rows))
	}

	// Next request provisions a clean new-name/new-harness Actor and new binding.
	recoveredUID := "uid-" + resetNewName + "-v2"
	env.ate.setNextCreateUID(recoveredUID)
	env.actorStub.setUID(resetNewName, recoveredUID)
	fresh := env.createRequest(t, agent, "reset-next", "agg-reset")
	active := env.aggregateRecord(t, agent.Agent.ID, "agg-reset")
	if active.State != "active" || active.Generation != 2 || active.ActiveBindingID == nil ||
		*active.ActiveBindingID == resetOldBindingID || active.DesiredActorName != resetNewName {
		t.Fatalf("reset re-provisioned record = %+v", active)
	}
	if uid, _, ok := env.ate.actorState(resetNewName); !ok || uid != recoveredUID {
		t.Fatalf("new generation actor = uid %q ok=%v, want %q", uid, ok, recoveredUID)
	}
	rows := phase3BindingRows(t, env, agent.Agent.ID, "agg-reset")
	if len(rows) != 2 {
		t.Fatalf("reset binding rows = %d, want 2", len(rows))
	}
	var oldBinding, newBinding domain.Binding
	for _, row := range rows {
		if row.ID == resetOldBindingID {
			oldBinding = row
		}
		if row.ID == *active.ActiveBindingID {
			newBinding = row
		}
	}
	if oldBinding.ID == uuid.Nil || oldBinding.ActorName != resetOldName ||
		newBinding.ID == uuid.Nil || newBinding.ActorName != resetNewName ||
		newBinding.ActorUID != recoveredUID || newBinding.HarnessID != "test:test/"+resetNewName {
		t.Fatalf("reset bindings old=%+v new=%+v", oldBinding, newBinding)
	}
	if fresh.HarnessID != newBinding.HarnessID || fresh.HarnessID == oldBinding.HarnessID {
		t.Fatalf("reset request harness = %q, old=%q new=%q", fresh.HarnessID, oldBinding.HarnessID, newBinding.HarnessID)
	}
	startPhase2Pipeline(t, env, false)
	eventually(t, 10*time.Second, func() bool {
		current, err := env.db.GetRequestByID(env.ctx, fresh.ID)
		return err == nil && current.Status == "completed"
	})

	// Store-level reset race behavior: even when a queued request exists, the
	// reset transaction fails it with reason aggregate_reset.
	raceReq := env.createRequest(t, agent, "reset-race", "agg-reset-race")
	updated, err := env.db.ResetAggregateBinding(env.ctx, "integration", agent.Agent.ID, "agg-reset-race")
	if err != nil || updated.Generation != 2 || updated.State != "retired" || updated.ActiveBindingID != nil {
		t.Fatalf("store reset = %+v err=%v", updated, err)
	}
	raceRequest, err := env.db.GetRequestByID(env.ctx, raceReq.ID)
	if err != nil {
		t.Fatal(err)
	}
	if raceRequest.Status != "failed" || phase3FailureReason(t, raceRequest.Result) != "aggregate_reset" {
		t.Fatalf("raced reset request = status=%q result=%s", raceRequest.Status, raceRequest.Result)
	}
}

func TestDedicatedPhase3OldBindingFailedOnActorReplace(t *testing.T) {
	env := newPhase2Env(t, 0)
	agent := env.registerDedicated(t, "dedicated-replace-requests")
	oldReq := env.createRequest(t, agent, "replace-old", "agg-replace")
	record := env.aggregateRecord(t, agent.Agent.ID, "agg-replace")
	if record.ActiveBindingID == nil {
		t.Fatal("missing active binding")
	}
	oldBindingID := *record.ActiveBindingID
	actorName := env.actorName(agent.Agent.ID, "agg-replace")
	// Mark lost to put the row in failed with the old active binding retained.
	env.ate.removeActor(actorName)
	maintainer := env.maintainer(10 * time.Minute)
	if lost, err := maintainer.ReconcileIdentity(env.ctx, 10); err != nil || lost != 1 {
		t.Fatalf("lost=%d err=%v", lost, err)
	}
	// Simulate a queued request still pinned to the old binding at commit time.
	extra, created, err := env.db.CreateRequestWithBinding(env.ctx, "integration", agent.Agent.ID, oldBindingID, "replace-old-2", "agg-replace", "hello")
	if err == nil && created {
		// CreateRequestWithBinding requires the aggregate's active binding to match;
		// state is failed so this may be rejected, which is also fine.
		_ = extra
	}
	newUID := "uid-" + actorName + "-replacement"
	env.ate.setNextCreateUID(newUID)
	env.actorStub.setUID(actorName, newUID)
	var extraReqID uuid.UUID
	conn := openPhase2Conn(t, env)
	if err := conn.QueryRow(env.ctx, `INSERT INTO vela.agent_requests
(id, tenant_id, harness_id, request_id, aggregate_id, prompt, prompt_hash, status, agent_id, binding_id)
VALUES ($1, 'integration', $2, 'replace-race', 'agg-replace', 'hello', $3, 'queued', $4, $5)
RETURNING id`, uuid.New(), "test:test/"+actorName, domain.HashPrompt("hello"), agent.Agent.ID, oldBindingID).Scan(&extraReqID); err != nil {
		conn.Close(env.ctx)
		t.Fatal(err)
	}
	conn.Close(env.ctx)
	env.exec(t, `UPDATE vela.aggregate_bindings SET next_retry_at=clock_timestamp() - interval '1 second'
WHERE tenant_id='integration' AND agent_id=$1 AND aggregate_id='agg-replace'`, agent.Agent.ID)
	if retried, err := maintainer.RetryFailed(env.ctx, 10); err != nil || retried != 1 {
		t.Fatalf("retried=%d err=%v", retried, err)
	}
	oldRequest, err := env.db.GetRequestByID(env.ctx, oldReq.ID)
	if err != nil {
		t.Fatal(err)
	}
	if oldRequest.Status != "failed" {
		t.Fatalf("old lost request status = %q", oldRequest.Status)
	}
	raceRequest, err := env.db.GetRequestByID(env.ctx, extraReqID)
	if err != nil {
		t.Fatal(err)
	}
	if raceRequest.Status != "failed" || phase3FailureReason(t, raceRequest.Result) != "actor_replaced" {
		t.Fatalf("old binding queued request at replace = status=%q result=%s", raceRequest.Status, raceRequest.Result)
	}
}
