//go:build integration

package integration

import (
	"testing"

	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/ai-hermes/vela/control-plane/internal/metrics"
	"github.com/jackc/pgx/v5"
	"github.com/prometheus/client_golang/prometheus/testutil"
)

func TestDedicatedQuotaPrecheckPreventsProvision(t *testing.T) {
	ate := &fakeDedicatedAte{}
	ctx, db, server := newDedicatedRegistry(t, ate)
	conn, err := pgx.Connect(ctx, testDatabaseURL)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(ctx)
	agent := registerAgentWithPolicy(t, server.URL, "integration", "quota-dedicated-precheck", "dedicated")
	one := int64(1)
	if _, err := db.UpdateTenantQuota(ctx, "integration", domain.TenantQuotaPatch{
		MaxConcurrent: domain.TenantQuotaOverridePatch{Set: true, Value: &one},
	}, "test"); err != nil {
		t.Fatal(err)
	}
	path := "/v1/agents/" + agent.Agent.ID.String() + "/requests"
	var first struct {
		Request domain.Request `json:"request"`
		Created bool           `json:"created"`
	}
	call(t, server.URL, "POST", path, testAPIToken, map[string]string{
		"requestId": "dedicated-quota-first", "aggregateId": "quota-existing", "prompt": "first",
	}, 202, &first)
	if !first.Created {
		t.Fatal("initial dedicated request was not created")
	}

	rejectionMetric := metrics.Default().TenantQuotaRejections.WithLabelValues("concurrent", "tenant")
	rejectionsBefore := testutil.ToFloat64(rejectionMetric)
	var rejection struct {
		Error string `json:"error"`
		Quota string `json:"quota"`
	}
	call(t, server.URL, "POST", path, testAPIToken, map[string]string{
		"requestId": "dedicated-quota-new", "aggregateId": "quota-new", "prompt": "must not provision",
	}, 429, &rejection)
	if rejection.Error != "quota exceeded" || rejection.Quota != "concurrent" {
		t.Fatalf("dedicated quota response = %+v", rejection)
	}
	if got := testutil.ToFloat64(rejectionMetric); got != rejectionsBefore+1 {
		t.Fatalf("dedicated quota rejection metric = %v, want %v", got, rejectionsBefore+1)
	}

	// Replay detection precedes the precheck, so the existing request remains
	// idempotent while the tenant is full and does not increment rejections.
	var replay struct {
		Request domain.Request `json:"request"`
		Created bool           `json:"created"`
	}
	call(t, server.URL, "POST", path, testAPIToken, map[string]string{
		"requestId": "dedicated-quota-first", "aggregateId": "quota-existing", "prompt": "first",
	}, 202, &replay)
	if replay.Created || replay.Request.ID != first.Request.ID {
		t.Fatalf("dedicated replay under quota pressure = created:%v id:%s", replay.Created, replay.Request.ID)
	}
	if got := testutil.ToFloat64(rejectionMetric); got != rejectionsBefore+1 {
		t.Fatalf("dedicated replay changed rejection metric to %v", got)
	}

	var aggregateBindings, actorBindings int
	if err := conn.QueryRow(ctx, `SELECT count(*) FROM vela.aggregate_bindings
WHERE tenant_id='integration' AND agent_id=$1 AND aggregate_id='quota-new'`, agent.Agent.ID).
		Scan(&aggregateBindings); err != nil {
		t.Fatal(err)
	}
	if err := conn.QueryRow(ctx, `SELECT count(*) FROM vela.actor_bindings
WHERE tenant_id='integration' AND agent_id=$1 AND aggregate_id='quota-new'`, agent.Agent.ID).
		Scan(&actorBindings); err != nil {
		t.Fatal(err)
	}
	if aggregateBindings != 0 || actorBindings != 0 {
		t.Fatalf("rejected dedicated submission provisioned bindings: aggregate=%d actor=%d",
			aggregateBindings, actorBindings)
	}
	if create, _, _ := ate.counts(); create != 1 {
		t.Fatalf("dedicated Actor creations = %d, want only the initial request", create)
	}
}
