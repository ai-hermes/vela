//go:build integration

package integration

import (
	"encoding/json"
	"testing"

	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/jackc/pgx/v5"
)

func TestRunBudgetAdmissionAndReplay(t *testing.T) {
	for _, policy := range []string{"shared", "dedicated"} {
		t.Run(policy, func(t *testing.T) {
			ctx, db, server := newRegistry(t)
			if policy == "dedicated" {
				server = newDedicatedServer(t, db, &fakeDedicatedAte{}, nil)
			}
			agent := registerAgentWithPolicy(t, server.URL, "integration", "budget-"+policy, policy)
			id := agent.Agent.ID
			path := "/v1/agents/" + id.String() + "/requests"
			createRevision(t, server.URL, id, json.RawMessage(
				`{"revisionId":"first","config":{"runBudget":{"maxTokens":1000,"maxCostNanoUsd":25000000}}}`), 201)
			call(t, server.URL, "POST", revisionPath("integration", id)+"/first/activate", adminToken, nil, 400, nil)

			conn, err := pgx.Connect(ctx, testDatabaseURL)
			if err != nil {
				t.Fatal(err)
			}
			defer conn.Close(ctx)
			// Simulate revisions activated for a budget-capable harness. This
			// batch rejects activation until a harness implements the feature.
			setActive := func(revision string) {
				t.Helper()
				if _, err := conn.Exec(ctx, `UPDATE vela.agent_config_revisions SET status='active',activated_at=now()
WHERE tenant_id='integration' AND agent_id=$1 AND revision_id=$2`, id, revision); err != nil {
					t.Fatal(err)
				}
			}
			submit := func(requestID, fields string, status int) requestEnvelope {
				t.Helper()
				var result requestEnvelope
				call(t, server.URL, "POST", path, testAPIToken,
					json.RawMessage(`{"prompt":"hello","requestId":"`+requestID+`"`+fields+`}`), status, &result)
				return result
			}
			submit("lower", `,"runBudget":{"maxTokens":600}`, 400)
			setActive("first")
			submit("lower", `,"runBudget":{"maxTokens":1001}`, 400)
			submit("lower", `,"runBudget":null`, 400)
			lower := submit("lower", `,"runBudget":{"maxTokens":600}`, 202)
			empty := submit("empty", "", 202)
			if !lower.Created || !empty.Created {
				t.Fatal("valid submissions should create requests")
			}
			var revision string
			var pinned struct {
				domain.RunBudget
				Ceiling domain.RunBudgetLimits
			}
			if err := conn.QueryRow(ctx, `SELECT c.revision_id,b.budget
FROM vela.request_run_budgets b JOIN vela.agent_config_revisions c ON c.id=b.config_revision_id
WHERE b.request_id=$1`, lower.Request.ID).Scan(&revision, &pinned); err != nil {
				t.Fatal(err)
			}
			ceiling := domain.RunBudgetLimits{MaxTokens: 1000, MaxCostNanoUSD: 25000000}
			if revision != "first" || pinned.Ceiling != ceiling ||
				pinned.MaxTokens != 600 || pinned.MaxCostNanoUSD != ceiling.MaxCostNanoUSD ||
				pinned.OnExhausted != "fail" || pinned.MinOutputTokens != 1 {
				t.Fatalf("pinned revision and budget = %s %+v", revision, pinned)
			}
			createRevision(t, server.URL, id, json.RawMessage(
				`{"revisionId":"next","config":{"runBudget":{"maxTokens":500}}}`), 201)
			call(t, server.URL, "POST", revisionPath("integration", id)+"/first/archive", adminToken, nil, 200, nil)
			setActive("next")
			submit("new", `,"runBudget":{"maxCostNanoUsd":1}`, 400)

			// A full daily quota must not interrupt replay, even after the
			// original override stops fitting the active revision.
			one := int64(1)
			if _, err := db.UpdateTenantQuota(ctx, "integration", domain.TenantQuotaPatch{
				DailyTokens: domain.TenantQuotaOverridePatch{Set: true, Value: &one},
			}, "test"); err != nil {
				t.Fatal(err)
			}
			if _, err := conn.Exec(ctx, `INSERT INTO vela.tenant_token_usage (tenant_id,day,used_tokens)
VALUES ('integration',(now() AT TIME ZONE 'UTC')::date,1)`); err != nil {
				t.Fatal(err)
			}
			submit("fresh", "", 429)
			for _, check := range []struct {
				key, fields string
				original    requestEnvelope
			}{{"lower", `,"runBudget":{"maxTokens":6e2}`, lower}, {"empty", `,"runBudget":{}`, empty}} {
				if got := submit(check.key, check.fields, 202); got.Created || got.Request.ID != check.original.Request.ID {
					t.Fatalf("replay %s created=%v id=%s", check.key, got.Created, got.Request.ID)
				}
			}
			submit("lower", `,"runBudget":{"maxTokens":400}`, 409)
			submit("lower", "", 409)
		})
	}
}
