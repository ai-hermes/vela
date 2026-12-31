//go:build integration

package integration

import (
	"errors"
	"testing"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/db"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

func TestAggregateLifecycleWritesRejectLostLease(t *testing.T) {
	ctx, s, conn := setupNotifyTest(t)
	agentID, err := s.DefaultAgent(ctx, "integration")
	if err != nil {
		t.Fatal(err)
	}
	for _, state := range []string{"provisioning", "suspending", "deleting"} {
		t.Run(state, func(t *testing.T) {
			insertDedicatedBinding(t, ctx, conn, agentID, state, state+"-uid", state)
			l := domain.AggregateLease{TenantID: "integration", AgentID: agentID, AggregateID: "mem-" + state,
				State: state, Owner: "original", Epoch: 1}
			if err := conn.QueryRow(ctx, `UPDATE vela.aggregate_bindings SET config_fence_epoch = 1,
				lease_owner = $2, lease_expires_at = clock_timestamp() + interval '1 minute'
				WHERE aggregate_id = $1 RETURNING active_binding_id`, l.AggregateID, l.Owner).Scan(&l.BindingID); err != nil {
				t.Fatal(err)
			}
			if err := s.CheckAggregateLease(ctx, l); err != nil {
				t.Fatal(err)
			}
			if _, err := conn.Exec(ctx, `UPDATE vela.aggregate_bindings SET config_fence_epoch = 2
				WHERE active_binding_id = $1`, l.BindingID); err != nil {
				t.Fatal(err)
			}
			switch state {
			case "provisioning":
				err = s.FailAggregateBinding(ctx, l, "stale", time.Second, time.Minute)
			case "suspending":
				_, err = s.CommitAggregateSuspending(ctx, l)
			case "deleting":
				_, err = s.MarkAggregateRetired(ctx, l)
			}
			if !errors.Is(err, domain.ErrAggregateStateChanged) {
				t.Fatalf("stale epoch write = %v", err)
			}
		})
	}
}

func TestAggregateResumeLeaseRejectsStaleEpochAndExpiry(t *testing.T) {
	ctx, store, conn := setupNotifyTest(t)
	agentID, err := store.DefaultAgent(ctx, "integration")
	if err != nil {
		t.Fatal(err)
	}
	const tenant, aggregate, name, owner = "integration", "mem-resume-lease", "resume-lease", "old-owner"
	insertDedicatedBinding(t, ctx, conn, agentID, name, "resume-uid", "suspended")
	claim, err := store.ClaimAggregateBinding(ctx, tenant, agentID, aggregate, name, owner, time.Minute, 0)
	if err != nil || claim.Outcome != domain.AggregateClaimResume {
		t.Fatalf("resume claim = %+v, %v", claim, err)
	}
	check := func(epoch int64) error {
		return store.CheckAggregateResumeLease(ctx, tenant, agentID, aggregate, owner, claim.BindingID, epoch)
	}
	if err := check(claim.FenceEpoch); err != nil {
		t.Fatalf("live claim rejected: %v", err)
	}
	if _, err := conn.Exec(ctx, `UPDATE vela.aggregate_bindings SET config_fence_epoch = config_fence_epoch + 1
		WHERE agent_id = $1 AND aggregate_id = $2`, agentID, aggregate); err != nil {
		t.Fatal(err)
	}
	if err := check(claim.FenceEpoch); !errors.Is(err, domain.ErrAggregateStateChanged) {
		t.Fatalf("stale epoch lease check = %v", err)
	}
	if err := store.FailAggregateResume(ctx, tenant, agentID, aggregate, owner, claim.BindingID, claim.FenceEpoch, "stale"); err != nil {
		t.Fatal(err)
	}
	if err := check(claim.FenceEpoch + 1); err != nil {
		t.Fatalf("stale failure write cleared the live lease: %v", err)
	}
	if err := store.CommitAggregateResume(ctx, tenant, agentID, aggregate, owner, claim.BindingID, claim.FenceEpoch); err == nil {
		t.Fatal("resume committed with a stale epoch")
	}
	if _, err := conn.Exec(ctx, `UPDATE vela.aggregate_bindings SET lease_expires_at = clock_timestamp()
		WHERE agent_id = $1 AND aggregate_id = $2`, agentID, aggregate); err != nil {
		t.Fatal(err)
	}
	if err := check(claim.FenceEpoch + 1); !errors.Is(err, domain.ErrAggregateStateChanged) {
		t.Fatalf("expired lease check = %v", err)
	}
	if err := store.CommitAggregateResume(ctx, tenant, agentID, aggregate, owner, claim.BindingID, claim.FenceEpoch+1); err == nil {
		t.Fatal("resume committed with an expired lease")
	}
}

func TestAggregateConfigSwitchingStateConstraints(t *testing.T) {
	ctx, store, conn := setupNotifyTest(t)
	agentID, err := store.DefaultAgent(ctx, "integration")
	if err != nil {
		t.Fatal(err)
	}
	insertDedicatedBinding(t, ctx, conn, agentID, "switch-state", "switch-uid", "active")
	for _, tc := range []struct {
		name, state string
		kind        any
		allowed     bool
	}{
		{"active", "active", nil, true},
		{"provisioning", "provisioning", nil, true},
		{"suspending", "suspending", nil, true},
		{"suspended", "suspended", nil, true},
		{"deleting", "deleting", nil, true},
		{"retired", "retired", nil, true},
		{"failed", "failed", nil, true},
		{"emergency_stopping", "emergency_stopping", nil, true},
		{"emergency_failed", "emergency_failed", nil, true},
		{"config", "config_switching", "config", true},
		{"egress", "config_switching", "egress", true},
		{"recover", "config_switching", "recover", true},
		{"missing kind", "config_switching", nil, false},
		{"invalid kind", "config_switching", "typo", false},
		{"kind outside switch", "active", "config", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := conn.Exec(ctx, `UPDATE vela.aggregate_bindings SET state = $1, switch_kind = $2,
				switch_phase = CASE WHEN $1 = 'config_switching' THEN 'claimed' END,
				lease_owner = CASE WHEN $1 IN ('config_switching', 'emergency_stopping') THEN 'worker' END,
				lease_expires_at = CASE WHEN $1 IN ('config_switching', 'emergency_stopping') THEN clock_timestamp() END,
				emergency_stop_failures = CASE WHEN $1 = 'emergency_failed' THEN 1 ELSE 0 END
				WHERE agent_id = $3 AND aggregate_id = 'mem-switch-state'`, tc.state, tc.kind, agentID)
			var pgErr *pgconn.PgError
			if tc.allowed && err != nil || !tc.allowed && (!errors.As(err, &pgErr) || pgErr.Code != "23514") {
				t.Fatalf("allowed=%v, update error=%v", tc.allowed, err)
			}
		})
	}
}

func TestAggregateConfigSwitchingLease(t *testing.T) {
	env := newPhase2Env(t, 0)
	agent := env.registerDedicated(t, "switch-lease")
	request := env.createRequest(t, agent, "queued", "agg-switch")
	ctx := env.ctx
	conn, err := pgx.Connect(ctx, testDatabaseURL)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(ctx)
	q := db.New(conn)
	record := env.aggregateRecord(t, request.AgentID, request.AggregateID)
	if record.ActiveBindingID == nil {
		t.Fatal("missing active binding")
	}
	claim := db.ClaimAggregateConfigSwitchingParams{
		TenantID: request.TenantID, AgentID: request.AgentID, AggregateID: request.AggregateID,
		BindingID: *record.ActiveBindingID, LeaseOwner: "worker", LeaseMicros: time.Minute.Microseconds(), SwitchKind: "config",
	}
	first, err := q.ClaimAggregateConfigSwitching(ctx, claim)
	if err != nil || first.ConfigFenceEpoch != 1 || first.SwitchPhase.String != "claimed" {
		t.Fatalf("claim with queued request = %+v, %v", first, err)
	}
	resume := db.ClaimAggregateResumeLeaseParams{
		TenantID: claim.TenantID, AgentID: claim.AgentID, AggregateID: claim.AggregateID,
		LeaseOwner: "resume", LeaseMicros: claim.LeaseMicros,
	}
	if _, err := q.ClaimAggregateResumeLease(ctx, resume); !errors.Is(err, pgx.ErrNoRows) {
		t.Fatalf("resume during switch = %v", err)
	}
	claim.SwitchKind = "egress"
	if _, err := q.ClaimAggregateConfigSwitching(ctx, claim); !errors.Is(err, pgx.ErrNoRows) {
		t.Fatalf("egress during config switch = %v", err)
	}
	claim.SwitchKind = "config"
	env.completeRequest(t, request.ID)
	current := env.aggregateRecord(t, claim.AgentID, claim.AggregateID)
	if ok, err := env.db.ClaimAggregateSuspending(ctx, claim.TenantID, claim.AgentID, claim.AggregateID,
		claim.BindingID, "idle", time.Minute, current.LastActivityAt); err != nil || ok {
		t.Fatalf("idle claim during switch = %v, %v", ok, err)
	}
	phase := db.AdvanceAggregateConfigSwitchingParams{
		TenantID: claim.TenantID, AgentID: claim.AgentID, AggregateID: claim.AggregateID,
		BindingID: claim.BindingID, LeaseOwner: claim.LeaseOwner, FenceEpoch: first.ConfigFenceEpoch, NextPhase: "draining",
	}
	if rows, err := q.AdvanceAggregateConfigSwitching(ctx, phase); err != nil || rows != 1 {
		t.Fatalf("advance phase = %d, %v", rows, err)
	}
	env.exec(t, `UPDATE vela.aggregate_bindings SET lease_expires_at = clock_timestamp() - interval '1 second' WHERE agent_id = $1`, claim.AgentID)
	if rows, err := q.AdvanceAggregateConfigSwitching(ctx, phase); err != nil || rows != 0 {
		t.Fatalf("advance with expired lease = %d, %v", rows, err)
	}
	second, err := q.ClaimAggregateConfigSwitching(ctx, claim)
	if err != nil || second.ConfigFenceEpoch != first.ConfigFenceEpoch+1 || second.SwitchPhase.String != "draining" {
		t.Fatalf("takeover with same owner = %+v, %v", second, err)
	}
	if rows, err := q.AdvanceAggregateConfigSwitching(ctx, phase); err != nil || rows != 0 {
		t.Fatalf("advance with stale epoch = %d, %v", rows, err)
	}
	release := db.ReleaseAggregateConfigSwitchingParams{
		TenantID: claim.TenantID, AgentID: claim.AgentID, AggregateID: claim.AggregateID,
		BindingID: claim.BindingID, LeaseOwner: "other", FenceEpoch: second.ConfigFenceEpoch, TargetState: "suspended",
	}
	if rows, err := q.ReleaseAggregateConfigSwitching(ctx, release); err != nil || rows != 0 {
		t.Fatalf("release with stale owner = %d, %v", rows, err)
	}
	release.LeaseOwner = claim.LeaseOwner
	if rows, err := q.ReleaseAggregateConfigSwitching(ctx, release); err != nil || rows != 1 {
		t.Fatalf("release = %d, %v", rows, err)
	}
	if _, err := q.ClaimAggregateResumeLease(ctx, resume); err != nil {
		t.Fatal(err)
	}
	if _, err := q.ClaimAggregateConfigSwitching(ctx, claim); !errors.Is(err, pgx.ErrNoRows) {
		t.Fatalf("switch during resume = %v", err)
	}
}
