//go:build integration

package integration

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/actor"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/ai-hermes/vela/control-plane/internal/store"
	"github.com/ai-hermes/vela/control-plane/internal/stream"
	"github.com/ai-hermes/vela/control-plane/internal/worker"
	"github.com/jackc/pgx/v5"
)

type singleDispatch struct {
	oneMessageDispatchStream
	stop context.CancelFunc
}

func (s *singleDispatch) Read(ctx context.Context, wait time.Duration, limit int64) ([]stream.Message, error) {
	if s.sent {
		s.stop()
		return nil, nil
	}
	return s.oneMessageDispatchStream.Read(ctx, wait, limit)
}

type interruptedAdmission struct {
	*store.Store
	interrupted bool
}

func (s *interruptedAdmission) UpdateClaimedDispatch(ctx context.Context, c store.DispatchClaim, id int64) (bool, error) {
	if id > 0 {
		s.interrupted = true
		return false, context.Canceled
	}
	return s.Store.UpdateClaimedDispatch(ctx, c, id)
}

type deadlineActor struct {
	actor.Runtime
	env      *phase2Env
	request  domain.Request
	inputs   []actor.SubmitRequest
	ids      []int64
	lost     bool
	canceled bool
	fenced   bool
}

func (a *deadlineActor) ReadyWithoutWake(ctx context.Context) error {
	return a.Runtime.(interface{ ReadyWithoutWake(context.Context) error }).ReadyWithoutWake(ctx)
}
func (a *deadlineActor) Submit(ctx context.Context, in actor.SubmitRequest) (actor.Submission, error) {
	a.inputs = append(a.inputs, in)
	sub, err := a.Runtime.Submit(ctx, in)
	if err == nil {
		a.ids = append(a.ids, sub.SubmissionID)
	}
	if a.lost && len(a.inputs) == 1 {
		return actor.Submission{}, context.DeadlineExceeded
	}
	return sub, err
}
func (a *deadlineActor) Cancel(ctx context.Context, id int64, reason string) (actor.CancelResult, error) {
	r, err := a.env.db.GetRequestByID(ctx, a.request.ID)
	if err != nil || r.Status != "admitted" || r.ActorSubmissionID == nil || *r.ActorSubmissionID != id || reason != "deadline_exceeded" {
		return actor.CancelResult{}, errors.New("cancel before pinned admission")
	}
	if a.lost && !a.fenced {
		a.fenced = true
		return actor.CancelResult{}, domain.ErrAggregateConfigSwitching
	}
	a.canceled = true
	return actor.CancelResult{State: "aborted"}, nil
}
func (a *deadlineActor) Query(context.Context, int64) (json.RawMessage, string, error) {
	return nil, "", context.DeadlineExceeded
}

func TestDeadlineDispatch(t *testing.T) {
	for _, policy := range []string{"shared", "dedicated"} {
		for _, scenario := range []string{"intent-first", "lost-response", "write-back", "legacy"} {
			t.Run(policy+"/"+scenario, func(t *testing.T) {
				env := newPhase2Env(t, 0)
				ctx := env.ctx
				must := func(err error) {
					t.Helper()
					if err != nil {
						t.Fatal(err)
					}
				}
				agent := registerAgentWithPolicy(t, env.server.URL, "integration", "deadline-dispatch", policy)
				rev, err := env.db.CreateConfigRevision(ctx, "integration", agent.Agent.ID, "deadline-pin", []byte(`{}`), "test", false)
				must(err)
				_, err = env.db.ActivateConfigRevision(ctx, "integration", agent.Agent.ID, rev.RevisionID, "test", nil)
				must(err)
				req, _ := dispatchClaimRequest(t, env, agent, "deadline-"+scenario)
				env.exec(t, "INSERT INTO vela.request_config_pins (request_id,config_revision_id) VALUES ($1,$2)", req.ID, rev.ID)
				pin, err := env.db.GetRequestConfigPin(ctx, req.ID)
				must(err)
				if pin == nil {
					t.Fatal("missing config pin")
				}
				runtime, err := env.resolver.Resolve(ctx, req)
				must(err)
				a := &deadlineActor{Runtime: runtime, env: env, request: req, lost: scenario == "lost-response"}
				resolver := fixedResolver{a}
				c := &worker.Canceler{Store: env.db, Resolver: resolver, Logger: env.logger}
				db := &interruptedAdmission{Store: env.db}
				dispatch := func() {
					work, stop := context.WithCancel(ctx)
					defer stop()
					s := &singleDispatch{stop: stop}
					s.message = stream.Message{ID: "1-0", Values: map[string]any{"aggregate_id": req.ID.String()}}
					d := worker.Dispatcher{Store: db, Resolver: resolver, Stream: s, Logger: env.logger, Canceler: c}
					must(d.Run(work))
				}
				if scenario != "intent-first" && scenario != "legacy" {
					dispatch()
				}
				if db.interrupted != (scenario == "write-back") {
					t.Fatal("wrong admission interruption")
				}
				env.exec(t, `UPDATE vela.agent_requests SET cancel_requested_at=clock_timestamp(),cancel_reason='deadline_exceeded' WHERE id=$1`, req.ID)
				if scenario == "legacy" {
					if policy == "dedicated" {
						env.exec(t, "UPDATE vela.agent_requests SET dedicated_dispatch_started=true WHERE id=$1", req.ID)
					}
					sql, err := os.ReadFile("../maintenance/dispatch_claim_cutover.sql")
					must(err)
					env.exec(t, string(sql))
				}
				dispatch() // redelivery with intent can be ACKed
				rows, err := env.db.SettleQueuedCancellations(ctx, 10)
				must(err)
				if scenario == "intent-first" {
					if len(a.inputs) != 0 || len(rows) != 1 {
						t.Fatalf("submitted %d, settled %d", len(a.inputs), len(rows))
					}
					return
				}
				if len(rows) != 0 {
					t.Fatal("settled uncertain delivery")
				}
				replay := func() {
					env.exec(t, `UPDATE vela.dispatch_claims SET expires_at=clock_timestamp() WHERE request_id=$1`, req.ID)
					work, stop := context.WithCancel(ctx)
					defer stop()
					r := worker.Reconciler{Store: env.db, Resolver: resolver, Logger: env.logger, Canceler: c, Interval: time.Hour}
					done := make(chan struct{})
					go func() { defer close(done); _ = r.Run(work) }()
					eventually(t, 3*time.Second, func() bool {
						row, err := env.db.GetRequestByID(ctx, req.ID)
						if scenario == "lost-response" {
							return err == nil && row.CancelNextAttemptAt != nil && time.Until(*row.CancelNextAttemptAt) < 5*time.Second
						}
						return err == nil && row.CancelAcceptedAt != nil
					})
					stop()
					<-done
				}
				replay()
				if scenario == "lost-response" {
					deferred, err := env.db.GetRequestByID(ctx, req.ID)
					must(err)
					if !a.fenced || deferred.CancelAttempts != 0 || deferred.CancelAcceptedAt != nil || !deferred.CancelNextAttemptAt.After(time.Now()) {
						t.Fatalf("fence backoff: %+v", deferred)
					}
					env.exec(t, "UPDATE vela.agent_requests SET cancel_next_attempt_at=clock_timestamp() WHERE id=$1", req.ID)
					must(c.Once(ctx))
				}
				row, err := env.db.GetRequestByID(ctx, req.ID)
				must(err)
				after, err := env.db.GetRequestConfigPin(ctx, req.ID)
				must(err)
				if row.CancelAcceptedAt == nil || !a.canceled || row.Status != "admitted" || row.CancelAttempts != 0 || !reflect.DeepEqual(pin, after) || !reflect.DeepEqual(req.BudgetDeadlineAt, row.BudgetDeadlineAt) {
					t.Fatalf("after replay: %+v", row)
				}
				want := 2
				if scenario == "legacy" {
					want = 1
				}
				if len(a.ids) != want || a.ids[0] != a.ids[want-1] || !reflect.DeepEqual(a.inputs[0], a.inputs[want-1]) || !reflect.DeepEqual(a.inputs[0].Config, pin) || a.inputs[0].RequestID != req.RequestID {
					t.Fatalf("replay %+v ids %v", a.inputs, a.ids)
				}
			})
		}
	}
}

func TestLegacyDispatchCutoverRejectsUnverifiedRoute(t *testing.T) {
	env := newPhase2Env(t, 0)
	agent := registerAgentWithPolicy(t, env.server.URL, "integration", "legacy-route", "dedicated")
	req, binding := dispatchClaimRequest(t, env, agent, "unknown")
	sql, err := os.ReadFile("../maintenance/dispatch_claim_cutover.sql")
	if err != nil {
		t.Fatal(err)
	}
	env.exec(t, "UPDATE vela.agent_requests SET dedicated_dispatch_started=true WHERE id=$1", req.ID)
	conn, err := pgx.Connect(env.ctx, testDatabaseURL)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(env.ctx)
	env.exec(t, "DELETE FROM vela.aggregate_bindings WHERE active_binding_id=$1", binding.ID)
	if _, err = conn.Exec(env.ctx, string(sql)); err == nil || !strings.Contains(err.Error(), req.ID.String()) {
		t.Fatalf("expected route alert for %s, got %v", req.ID, err)
	}
	var held bool
	err = conn.QueryRow(env.ctx, `SELECT status='queued' AND dedicated_dispatch_started
 AND NOT EXISTS (SELECT FROM vela.dispatch_claims WHERE request_id=$1)
 FROM vela.agent_requests WHERE id=$1`, req.ID).Scan(&held)
	if err != nil || !held {
		t.Fatalf("unverified request changed: %v, %v", held, err)
	}
}

func TestCutoverLeavesUnstartedSuspendedDedicatedRequestCancelable(t *testing.T) {
	env := newPhase2Env(t, 0)
	agent := env.registerDedicated(t, "cutover-suspended")
	req, binding := dispatchClaimRequest(t, env, agent, "never-sent")
	env.exec(t, "UPDATE vela.aggregate_bindings SET state='suspended', suspended_at=clock_timestamp() WHERE active_binding_id=$1", binding.ID)
	sql, err := os.ReadFile("../maintenance/dispatch_claim_cutover.sql")
	if err != nil {
		t.Fatal(err)
	}
	env.exec(t, string(sql))
	env.exec(t, "UPDATE vela.agent_requests SET cancel_requested_at=clock_timestamp(), cancel_reason='deadline_exceeded' WHERE id=$1", req.ID)
	rows, err := env.db.SettleQueuedCancellations(env.ctx, 1)
	if err != nil || len(rows) != 1 || rows[0].ID != req.ID {
		t.Fatalf("expected local settlement without wake, got %+v, %v", rows, err)
	}
}
