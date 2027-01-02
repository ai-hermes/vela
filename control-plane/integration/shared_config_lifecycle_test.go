//go:build integration

package integration

import (
	"context"
	"errors"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/actor"
	"github.com/ai-hermes/vela/control-plane/internal/ateapi"
	pb "github.com/ai-hermes/vela/control-plane/internal/ateapi/ateapipb"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/ai-hermes/vela/control-plane/internal/provision"
	"github.com/ai-hermes/vela/control-plane/internal/store"
)

func TestApplySharedConfigSwitch(t *testing.T) {
	env := newPhase2Env(t, 0)
	ctx, db := env.ctx, env.db
	conn := openPhase2Conn(t, env)
	defer conn.Close(ctx)
	_, err := db.UpdateTenantQuota(ctx, "integration", domain.TenantQuotaPatch{
		MaxConcurrent: domain.TenantQuotaOverridePatch{Set: true, Value: int64Ptr(30)},
	}, "test")
	mustTestErr(t, err)
	const version = domain.ConfigImageVolumeVersion
	profile := env.profiles["substrate"]
	profile.SubstrateVersion = version
	env.profiles["substrate"] = profile
	latestImage := "registry.example/vela/config@" + "sha256:" + strings.Repeat("a", 64)
	for _, mode := range []string{"busy", "busy-timeout", "snapshot-pending", "snapshot-fallback", "snapshot-input", "update-failed", "update-rejected", "update-unknown", "probe-mismatch"} {
		t.Run(mode, func(t *testing.T) {
			check := func(err error) {
				t.Helper()
				if err != nil {
					t.Fatal(err)
				}
			}
			reg := domain.Registration{Name: mode, ClusterID: "substrate", Atespace: "test", ActorName: mode,
				CredentialRef: "vela", ConfigSwitchOptIn: true}
			probe := configGateProber{stubProber{env.actorStub}, "verify", version}
			binding, err := probe.Probe(ctx, reg)
			check(err)
			registered, err := db.RegisterAgent(ctx, "integration", reg, binding)
			check(err)
			b := registered.Binding
			_, err = conn.Exec(ctx, `INSERT INTO vela.binding_config_gates (binding_id, mode, substrate_version, measured_at)
VALUES ($1, 'verify', $2, clock_timestamp())`, b.ID, version)
			check(err)
			activate := func(name string) domain.ConfigRevision {
				t.Helper()
				revision := createPinTestRevision(t, ctx, db, b.AgentID, name)
				_, err := db.ActivateConfigRevision(ctx, b.TenantID, b.AgentID, revision.RevisionID, "test", nil)
				check(err)
				return revision
			}
			old := activate("old-" + mode)
			_, err = conn.Exec(ctx, `UPDATE vela.actor_config_assignments SET status = 'ready',
  mounted_digests = ARRAY[$2::text], derived_template = 'old' WHERE binding_id = $1`, b.ID, old.Digest)
			check(err)
			request, _, err := db.CreateRequest(ctx, b.TenantID, b.AgentID, "old", "default", "work")
			check(err)
			dispatch, err := db.ClaimOptedInSharedDispatch(ctx, request, b, version, time.Minute)
			check(err)
			next := activate("next-" + mode)
			newRequest, _, err := db.CreateRequest(ctx, b.TenantID, b.AgentID, "new", "default", "work")
			check(err)
			var expired domain.Request
			if mode == "snapshot-pending" {
				expired, _, err = db.CreateRequest(ctx, b.TenantID, b.AgentID, "expired", "default", "work")
				check(err)
				_, err = conn.Exec(ctx, `UPDATE vela.agent_requests SET created_at = clock_timestamp() - interval '11 minutes'
WHERE id = $1`, expired.ID)
				check(err)
			}
			key := store.AssignmentKey{BindingID: b.ID, ActorUID: b.ActorUID}
			takeLease := func(owner string) store.AssignmentLease {
				t.Helper()
				a, err := db.ClaimActorConfigAssignment(ctx, key, owner, time.Minute)
				check(err)
				return store.AssignmentLease{AssignmentKey: key, Owner: owner, Epoch: a.FenceEpoch}
			}
			target := store.SharedConfigSwitchTarget{PreviousAtespace: b.Atespace, PreviousTemplate: "old",
				Mount: store.VerifiedConfigMount{Digests: []string{old.Digest, next.Digest}, TemplateName: "target",
					BaseTemplate: "base", BaseUID: "base-uid", BaseVersion: 1, ImageReference: latestImage}}
			lease, err := db.ClaimSharedConfigSwitch(ctx, b, takeLease("switch"), time.Minute, next.Digest, target, false)
			check(err)
			ate := &sharedLifecycleAte{current: ateapi.Actor{UID: b.ActorUID, State: "ACTOR_STATE_RUNNING",
				TemplateAtespace: b.Atespace, TemplateName: "old"}, image: latestImage, mode: mode}
			p := env.provisioner
			p.Ate, p.Prober = ate, probe
			if mode == "probe-mismatch" {
				p.Prober = configGateProber{stubProber{env.actorStub}, "echo", version}
			}
			apply := func() error { return p.ApplySharedConfigSwitch(ctx, db, lease) }
			if err := apply(); !errors.Is(err, domain.ErrAggregateStateChanged) || ate.reads != 0 {
				t.Fatalf("Actor contacted before claim drained: reads=%d err=%v", ate.reads, err)
			}
			if mode == "snapshot-pending" || mode == "snapshot-input" {
				if ok, err := db.UpdateClaimedDispatch(ctx, dispatch, 51); err != nil || !ok {
					t.Fatalf("admit old dispatch: %t, %v", ok, err)
				}
			} else if ok, err := db.ReleaseDispatchClaim(ctx, dispatch); err != nil || !ok {
				t.Fatalf("release dispatch: %t, %v", ok, err)
			}
			start := env.actorStub.prepareCount()
			busy := mode == "busy" || mode == "busy-timeout"
			if busy {
				env.actorStub.setPrepareStatus(http.StatusConflict)
				defer env.actorStub.setPrepareStatus(http.StatusOK)
			}
			if mode == "snapshot-fallback" {
				p.Prober = configGateProber{stubProber{env.actorStub}, "echo", version}
			}
			err = apply()
			if (err == nil) != (busy || mode == "snapshot-pending" || mode == "snapshot-input") {
				t.Fatalf("unexpected first result for %s: %v", mode, err)
			}
			a, err := db.EnsureActorConfigAssignment(ctx, key)
			check(err)
			if !slices.Equal(a.MountedDigests, []string{old.Digest}) ||
				env.actorStub.prepareCount() != start+1 {
				t.Fatalf("first attempt: mount=%v prepare calls=%d", a.MountedDigests, env.actorStub.prepareCount()-start)
			}
			if mode == "update-failed" || mode == "update-rejected" {
				wantStatus := store.AssignmentBlocked
				if mode == "update-failed" {
					wantStatus = store.AssignmentRetryWait
				}
				if a.Status != wantStatus || (a.RetryAt != nil) != (mode == "update-failed") || a.SwitchPhase != nil ||
					ate.resumes != 1 || ate.current.TemplateName != "old" {
					t.Fatalf("previous template recovery: assignment=%+v Actor=%+v", a, ate.current)
				}
				_, err := db.ClaimOptedInSharedDispatch(ctx, request, b, version, time.Minute)
				check(err)
				return
			}
			wantPhase := map[string]string{"busy": "draining", "busy-timeout": "draining", "snapshot-pending": "snapshot_wait",
				"snapshot-fallback": "snapshot_wait", "snapshot-input": "snapshot_wait",
				"update-unknown": "updating", "probe-mismatch": "updated"}[mode]
			if a.SwitchPhase == nil || *a.SwitchPhase != wantPhase {
				t.Fatalf("phase after first attempt: %+v, want %q", a, wantPhase)
			}
			if _, err := db.ClaimOptedInSharedDispatch(ctx, newRequest, b, version, time.Minute); !errors.Is(err, domain.ErrAggregateConfigSwitching) {
				t.Fatalf("new dispatch before target verification: %v", err)
			}
			switch mode {
			case "busy", "busy-timeout":
				if ate.suspends != 0 || ate.updates != 0 || a.BusyWindowSeconds != 1 ||
					a.SharedSwitchTarget.BusyUntil == nil || a.LeaseExpiresAt == nil ||
					!a.LeaseExpiresAt.Equal(*a.SharedSwitchTarget.BusyUntil) || a.LeaseOwner == nil || *a.LeaseOwner != lease.Owner ||
					a.LastError == nil || *a.LastError != "config switch: actor_busy" {
					t.Fatalf("busy result did not schedule recheck while keeping the fence: %+v", a)
				}
				reclaim := func() {
					t.Helper()
					leases, err := db.ClaimDrainedSharedConfigSwitches(ctx, "busy-recheck", time.Minute, 1)
					check(err)
					if len(leases) != 1 || leases[0].BindingID != b.ID || leases[0].Epoch <= lease.Epoch {
						t.Fatalf("reclaim scheduled busy switch: %+v", leases)
					}
					lease = leases[0]
				}
				_, err := conn.Exec(ctx, `UPDATE vela.actor_config_assignments SET lease_expires_at = clock_timestamp() WHERE binding_id = $1`, b.ID)
				check(err)
				stale := lease
				reclaim()
				if err := p.ApplySharedConfigSwitch(ctx, db, stale); !errors.Is(err, domain.ErrAggregateStateChanged) {
					t.Fatalf("superseded owner retried: %v", err)
				}
				taken, err := db.CurrentSharedConfigSwitch(ctx, lease, true)
				check(err)
				if !taken.SharedSwitchTarget.BusyUntil.Equal(*a.SharedSwitchTarget.BusyUntil) {
					t.Fatalf("takeover changed busy deadline: %+v", taken.SharedSwitchTarget)
				}
				if mode == "busy-timeout" {
					_, err = conn.Exec(ctx, `UPDATE vela.agent_requests SET created_at = clock_timestamp() - interval '11 minutes'
WHERE id IN ($1, $2)`, request.ID, newRequest.ID)
					check(err)
					_, err = conn.Exec(ctx, `UPDATE vela.actor_config_assignments
SET shared_switch_target = jsonb_set(shared_switch_target, '{busyUntil}', to_jsonb(clock_timestamp() - interval '1 second'))
WHERE binding_id = $1`, b.ID)
					check(err)
					p.Prober = configGateProber{stubProber{env.actorStub}, "echo", version}
					if err := apply(); !errors.Is(err, actor.ErrActorBusy) {
						t.Fatalf("unverified busy timeout returned %v", err)
					}
					checkBusy, err := db.CurrentSharedConfigSwitch(ctx, lease, true)
					check(err)
					if *checkBusy.SwitchPhase != "draining" || ate.suspends != 0 || ate.resumes != 0 {
						t.Fatalf("unverified Actor released fence or changed lifecycle: %+v", checkBusy)
					}
					p.Prober = probe
					if err := apply(); !errors.Is(err, actor.ErrActorBusy) {
						t.Fatalf("verified busy timeout returned %v", err)
					}
					failed, err := db.GetRequestByID(ctx, newRequest.ID)
					check(err)
					if failed.Status != "failed" || failed.DispatchAttempts != 0 || failed.LastError == nil ||
						*failed.LastError != "config revision unavailable" || !strings.Contains(string(failed.Result), `"config_revision_unavailable"`) {
						t.Fatalf("missing digest was not settled by Q12: %+v", failed)
					}
					a, err = db.EnsureActorConfigAssignment(ctx, key)
					check(err)
					if a.Status != store.AssignmentRetryWait || a.RetryAt == nil || a.SwitchPhase != nil ||
						a.BusyWindowSeconds != 1 || !slices.Equal(a.MountedDigests, []string{old.Digest}) ||
						ate.suspends != 0 || ate.resumes != 0 {
						t.Fatalf("verified busy timeout did not release fence into backoff: %+v", a)
					}
					oldClaim, err := db.ClaimOptedInSharedDispatch(ctx, request, b, version, time.Minute)
					check(err)
					if ok, err := db.ReleaseDispatchClaim(ctx, oldClaim); err != nil || !ok {
						t.Fatalf("release old dispatch after busy backoff: %t, %v", ok, err)
					}
					waiting, _, err := db.CreateRequest(ctx, b.TenantID, b.AgentID, "waiting", "default", "work")
					check(err)
					var created time.Time
					check(conn.QueryRow(ctx, `UPDATE vela.agent_requests
SET created_at = clock_timestamp() - interval '10 minutes' + interval '1.5 seconds'
WHERE id = $1 RETURNING created_at`, waiting.ID).Scan(&created))
					_, err = conn.Exec(ctx, `UPDATE vela.actor_config_assignments SET retry_at = clock_timestamp() WHERE binding_id = $1`, b.ID)
					check(err)
					plan := takeLease("busy-retry")
					check(db.SaveSharedConfigPlan(ctx, plan, domain.BindingConfigGate{}, next.Digest, target.Mount.Digests, store.AssignmentPending, ""))
					lease, err = db.ClaimSharedConfigSwitch(ctx, b, plan, time.Minute, next.Digest, target, false)
					check(err)
					check(apply())
					a, err = db.EnsureActorConfigAssignment(ctx, key)
					check(err)
					if a.BusyWindowSeconds != 2 || a.SharedSwitchTarget.BusyUntil == nil ||
						!a.SharedSwitchTarget.BusyUntil.Equal(created.Add(domain.ConfigWaitLimit)) {
						t.Fatalf("next busy window did not double and honor Q12: %+v", a)
					}
					return
				}
				env.actorStub.setPrepareStatus(http.StatusOK)
			case "snapshot-pending":
				if ate.updates != 0 || ate.resumes != 0 || ate.current.State != "ACTOR_STATE_SUSPENDED" {
					t.Fatalf("new digest demand mutated Actor before snapshot was durable: %+v", ate)
				}
				failed, err := db.GetRequestByID(ctx, expired.ID)
				check(err)
				if failed.Status != "failed" || failed.DispatchAttempts != 0 || failed.LastError == nil ||
					*failed.LastError != "config revision unavailable" {
					t.Fatalf("expired snapshot wait did not settle under Q12: %+v", failed)
				}
				_, err = conn.Exec(ctx, `UPDATE vela.actor_config_assignments SET lease_expires_at = clock_timestamp() WHERE binding_id = $1`, b.ID)
				check(err)
				lease = takeLease("snapshot-recheck")
			case "snapshot-input":
				if ate.updates != 0 || ate.resumes != 0 {
					t.Fatalf("Actor changed without compatible wake demand: %+v", ate)
				}
				oldSubmission, err := db.GetRequestByID(ctx, request.ID)
				check(err)
				runtime := &inputTestRuntime{}
				server := newInputTestServer(t, db, runtime, env.logger)
				insertSubmissionWait(t, ctx, conn, oldSubmission, "pending", "tool_approval", `{}`, time.Now().Add(time.Hour))
				status, raw := doInputHTTP(t, server.URL, oldSubmission.ID, testAPIToken, map[string]any{
					"idempotencyKey": "wake-old", "target": "pending", "kind": "approve", "payload": map[string]any{},
				}, nil)
				if status != http.StatusAccepted || decodeInputResponse(t, raw).Accepted || len(runtime.calls()) != 0 {
					t.Fatalf("targeted input bypassed snapshot fence: %d %s", status, raw)
				}
				check(apply())
				a, err = db.EnsureActorConfigAssignment(ctx, key)
				check(err)
				if a.SwitchPhase != nil || a.Status != store.AssignmentRetryWait || a.RetryAt == nil ||
					!slices.Equal(a.MountedDigests, []string{old.Digest}) || ate.resumes != 1 ||
					ate.updates != 0 || ate.current.TemplateName != "old" {
					t.Fatalf("pending input did not resume the old template and schedule retry: %+v Actor=%+v", a, ate)
				}
				return
			case "snapshot-fallback":
				if ate.updates != 0 || ate.resumes != 1 || ate.current.TemplateName != "old" {
					t.Fatalf("did not resume old template while awaiting verification: %+v", ate)
				}
				p.Prober = probe
				check(apply())
				a, err = db.EnsureActorConfigAssignment(ctx, key)
				check(err)
				if a.SwitchPhase != nil || a.Status != store.AssignmentRetryWait || a.RetryAt == nil ||
					!slices.Equal(a.MountedDigests, []string{old.Digest}) || ate.resumes != 1 {
					t.Fatalf("snapshot fallback did not preserve old mount and schedule retry: %+v", a)
				}
				_, err = db.ClaimOptedInSharedDispatch(ctx, request, b, version, time.Minute)
				check(err)
				if _, err := db.ClaimOptedInSharedDispatch(ctx, newRequest, b, version, time.Minute); !errors.Is(err, store.ErrDispatchConfigNotMounted) {
					t.Fatalf("new digest dispatch after fallback: %v", err)
				}
				return
			case "update-unknown":
				_, err = conn.Exec(ctx, `UPDATE vela.actor_config_assignments SET lease_expires_at = clock_timestamp() WHERE binding_id = $1`, b.ID)
				check(err)
				stale := lease
				lease = takeLease("takeover")
				if err := p.ApplySharedConfigSwitch(ctx, db, stale); !errors.Is(err, domain.ErrAggregateStateChanged) {
					t.Fatalf("stale lease continued switching: %v", err)
				}
			}
			ate.mode, p.Prober = "", probe
			check(apply())
			a, err = db.EnsureActorConfigAssignment(ctx, key)
			check(err)
			if a.Status != store.AssignmentReady || a.SwitchPhase != nil || a.BusyWindowSeconds != 0 || a.LastError != nil || len(a.MountedDigests) != 2 ||
				!slices.Contains(a.MountedDigests, old.Digest) || !slices.Contains(a.MountedDigests, next.Digest) ||
				ate.updates != 1 || ate.resumes != 1 || ate.current.TemplateName != "target" {
				t.Fatalf("switch not verified or replay repeated a mutation: assignment=%+v Actor=%+v updates=%d resumes=%d",
					a, ate.current, ate.updates, ate.resumes)
			}
			_, err = db.ClaimOptedInSharedDispatch(ctx, newRequest, b, version, time.Minute)
			check(err)
			assertConfigPin(t, ctx, db, newRequest.ID, next)
		})
	}
}

type sharedLifecycleAte struct {
	provision.AteAPI
	provision.TemplateAPI
	current                           ateapi.Actor
	image, mode                       string
	reads, suspends, updates, resumes int
}

func (p configGateProber) ProbeConfigWithoutWake(ctx context.Context, binding domain.Binding, adapter string) (domain.BindingConfigGate, error) {
	probed, err := p.Probe(ctx, domain.Registration{ClusterID: binding.ClusterID, Atespace: binding.Atespace,
		ActorName: binding.ActorName, CredentialRef: binding.CredentialRef, HarnessAdapter: adapter})
	if err == nil && (binding.ActorUID != probed.ActorUID || binding.HarnessID != probed.HarnessID) {
		err = actor.ErrPinnedIdentityMismatch
	}
	return probed.ConfigGate, err
}

func (a *sharedLifecycleAte) ImageVolumeSwapEnabled() bool { return true }

func (a *sharedLifecycleAte) GetActor(context.Context, string, string) (ateapi.Actor, error) {
	a.reads++
	if a.mode == "update-unknown" && a.updates != 0 {
		return ateapi.Actor{}, errors.New("Actor lookup timed out")
	}
	return a.current, nil
}

func (a *sharedLifecycleAte) GetActorTemplate(_ context.Context, space, name string) (*pb.ActorTemplate, error) {
	return &pb.ActorTemplate{
		Metadata: &pb.ResourceMetadata{Atespace: space, Name: name},
		Containers: []*pb.Container{{Name: "runtime", VolumeMounts: []*pb.VolumeMount{
			{Name: ateapi.ConfigVolumeName, MountPath: "/run/vela/config"},
		}}},
		Volumes: []*pb.Volume{{Name: ateapi.ConfigVolumeName, Image: &pb.ImageVolumeSource{Reference: a.image}}},
	}, nil
}

func (a *sharedLifecycleAte) SuspendActorForConfigSwitch(ctx context.Context, _, _, _ string,
	check func(context.Context) error) (*pb.Actor, *pb.Snapshot, error) {
	if err := check(ctx); err != nil {
		return nil, nil, err
	}
	if a.current.State == "ACTOR_STATE_RUNNING" {
		a.suspends++
		a.current.State = "ACTOR_STATE_SUSPENDED"
	}
	if a.mode == "snapshot-pending" || a.mode == "snapshot-fallback" || a.mode == "snapshot-input" {
		return nil, nil, context.DeadlineExceeded
	}
	return &pb.Actor{ActorTemplate: &pb.ObjectRef{Atespace: a.current.TemplateAtespace, Name: a.current.TemplateName}}, nil, nil
}

func (a *sharedLifecycleAte) UpdateActorConfigImage(ctx context.Context, _, _, _, template string,
	check func(context.Context) error) (ateapi.Actor, error) {
	if err := check(ctx); err != nil {
		return ateapi.Actor{}, err
	}
	a.updates++
	if a.mode == "update-rejected" {
		return ateapi.Actor{}, ateapi.ErrConfigUpdateRejected
	}
	if a.mode == "update-failed" {
		return ateapi.Actor{}, errors.New("volume update failed before applying")
	}
	a.current.TemplateName = template
	if a.mode == "update-unknown" {
		return ateapi.Actor{}, errors.New("volume update response lost")
	}
	return a.current, nil
}

func (a *sharedLifecycleAte) ResumeActor(context.Context, string, string) (ateapi.Actor, bool, error) {
	a.resumes++
	a.current.State = "ACTOR_STATE_RUNNING"
	return a.current, true, nil
}
