package provision

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/actor"
	"github.com/ai-hermes/vela/control-plane/internal/ateapi"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

type claimCall struct {
	aggregateID, desired, owner string
	lease                       time.Duration
	maxAggregates               int
}

type failCall struct {
	aggregateID, owner, message string
	retryBase, retryMax         time.Duration
}

type resumeFailCall struct {
	aggregateID, owner, message string
}

func TestWaitForClaimReusesConfigSwitchingBinding(t *testing.T) {
	bindingID := uuid.New()
	store := &fakeStore{records: []domain.AggregateBindingRecord{{
		State: "config_switching", ActiveBindingID: &bindingID,
	}}}
	p := &Provisioner{Store: store}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	claim, err := p.waitForClaim(ctx, "tenant", uuid.New(), "default", "actor", "owner", time.Minute, time.Second)
	if err != nil || claim.Outcome != domain.AggregateClaimReuse || claim.BindingID != bindingID || store.getCalls != 1 {
		t.Fatalf("wait for switching binding = %+v, %v (reads=%d)", claim, err, store.getCalls)
	}
}

type fakeStore struct {
	agent           domain.Agent
	agentErr        error
	agentBinding    domain.Binding
	agentBindingErr error

	claims    []domain.AggregateClaim
	claimErr  error
	claimLogs []claimCall

	records          []domain.AggregateBindingRecord
	getErr           error
	getCalls         int
	committed        *domain.Binding
	commitHash       string
	commitErr        error
	failLogs         []failCall
	failErr          error
	bindings         map[uuid.UUID]domain.Binding
	resumed          []uuid.UUID
	resumeErr        error
	checkResumeLease func() error
	checkLease       func() error
	failResumeLogs   []resumeFailCall

	inFlight        bool
	inFlightErr     error
	retiredID       uuid.UUID
	retireErr       error
	resetGeneration int
	resetName       string
	resetErr        error
	view            domain.AggregateBinding
	viewErr         error
	suspendCalls    int
	suspendErr      error
	suspendRows     *int64
}

func (s *fakeStore) GetAgent(context.Context, string, uuid.UUID) (domain.Agent, error) {
	return s.agent, s.agentErr
}

func (s *fakeStore) GetAgentBinding(context.Context, string, uuid.UUID) (domain.Binding, error) {
	return s.agentBinding, s.agentBindingErr
}

func (s *fakeStore) ClaimAggregateBinding(_ context.Context, _ string, _ uuid.UUID, aggregateID, desired, owner string, lease time.Duration, maxAggregates int) (domain.AggregateClaim, error) {
	s.claimLogs = append(s.claimLogs, claimCall{aggregateID: aggregateID, desired: desired, owner: owner, lease: lease, maxAggregates: maxAggregates})
	if s.claimErr != nil {
		return domain.AggregateClaim{}, s.claimErr
	}
	if len(s.claims) == 0 {
		return domain.AggregateClaim{Outcome: domain.AggregateClaimWait}, nil
	}
	claim := s.claims[0]
	if len(s.claims) > 1 {
		s.claims = s.claims[1:]
	}
	return claim, nil
}

func (s *fakeStore) GetAggregateBinding(context.Context, string, uuid.UUID, string) (domain.AggregateBindingRecord, error) {
	index := s.getCalls
	s.getCalls++
	if s.getErr != nil {
		return domain.AggregateBindingRecord{}, s.getErr
	}
	if len(s.records) == 0 {
		return domain.AggregateBindingRecord{}, pgx.ErrNoRows
	}
	if index >= len(s.records) {
		index = len(s.records) - 1
	}
	return s.records[index], nil
}

func (s *fakeStore) GetBinding(_ context.Context, id uuid.UUID) (domain.Binding, error) {
	if binding, ok := s.bindings[id]; ok {
		return binding, nil
	}
	return domain.Binding{}, errors.New("binding not found")
}

func (s *fakeStore) ReadAggregateLease(context.Context, domain.AggregateLease) (int64, error) {
	return 0, nil
}
func (s *fakeStore) CheckAggregateLease(context.Context, domain.AggregateLease) error {
	if s.checkLease != nil {
		return s.checkLease()
	}
	return nil
}

func (s *fakeStore) CommitAggregateBinding(_ context.Context, binding domain.Binding, _ domain.AggregateLease, egressHash string) (uuid.UUID, error) {
	if s.commitErr != nil {
		return uuid.Nil, s.commitErr
	}
	copyBinding := binding
	s.committed = &copyBinding
	s.commitHash = egressHash
	return binding.ID, nil
}

func (s *fakeStore) CheckAggregateResumeLease(context.Context, string, uuid.UUID, string, string, uuid.UUID, int64) error {
	if s.checkResumeLease != nil {
		return s.checkResumeLease()
	}
	return nil
}

func (s *fakeStore) ObserveConfigGateUnderLease(context.Context, domain.Binding, domain.BindingConfigGate, domain.AggregateLease) error {
	return nil
}

func (s *fakeStore) CommitAggregateResume(_ context.Context, _ string, _ uuid.UUID, _ string, _ string, bindingID uuid.UUID, _ int64) error {
	if s.resumeErr != nil {
		return s.resumeErr
	}
	s.resumed = append(s.resumed, bindingID)
	return nil
}

func (s *fakeStore) FailAggregateBinding(_ context.Context, l domain.AggregateLease, message string, retryBase, retryMax time.Duration) error {
	s.failLogs = append(s.failLogs, failCall{aggregateID: l.AggregateID, owner: l.Owner, message: message, retryBase: retryBase, retryMax: retryMax})
	return s.failErr
}

func (s *fakeStore) FailAggregateResume(_ context.Context, _ string, _ uuid.UUID, aggregateID, owner string, _ uuid.UUID, _ int64, message string) error {
	s.failResumeLogs = append(s.failResumeLogs, resumeFailCall{aggregateID: aggregateID, owner: owner, message: message})
	return s.failErr
}

func (s *fakeStore) GetAggregateBindingView(context.Context, string, uuid.UUID, string) (domain.AggregateBinding, error) {
	return s.view, s.viewErr
}

func (s *fakeStore) AggregateHasInFlight(context.Context, string, uuid.UUID, string) (bool, error) {
	return s.inFlight, s.inFlightErr
}

func (s *fakeStore) RetireAggregateBinding(_ context.Context, _ string, _ uuid.UUID, aggregateID string) (domain.AggregateBindingRecord, error) {
	if s.retireErr != nil {
		return domain.AggregateBindingRecord{}, s.retireErr
	}
	s.retiredID = uuid.New()
	return domain.AggregateBindingRecord{AggregateID: aggregateID, State: "retired", Generation: 1}, nil
}

func (s *fakeStore) SuspendAggregateBinding(_ context.Context, _ string, _ uuid.UUID, _ string, _ uuid.UUID) (int64, error) {
	s.suspendCalls++
	if s.suspendErr != nil {
		return 0, s.suspendErr
	}
	if s.suspendRows != nil {
		return *s.suspendRows, nil
	}
	return 1, nil
}

func (s *fakeStore) ClaimAggregateSuspending(context.Context, string, uuid.UUID, string, uuid.UUID, string, time.Duration, *time.Time) (bool, error) {
	s.suspendCalls++
	if s.suspendErr != nil {
		return false, s.suspendErr
	}
	return true, nil
}

func (s *fakeStore) RestoreAggregateSuspending(context.Context, domain.AggregateLease) (bool, error) {
	return true, nil
}

func (s *fakeStore) CommitAggregateSuspending(context.Context, domain.AggregateLease) (int64, error) {
	if s.suspendRows != nil {
		return *s.suspendRows, nil
	}
	return 1, nil
}

func (s *fakeStore) ReclaimExpiredSuspending(context.Context) (int, error) {
	return 0, nil
}

func (s *fakeStore) CancelAggregateRequests(context.Context, string, uuid.UUID, string, string) (int64, error) {
	return 0, nil
}

func (s *fakeStore) ResetAggregateBinding(_ context.Context, _ string, _ uuid.UUID, aggregateID string) (domain.AggregateBindingRecord, error) {
	if s.resetErr != nil {
		return domain.AggregateBindingRecord{}, s.resetErr
	}
	if s.resetGeneration == 0 {
		s.resetGeneration = 2
	}
	if s.resetName == "" {
		s.resetName = domain.DedicatedActorNameForGeneration("substrate", "space", "acme", uuid.MustParse("00000000-0000-4000-8000-000000000001"), aggregateID, s.resetGeneration)
	}
	return domain.AggregateBindingRecord{AggregateID: aggregateID, State: "retired", Generation: s.resetGeneration, DesiredActorName: s.resetName}, nil
}

type fakeAte struct {
	calls      []string
	createUID  string
	createErr  error
	egressErr  error
	resumeUID  string
	resumeErr  error
	resumed    bool
	egressSeen []actor.EgressRule

	suspendErr        error
	suspendUID        string
	suspendCalls      int
	updateEgressRules []actor.EgressRule
	updateEgressErr   error
	updateEgressCalls int

	getActorActor ateapi.Actor
	getActorErr   error
	deleteErr     error
	deleteCalls   int
	deleted       []string
}

func (a *fakeAte) GetActor(_ context.Context, atespace, name string) (ateapi.Actor, error) {
	a.calls = append(a.calls, "get:"+atespace+"/"+name)
	if a.getActorErr != nil {
		return ateapi.Actor{}, a.getActorErr
	}
	if a.getActorActor.UID != "" || a.getActorActor.Name != "" {
		return a.getActorActor, nil
	}
	uid := a.createUID
	if uid == "" {
		uid = "uid-1"
	}
	return ateapi.Actor{Atespace: atespace, Name: name, UID: uid, State: "ACTOR_STATE_RUNNING"}, nil
}

func (a *fakeAte) DeleteActorWithUID(ctx context.Context, atespace, name, _ string) error {
	return a.DeleteActor(ctx, atespace, name)
}

func (a *fakeAte) DeleteActor(_ context.Context, atespace, name string) error {
	a.calls = append(a.calls, "delete:"+atespace+"/"+name)
	a.deleteCalls++
	a.deleted = append(a.deleted, atespace+"/"+name)
	return a.deleteErr
}

func (a *fakeAte) CreateActor(_ context.Context, atespace, name, template string) (ateapi.Actor, error) {
	a.calls = append(a.calls, "create:"+atespace+"/"+name+":"+template)
	if a.createErr != nil {
		return ateapi.Actor{}, a.createErr
	}
	uid := a.createUID
	if uid == "" {
		uid = "uid-1"
	}
	return ateapi.Actor{Atespace: atespace, Name: name, UID: uid, State: "ACTOR_STATE_SUSPENDED"}, nil
}

func (a *fakeAte) CreateActorEgressPolicy(_ context.Context, atespace, actorName string, rules []actor.EgressRule) error {
	a.calls = append(a.calls, "egress:"+atespace+"/"+actorName)
	a.egressSeen = rules
	return a.egressErr
}

func (a *fakeAte) GetActorEgressPolicy(_ context.Context, atespace, actorName string) (ateapi.EgressPolicy, error) {
	return ateapi.EgressPolicy{Atespace: atespace, Name: "default", UID: "uid-policy", Version: 1}, nil
}

func (a *fakeAte) UpdateActorEgressPolicy(_ context.Context, atespace, actorName string, rules []actor.EgressRule) error {
	a.calls = append(a.calls, "update-egress:"+atespace+"/"+actorName)
	a.updateEgressCalls++
	a.updateEgressRules = rules
	return a.updateEgressErr
}

func (a *fakeAte) SuspendActor(_ context.Context, atespace, name string) (ateapi.Actor, error) {
	a.calls = append(a.calls, "suspend:"+atespace+"/"+name)
	a.suspendCalls++
	if a.suspendErr != nil {
		return ateapi.Actor{}, a.suspendErr
	}
	uid := a.suspendUID
	if uid == "" {
		uid = a.createUID
		if uid == "" {
			uid = "uid-1"
		}
	}
	return ateapi.Actor{Atespace: atespace, Name: name, UID: uid, State: "ACTOR_STATE_SUSPENDED"}, nil
}

func (a *fakeAte) ResumeActor(_ context.Context, atespace, name string) (ateapi.Actor, bool, error) {
	a.calls = append(a.calls, "resume:"+atespace+"/"+name)
	if a.resumeErr != nil {
		return ateapi.Actor{}, false, a.resumeErr
	}
	uid := a.resumeUID
	if uid == "" {
		uid = a.createUID
		if uid == "" {
			uid = "uid-1"
		}
	}
	return ateapi.Actor{Atespace: atespace, Name: name, UID: uid, State: "ACTOR_STATE_RUNNING"}, a.resumed, nil
}

type fakeProber struct {
	input   domain.Registration
	calls   int
	binding domain.Binding
	err     error
}

func (p *fakeProber) Probe(_ context.Context, input domain.Registration) (domain.Binding, error) {
	p.calls++
	p.input = input
	if p.err != nil {
		return domain.Binding{}, p.err
	}
	return p.binding, nil
}

func testProfile() actor.Profile {
	return actor.Profile{
		ActorTemplate: "runtime-template",
		EgressRules: []actor.EgressRule{{
			TlsPassthrough: &actor.TlsPassthroughRule{
				Hostnames: []string{"pg.example.svc"},
				Ports:     actor.EgressPorts{Numbers: []int32{5432}},
			},
		}},
	}
}

func testProvisioner(store Store, ate AteAPI, prober Prober) *Provisioner {
	return &Provisioner{
		Store: store, Ate: ate, Prober: prober,
		Profiles: map[string]actor.Profile{"substrate": testProfile()},
		Logger:   slog.New(slog.NewTextHandler(io.Discard, nil)),
		Lease:    time.Minute, WaitPoll: time.Millisecond,
	}
}

func TestEnsureAggregateBindingSuccess(t *testing.T) {
	tenantID := "acme"
	agentID := uuid.MustParse("00000000-0000-4000-8000-000000000001")
	store := &fakeStore{
		agentBinding: domain.Binding{ClusterID: "substrate", Atespace: "space", ActorName: "agent-actor", ActorUID: "agent-uid", HarnessID: "agent-harness", CredentialRef: "vela"},
		claims:       []domain.AggregateClaim{{Outcome: domain.AggregateClaimClaimed}},
	}
	ate := &fakeAte{createUID: "uid-1", resumed: true}
	expectedName := domain.DedicatedActorName("substrate", "space", tenantID, agentID, "default")
	prober := &fakeProber{binding: domain.Binding{ActorUID: "uid-1", HarnessID: "test:space/" + expectedName}}
	provisioner := testProvisioner(store, ate, prober)
	bindingID, err := provisioner.EnsureAggregateBinding(context.Background(), tenantID, agentID, "default")
	if err != nil {
		t.Fatal(err)
	}
	if bindingID == uuid.Nil || store.committed == nil || store.committed.ID != bindingID {
		t.Fatalf("binding not committed: id=%s committed=%+v", bindingID, store.committed)
	}
	if store.committed.ActorName != expectedName || store.committed.ActorUID != "uid-1" ||
		store.committed.HarnessID != "test:space/"+expectedName ||
		store.committed.AggregateID != "default" ||
		store.committed.ClusterID != "substrate" || store.committed.Atespace != "space" ||
		store.committed.CredentialRef != "vela" {
		t.Fatalf("unexpected committed binding: %+v", store.committed)
	}
	wantCalls := []string{
		"create:space/" + expectedName + ":runtime-template",
		"egress:space/" + expectedName,
		"resume:space/" + expectedName,
	}
	if strings.Join(ate.calls, "|") != strings.Join(wantCalls, "|") {
		t.Fatalf("RPC order = %v, want %v", ate.calls, wantCalls)
	}
	if prober.calls != 1 || prober.input.ActorName != expectedName || prober.input.Atespace != "space" ||
		prober.input.ClusterID != "substrate" || prober.input.CredentialRef != "vela" {
		t.Fatalf("unexpected probe input: %+v", prober.input)
	}
	if len(store.failLogs) != 0 {
		t.Fatalf("unexpected failure marks: %+v", store.failLogs)
	}
	wantHash, _ := EgressTemplateHash(testProfile().EgressRules)
	if store.commitHash != wantHash || store.commitHash == "" {
		t.Fatalf("committed egress hash = %q, want %q", store.commitHash, wantHash)
	}
}

func TestProvisionStopsBeforeNextRPCWhenLeaseIsLost(t *testing.T) {
	ate := &fakeAte{createUID: "uid"}
	store := &fakeStore{
		agentBinding: domain.Binding{ClusterID: "substrate", Atespace: "space", CredentialRef: "vela"},
		claims:       []domain.AggregateClaim{{Outcome: domain.AggregateClaimClaimed}},
		checkLease: func() error {
			if len(ate.calls) != 0 {
				return domain.ErrAggregateStateChanged
			}
			return nil
		},
	}
	p := testProvisioner(store, ate, &fakeProber{})
	_, err := p.EnsureAggregateBinding(context.Background(), "acme", uuid.New(), "default")
	if !errors.Is(err, domain.ErrAggregateStateChanged) || len(ate.calls) != 1 || store.committed != nil {
		t.Fatalf("after provisioning lease loss: error=%v RPCs=%v committed=%v", err, ate.calls, store.committed)
	}
}

func TestEnsureAggregateBindingProbeUIDMismatchFailsClosed(t *testing.T) {
	store := &fakeStore{
		agentBinding: domain.Binding{ClusterID: "substrate", Atespace: "space", CredentialRef: "vela"},
		claims:       []domain.AggregateClaim{{Outcome: domain.AggregateClaimClaimed}},
	}
	ate := &fakeAte{createUID: "uid-1"}
	prober := &fakeProber{binding: domain.Binding{ActorUID: "uid-other", HarnessID: "h"}}
	provisioner := testProvisioner(store, ate, prober)
	if _, err := provisioner.EnsureAggregateBinding(context.Background(), "acme", uuid.New(), "default"); !errors.Is(err, ErrProvisionFailed) {
		t.Fatalf("error = %v, want ErrProvisionFailed", err)
	}
	if store.committed != nil {
		t.Fatal("mismatched probe committed an active binding")
	}
	if len(store.failLogs) != 1 || store.failLogs[0].message == "" || store.failLogs[0].owner == "" {
		t.Fatalf("failure was not recorded: %+v", store.failLogs)
	}
}

func TestEnsureAggregateBindingResumeUIDMismatchFailsClosed(t *testing.T) {
	store := &fakeStore{
		agentBinding: domain.Binding{ClusterID: "substrate", Atespace: "space", CredentialRef: "vela"},
		claims:       []domain.AggregateClaim{{Outcome: domain.AggregateClaimClaimed}},
	}
	ate := &fakeAte{createUID: "uid-1", resumeUID: "uid-2"}
	provisioner := testProvisioner(store, ate, &fakeProber{binding: domain.Binding{ActorUID: "uid-1", HarnessID: "h"}})
	if _, err := provisioner.EnsureAggregateBinding(context.Background(), "acme", uuid.New(), "default"); !errors.Is(err, ErrProvisionFailed) {
		t.Fatalf("error = %v", err)
	}
	if store.committed != nil || len(store.failLogs) != 1 {
		t.Fatalf("resume mismatch not failed closed: committed=%v fails=%v", store.committed, store.failLogs)
	}
}

func TestEnsureAggregateBindingValidatesProfileBeforeClaim(t *testing.T) {
	for _, test := range []struct {
		name    string
		profile actor.Profile
	}{
		{"missing template", actor.Profile{EgressRules: testProfile().EgressRules}},
		{"missing egress", actor.Profile{ActorTemplate: "template"}},
	} {
		t.Run(test.name, func(t *testing.T) {
			store := &fakeStore{agentBinding: domain.Binding{ClusterID: "substrate", Atespace: "space"}}
			provisioner := testProvisioner(store, &fakeAte{}, &fakeProber{})
			provisioner.Profiles = map[string]actor.Profile{"substrate": test.profile}
			if _, err := provisioner.EnsureAggregateBinding(context.Background(), "acme", uuid.New(), "default"); !errors.Is(err, ErrProvisionFailed) {
				t.Fatalf("error = %v", err)
			}
			if len(store.claimLogs) != 0 {
				t.Fatal("invalid profile reached claim")
			}
		})
	}
}

func TestEnsureAggregateBindingWaitsForActiveBinding(t *testing.T) {
	activeID := uuid.New()
	store := &fakeStore{
		agentBinding: domain.Binding{ClusterID: "substrate", Atespace: "space", CredentialRef: "vela"},
		claims:       []domain.AggregateClaim{{Outcome: domain.AggregateClaimWait}},
		records:      []domain.AggregateBindingRecord{{State: "provisioning"}, {State: "active", ActiveBindingID: &activeID}},
	}
	ate := &fakeAte{}
	provisioner := testProvisioner(store, ate, &fakeProber{})
	got, err := provisioner.EnsureAggregateBinding(context.Background(), "acme", uuid.New(), "default")
	if err != nil || got != activeID {
		t.Fatalf("EnsureAggregateBinding = %s, %v; want %s", got, err, activeID)
	}
	if len(ate.calls) != 0 {
		t.Fatalf("waiter called ate-api: %v", ate.calls)
	}
}

func TestEnsureAggregateBindingWaitReturnsFailedState(t *testing.T) {
	message := "boom"
	store := &fakeStore{
		agentBinding: domain.Binding{ClusterID: "substrate", Atespace: "space", CredentialRef: "vela"},
		claims:       []domain.AggregateClaim{{Outcome: domain.AggregateClaimWait}},
		records:      []domain.AggregateBindingRecord{{State: "failed", LastError: &message}},
	}
	provisioner := testProvisioner(store, &fakeAte{}, &fakeProber{})
	if _, err := provisioner.EnsureAggregateBinding(context.Background(), "acme", uuid.New(), "default"); !errors.Is(err, ErrProvisionFailed) || !strings.Contains(err.Error(), "boom") {
		t.Fatalf("error = %v", err)
	}
}

func TestEnsureAggregateBindingWaitTimeout(t *testing.T) {
	leaseUntil := time.Now().Add(time.Hour)
	owner := "other-owner"
	store := &fakeStore{
		agentBinding: domain.Binding{ClusterID: "substrate", Atespace: "space", CredentialRef: "vela"},
		claims:       []domain.AggregateClaim{{Outcome: domain.AggregateClaimWait}},
		records: []domain.AggregateBindingRecord{{
			State: "provisioning", LeaseOwner: &owner, LeaseExpiresAt: &leaseUntil,
		}},
	}
	provisioner := testProvisioner(store, &fakeAte{}, &fakeProber{})
	provisioner.WaitPoll = 5 * time.Millisecond
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Millisecond)
	defer cancel()
	if _, err := provisioner.EnsureAggregateBinding(ctx, "acme", uuid.New(), "default"); !errors.Is(err, ErrProvisionTimeout) {
		t.Fatalf("error = %v, want ErrProvisionTimeout", err)
	}
}

func TestEnsureAggregateBindingReclaimsExpiredLeaseWhileWaiting(t *testing.T) {
	expired := time.Now().Add(-time.Second)
	owner := "dead-owner"
	store := &fakeStore{
		agentBinding: domain.Binding{ClusterID: "substrate", Atespace: "space", CredentialRef: "vela"},
		claims: []domain.AggregateClaim{
			{Outcome: domain.AggregateClaimWait},
			{Outcome: domain.AggregateClaimClaimed},
		},
		records: []domain.AggregateBindingRecord{{
			State: "provisioning", LeaseOwner: &owner, LeaseExpiresAt: &expired,
		}},
	}
	ate := &fakeAte{createUID: "uid-1"}
	agentID := uuid.New()
	expectedName := domain.DedicatedActorName("substrate", "space", "acme", agentID, "default")
	provisioner := testProvisioner(store, ate, &fakeProber{binding: domain.Binding{ActorUID: "uid-1", HarnessID: "h"}})
	if _, err := provisioner.EnsureAggregateBinding(context.Background(), "acme", agentID, "default"); err != nil {
		t.Fatal(err)
	}
	if len(store.claimLogs) != 2 {
		t.Fatalf("claim calls = %d, want 2", len(store.claimLogs))
	}
	if len(ate.calls) != 3 || ate.calls[0] != "create:space/"+expectedName+":runtime-template" {
		t.Fatalf("unexpected ate calls: %v", ate.calls)
	}
}

func TestEnsureAggregateBindingUsesAdapterTemplate(t *testing.T) {
	tenantID := "acme"
	agentID := uuid.MustParse("00000000-0000-4000-8000-000000000001")
	expectedName := domain.DedicatedActorName("substrate", "space", tenantID, agentID, "default")
	store := &fakeStore{
		agent:        domain.Agent{HarnessAdapter: domain.HarnessAdapterOpenAIAgents},
		agentBinding: domain.Binding{ClusterID: "substrate", Atespace: "space", ActorName: "agent-actor", ActorUID: "agent-uid", HarnessID: "agent-harness", CredentialRef: "vela"},
		claims:       []domain.AggregateClaim{{Outcome: domain.AggregateClaimClaimed}},
	}
	ate := &fakeAte{createUID: "uid-1", resumed: true}
	provisioner := testProvisioner(store, ate, &fakeProber{binding: domain.Binding{ActorUID: "uid-1", HarnessID: "test:space/" + expectedName}})
	provisioner.Profiles["substrate"] = actor.Profile{
		ActorTemplate:    "runtime-v13",
		AdapterTemplates: map[string]string{"openai-agents": "runtime-openai-v1"},
		EgressRules:      testProfile().EgressRules,
	}
	if _, err := provisioner.EnsureAggregateBinding(context.Background(), tenantID, agentID, "default"); err != nil {
		t.Fatal(err)
	}
	if len(ate.calls) == 0 || ate.calls[0] != "create:space/"+expectedName+":runtime-openai-v1" {
		t.Fatalf("CreateActor calls = %v, want openai template", ate.calls)
	}
}

func TestEnsureAggregateBindingUsesCustomAdapterTemplate(t *testing.T) {
	tenantID := "acme"
	agentID := uuid.MustParse("00000000-0000-4000-8000-000000000001")
	expectedName := domain.DedicatedActorName("substrate", "space", tenantID, agentID, "default")
	store := &fakeStore{
		agent:        domain.Agent{HarnessAdapter: "custom-adapter"},
		agentBinding: domain.Binding{ClusterID: "substrate", Atespace: "space", CredentialRef: "vela"},
		claims:       []domain.AggregateClaim{{Outcome: domain.AggregateClaimClaimed}},
	}
	ate := &fakeAte{createUID: "uid-1", resumed: true}
	provisioner := testProvisioner(store, ate, &fakeProber{binding: domain.Binding{ActorUID: "uid-1", HarnessID: "test:space/" + expectedName}})
	provisioner.Profiles["substrate"] = actor.Profile{
		ActorTemplate:    "runtime-v13",
		AdapterTemplates: map[string]string{"custom-adapter": "runtime-custom-v1"},
		EgressRules:      testProfile().EgressRules,
	}
	if _, err := provisioner.EnsureAggregateBinding(context.Background(), tenantID, agentID, "default"); err != nil {
		t.Fatal(err)
	}
	if len(ate.calls) == 0 || ate.calls[0] != "create:space/"+expectedName+":runtime-custom-v1" {
		t.Fatalf("CreateActor calls = %v, want custom adapter template", ate.calls)
	}
}

func TestEnsureAggregateBindingPiDurablePrefersAdapterTemplate(t *testing.T) {
	tenantID := "acme"
	agentID := uuid.MustParse("00000000-0000-4000-8000-000000000001")
	expectedName := domain.DedicatedActorName("substrate", "space", tenantID, agentID, "default")
	store := &fakeStore{
		agent:        domain.Agent{HarnessAdapter: domain.HarnessAdapterPiDurable},
		agentBinding: domain.Binding{ClusterID: "substrate", Atespace: "space", CredentialRef: "vela"},
		claims:       []domain.AggregateClaim{{Outcome: domain.AggregateClaimClaimed}},
	}
	ate := &fakeAte{createUID: "uid-1", resumed: true}
	provisioner := testProvisioner(store, ate, &fakeProber{binding: domain.Binding{ActorUID: "uid-1", HarnessID: "h"}})
	provisioner.Profiles["substrate"] = actor.Profile{
		ActorTemplate:    "legacy-template",
		AdapterTemplates: map[string]string{"pi-durable": "runtime-v13", "openai-agents": "runtime-openai-v1"},
		EgressRules:      testProfile().EgressRules,
	}
	if _, err := provisioner.EnsureAggregateBinding(context.Background(), tenantID, agentID, "default"); err != nil {
		t.Fatal(err)
	}
	if len(ate.calls) == 0 || ate.calls[0] != "create:space/"+expectedName+":runtime-v13" {
		t.Fatalf("CreateActor calls = %v, want pi adapterTemplates template", ate.calls)
	}
}

func TestEnsureAggregateBindingMissingAdapterTemplateFailsClosed(t *testing.T) {
	store := &fakeStore{
		agent:        domain.Agent{HarnessAdapter: domain.HarnessAdapterOpenAIAgents},
		agentBinding: domain.Binding{ClusterID: "substrate", Atespace: "space", CredentialRef: "vela"},
	}
	provisioner := testProvisioner(store, &fakeAte{}, &fakeProber{})
	// The legacy actorTemplate must not be reused for openai-agents.
	provisioner.Profiles["substrate"] = actor.Profile{
		ActorTemplate: "runtime-v13",
		EgressRules:   testProfile().EgressRules,
	}
	_, err := provisioner.EnsureAggregateBinding(context.Background(), "acme", uuid.New(), "default")
	if !errors.Is(err, ErrProvisionFailed) || !strings.Contains(err.Error(), "openai-agents") {
		t.Fatalf("error = %v, want ErrProvisionFailed mentioning openai-agents", err)
	}
	if len(store.claimLogs) != 0 {
		t.Fatal("missing adapter template reached claim")
	}
}
