package provision

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/ateapi"
	pb "github.com/ai-hermes/vela/control-plane/internal/ateapi/ateapipb"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/ai-hermes/vela/control-plane/internal/store"
	"github.com/google/uuid"
)

func TestEnsureAggregateBindingQuotaMapping(t *testing.T) {
	agentID := uuid.New()
	store := &fakeStore{
		agentBinding: domain.Binding{ClusterID: "substrate", Atespace: "space", CredentialRef: "vela"},
		claimErr:     domain.ErrAggregateQuota,
	}
	ate := &fakeAte{}
	provisioner := testProvisioner(store, ate, &fakeProber{})
	provisioner.MaxAggregatesPerAgent = 1
	_, err := provisioner.EnsureAggregateBinding(context.Background(), "acme", agentID, "default")
	if !errors.Is(err, ErrQuota) {
		t.Fatalf("error = %v, want ErrQuota", err)
	}
	if len(store.claimLogs) != 1 || store.claimLogs[0].maxAggregates != 1 {
		t.Fatalf("claim calls = %+v", store.claimLogs)
	}
	if len(ate.calls) != 0 || len(store.failLogs) != 0 || store.committed != nil {
		t.Fatalf("quota rejection reached RPC/commit/fail: ate=%v fail=%v committed=%v", ate.calls, store.failLogs, store.committed)
	}
}

func suspendedFixture(t *testing.T, bindingID uuid.UUID) (string, uuid.UUID, *fakeStore, *fakeAte, *fakeProber, string) {
	t.Helper()
	tenantID := "acme"
	agentID := uuid.MustParse("00000000-0000-4000-8000-000000000001")
	actorName := domain.DedicatedActorName("substrate", "space", tenantID, agentID, "default")
	binding := domain.Binding{
		ID: bindingID, TenantID: tenantID, AgentID: agentID, AggregateID: "default",
		ClusterID: "substrate", Atespace: "space", ActorName: actorName,
		ActorUID: "uid-1", HarnessID: "harness-1", CredentialRef: "vela",
	}
	store := &fakeStore{
		agentBinding: domain.Binding{ClusterID: "substrate", Atespace: "space", CredentialRef: "vela"},
		claims:       []domain.AggregateClaim{{Outcome: domain.AggregateClaimResume, BindingID: bindingID}},
		bindings:     map[uuid.UUID]domain.Binding{bindingID: binding},
	}
	ate := &fakeAte{createUID: "uid-1", resumeUID: "uid-1"}
	prober := &fakeProber{binding: domain.Binding{ActorUID: "uid-1", HarnessID: "harness-1"}}
	return tenantID, agentID, store, ate, prober, actorName
}

func TestEnsureAggregateBindingResumesSuspendedWithoutNewBinding(t *testing.T) {
	bindingID := uuid.New()
	tenantID, agentID, store, ate, prober, actorName := suspendedFixture(t, bindingID)
	provisioner := testProvisioner(store, ate, prober)
	got, err := provisioner.EnsureAggregateBinding(context.Background(), tenantID, agentID, "default")
	if err != nil {
		t.Fatal(err)
	}
	if got != bindingID {
		t.Fatalf("binding id = %s, want %s", got, bindingID)
	}
	if len(store.resumed) != 1 || store.resumed[0] != bindingID {
		t.Fatalf("resume commits = %v, want %s", store.resumed, bindingID)
	}
	if store.committed != nil {
		t.Fatal("resume created a new binding row")
	}
	if strings.Join(ate.calls, "|") != "resume:space/"+actorName {
		t.Fatalf("ate calls = %v", ate.calls)
	}
	if len(store.failResumeLogs) != 0 || len(store.failLogs) != 0 {
		t.Fatalf("unexpected failure records: resume=%v fail=%v", store.failResumeLogs, store.failLogs)
	}
}

func TestEnsureAggregateBindingResumeMismatchFailsClosed(t *testing.T) {
	bindingID := uuid.New()
	tenantID, agentID, store, ate, _, _ := suspendedFixture(t, bindingID)
	ate.resumeUID = "uid-other"
	provisioner := testProvisioner(store, ate, &fakeProber{binding: domain.Binding{ActorUID: "uid-1", HarnessID: "harness-1"}})
	if _, err := provisioner.EnsureAggregateBinding(context.Background(), tenantID, agentID, "default"); !errors.Is(err, ErrProvisionFailed) {
		t.Fatalf("error = %v, want ErrProvisionFailed", err)
	}
	if len(store.resumed) != 0 || len(store.failResumeLogs) != 1 {
		t.Fatalf("mismatched resume was not failed closed: resumed=%v failResume=%v", store.resumed, store.failResumeLogs)
	}
}

func TestEnsureAggregateBindingStopsResumeAfterLeaseLoss(t *testing.T) {
	for _, tc := range []struct {
		name            string
		callsBeforeLoss int
	}{{"before resume", 0}, {"before probe", 1}} {
		t.Run(tc.name, func(t *testing.T) {
			tenantID, agentID, store, ate, prober, _ := suspendedFixture(t, uuid.New())
			store.checkResumeLease = func() error {
				if len(ate.calls) == tc.callsBeforeLoss {
					return domain.ErrAggregateStateChanged
				}
				return nil
			}
			provisioner := testProvisioner(store, ate, prober)
			_, err := provisioner.EnsureAggregateBinding(context.Background(), tenantID, agentID, "default")
			if !errors.Is(err, domain.ErrAggregateStateChanged) || len(ate.calls) != tc.callsBeforeLoss ||
				prober.calls != 0 || len(store.resumed) != 0 || len(store.failResumeLogs) != 0 {
				t.Fatalf("lost lease: err=%v, RPCs=%v, probes=%d, commits=%v, failures=%v",
					err, ate.calls, prober.calls, store.resumed, store.failResumeLogs)
			}
		})
	}
}

func TestEnsureAggregateBindingResumeProbeMismatchFailsClosed(t *testing.T) {
	bindingID := uuid.New()
	tenantID, agentID, store, ate, _, _ := suspendedFixture(t, bindingID)
	provisioner := testProvisioner(store, ate, &fakeProber{binding: domain.Binding{ActorUID: "uid-1", HarnessID: "other-harness"}})
	if _, err := provisioner.EnsureAggregateBinding(context.Background(), tenantID, agentID, "default"); !errors.Is(err, ErrProvisionFailed) {
		t.Fatalf("error = %v, want ErrProvisionFailed", err)
	}
	if len(store.resumed) != 0 || len(store.failResumeLogs) != 1 {
		t.Fatalf("probe mismatch not failed closed: resumed=%v failResume=%v", store.resumed, store.failResumeLogs)
	}
}

type resumeConfigAte struct {
	*fakeAte
	template    *pb.ActorTemplate
	templateErr error
}

func (a *resumeConfigAte) ResumeActor(ctx context.Context, space, name string) (ateapi.Actor, bool, error) {
	resumed, changed, err := a.fakeAte.ResumeActor(ctx, space, name)
	resumed.TemplateAtespace = space
	resumed.TemplateName = "runtime-template"
	return resumed, changed, err
}

func (a *resumeConfigAte) GetActorTemplate(context.Context, string, string) (*pb.ActorTemplate, error) {
	return a.template, a.templateErr
}

type resumeLeaseStore struct {
	*fakeStore
	row domain.AggregateBindingRecord
}

func (s *resumeLeaseStore) ClaimAggregateBinding(_ context.Context, _ string, _ uuid.UUID, _, _, owner string, lease time.Duration, _ int) (domain.AggregateClaim, error) {
	if s.row.LeaseOwner != nil {
		return domain.AggregateClaim{Outcome: domain.AggregateClaimWait}, nil
	}
	expires := time.Now().Add(lease)
	s.row.LeaseOwner, s.row.LeaseExpiresAt = &owner, &expires
	return domain.AggregateClaim{Outcome: domain.AggregateClaimResume, BindingID: *s.row.ActiveBindingID}, nil
}

func (s *resumeLeaseStore) FailAggregateResume(_ context.Context, _ string, _ uuid.UUID, _, owner string, bindingID uuid.UUID, _ int64, message string) error {
	if s.row.LeaseOwner == nil || *s.row.LeaseOwner != owner || *s.row.ActiveBindingID != bindingID {
		return domain.ErrAggregateStateChanged
	}
	s.row.LastError = &message
	s.row.LeaseOwner, s.row.LeaseExpiresAt = nil, nil
	return nil
}

func TestEnsureAggregateBindingRetriesAfterResumeTemplateReadFailure(t *testing.T) {
	bindingID := uuid.New()
	tenantID, agentID, store, ate, prober, _ := suspendedFixture(t, bindingID)
	leaseStore := &resumeLeaseStore{
		fakeStore: store,
		row:       domain.AggregateBindingRecord{State: "suspended", ActiveBindingID: &bindingID},
	}
	templateErr := errors.New("template read unavailable")
	client := &resumeConfigAte{fakeAte: ate, template: readConfigTemplate(t, nodeTemplate), templateErr: templateErr}
	prober.binding.ConfigGate = domain.BindingConfigGate{
		Mode: "verify", SubstrateVersion: domain.ConfigImageVolumeVersion, MeasuredAt: time.Now(),
	}
	provisioner := testProvisioner(leaseStore, client, prober)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()

	if got, err := provisioner.EnsureAggregateBinding(ctx, tenantID, agentID, "default"); got != uuid.Nil ||
		!errors.Is(err, ErrProvisionFailed) || !errors.Is(err, templateErr) {
		t.Fatalf("first resume = %s, %v, want template read failure", got, err)
	}
	if row := leaseStore.row; row.LastError == nil || !strings.Contains(*row.LastError, templateErr.Error()) ||
		row.LeaseOwner != nil || row.LeaseExpiresAt != nil || len(store.resumed) != 0 {
		t.Fatalf("resume failure must record the error and release the lease: row=%+v, commits=%v", row, store.resumed)
	}

	client.templateErr = nil
	got, err := provisioner.EnsureAggregateBinding(ctx, tenantID, agentID, "default")
	if err != nil || got != bindingID || len(store.resumed) != 1 || store.resumed[0] != bindingID {
		t.Fatalf("immediate retry = %s, %v, commits=%v, want %s", got, err, store.resumed, bindingID)
	}
}

func TestEnsureAggregateBindingResumeLeaseWaitTimeout(t *testing.T) {
	bindingID := uuid.New()
	tenantID, agentID, store, ate, prober, _ := suspendedFixture(t, bindingID)
	owner := "other-owner"
	expires := time.Now().Add(time.Hour)
	store.claims = []domain.AggregateClaim{{Outcome: domain.AggregateClaimWait, BindingID: bindingID}}
	store.records = []domain.AggregateBindingRecord{{
		State: "suspended", ActiveBindingID: &bindingID,
		LeaseOwner: &owner, LeaseExpiresAt: &expires,
	}}
	provisioner := testProvisioner(store, ate, prober)
	provisioner.WaitPoll = 5 * time.Millisecond
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	if _, err := provisioner.EnsureAggregateBinding(ctx, tenantID, agentID, "default"); !errors.Is(err, ErrProvisionTimeout) {
		t.Fatalf("error = %v, want ErrProvisionTimeout", err)
	}
	if len(ate.calls) != 0 || len(store.resumed) != 0 {
		t.Fatalf("waiter performed resume: ate=%v resumed=%v", ate.calls, store.resumed)
	}
}

func TestEnsureAggregateBindingFailureRecordsRetryBackoff(t *testing.T) {
	store := &fakeStore{
		agentBinding: domain.Binding{ClusterID: "substrate", Atespace: "space", CredentialRef: "vela"},
		claims:       []domain.AggregateClaim{{Outcome: domain.AggregateClaimClaimed}},
	}
	ate := &fakeAte{createErr: errors.New("boom")}
	provisioner := testProvisioner(store, ate, &fakeProber{})
	provisioner.RetryBase = 30 * time.Second
	provisioner.RetryMax = 10 * time.Minute
	if _, err := provisioner.EnsureAggregateBinding(context.Background(), "acme", uuid.New(), "default"); !errors.Is(err, ErrProvisionFailed) {
		t.Fatalf("error = %v", err)
	}
	if len(store.failLogs) != 1 {
		t.Fatalf("fail log = %+v", store.failLogs)
	}
	if store.failLogs[0].retryBase != 30*time.Second || store.failLogs[0].retryMax != 10*time.Minute {
		t.Fatalf("retry backoff not passed to store: %+v", store.failLogs[0])
	}
}

type fakeMaintainerStore struct {
	reclaimCalls      int
	reclaimSuspending int
	reclaimBase       time.Duration
	reclaimMax        time.Duration
	failed            []domain.AggregateBindingRecord
	idle              []domain.AggregateBindingRecord
	egress            []domain.AggregateBindingRecord
	bindings          map[uuid.UUID]domain.Binding
	suspended         []uuid.UUID
	egressHashes      map[uuid.UUID]string

	identityCandidates []domain.AggregateBindingRecord
	deleteCandidates   []domain.AggregateBindingRecord
	lostBindings       []uuid.UUID
	lostReasons        []string
	claimedDeleting    []uuid.UUID
	retiredAfterDelete []uuid.UUID
	deleteFailures     []string
	deleteFailureErr   error
	claimDeletingRows  int64
	retireRows         int64
}

func (s *fakeMaintainerStore) ReadAggregateLease(context.Context, domain.AggregateLease) (int64, error) {
	return 0, nil
}
func (s *fakeMaintainerStore) CheckAggregateLease(context.Context, domain.AggregateLease) error {
	return nil
}

func (s *fakeMaintainerStore) ReclaimExpiredProvisioning(_ context.Context, base, max time.Duration) (int, error) {
	s.reclaimCalls++
	s.reclaimBase, s.reclaimMax = base, max
	return 2, nil
}
func (s *fakeMaintainerStore) ReclaimExpiredSuspending(context.Context) (int, error) {
	return s.reclaimSuspending, nil
}
func (s *fakeMaintainerStore) ClaimAggregateSuspending(context.Context, string, uuid.UUID, string, uuid.UUID, string, time.Duration, *time.Time) (bool, error) {
	return true, nil
}
func (s *fakeMaintainerStore) RestoreAggregateSuspending(context.Context, domain.AggregateLease) (bool, error) {
	return true, nil
}
func (s *fakeMaintainerStore) CommitAggregateSuspending(context.Context, domain.AggregateLease) (int64, error) {
	return 1, nil
}
func (s *fakeMaintainerStore) ListRetryableFailed(context.Context, time.Time, int, int) ([]domain.AggregateBindingRecord, error) {
	return s.failed, nil
}
func (s *fakeMaintainerStore) ListIdleActive(context.Context, time.Time, int) ([]domain.AggregateBindingRecord, error) {
	return s.idle, nil
}
func (s *fakeMaintainerStore) ListEgressCandidates(context.Context, int) ([]domain.AggregateBindingRecord, error) {
	return s.egress, nil
}
func (s *fakeMaintainerStore) GetBinding(_ context.Context, id uuid.UUID) (domain.Binding, error) {
	binding, ok := s.bindings[id]
	if !ok {
		return domain.Binding{}, errors.New("missing")
	}
	return binding, nil
}
func (s *fakeMaintainerStore) SuspendAggregateBinding(_ context.Context, _ string, _ uuid.UUID, _ string, bindingID uuid.UUID) (int64, error) {
	s.suspended = append(s.suspended, bindingID)
	return 1, nil
}
func (s *fakeMaintainerStore) ClaimEgressSwitch(_ context.Context, binding domain.Binding, owner string, _ time.Duration) (store.ConfigSwitchLease, string, error) {
	return store.ConfigSwitchLease{BindingID: binding.ID, Owner: owner}, "egress_suspended", nil
}
func (s *fakeMaintainerStore) CheckEgressSwitch(context.Context, store.ConfigSwitchLease) error {
	return nil
}
func (s *fakeMaintainerStore) FinishEgressSwitch(_ context.Context, lease store.ConfigSwitchLease, _ string, hash *string) error {
	if hash != nil {
		if s.egressHashes == nil {
			s.egressHashes = make(map[uuid.UUID]string)
		}
		s.egressHashes[lease.BindingID] = *hash
	}
	return nil
}

func (s *fakeMaintainerStore) ListIdentityCandidates(context.Context, int) ([]domain.AggregateBindingRecord, error) {
	return s.identityCandidates, nil
}
func (s *fakeMaintainerStore) ListDeleteCandidates(context.Context, time.Time, int) ([]domain.AggregateBindingRecord, error) {
	return s.deleteCandidates, nil
}
func (s *fakeMaintainerStore) MarkAggregateBindingLost(_ context.Context, _ string, _ uuid.UUID, _ string, bindingID uuid.UUID, resultReason, _ string, _ time.Duration, _ time.Duration) (int64, error) {
	s.lostBindings = append(s.lostBindings, bindingID)
	s.lostReasons = append(s.lostReasons, resultReason)
	return 1, nil
}
func (s *fakeMaintainerStore) ClaimAggregateDeleting(_ context.Context, l domain.AggregateLease, _ time.Duration) (int64, error) {
	rows := s.claimDeletingRows
	if rows == 0 {
		rows = 1
	}
	if rows > 0 {
		s.claimedDeleting = append(s.claimedDeleting, *l.BindingID)
	}
	return rows, nil
}
func (s *fakeMaintainerStore) MarkAggregateRetired(_ context.Context, l domain.AggregateLease) (int64, error) {
	rows := s.retireRows
	if rows == 0 {
		rows = 1
	}
	if rows > 0 {
		s.retiredAfterDelete = append(s.retiredAfterDelete, *l.BindingID)
	}
	return rows, nil
}
func (s *fakeMaintainerStore) FailAggregateDelete(_ context.Context, _ domain.AggregateLease, message string) error {
	s.deleteFailures = append(s.deleteFailures, message)
	return s.deleteFailureErr
}

func TestMaintainerReclaimAndSuspendedEgressUpdate(t *testing.T) {
	bindingID := uuid.New()
	tenantID := "acme"
	agentID := uuid.New()
	actorName := domain.DedicatedActorName("substrate", "space", tenantID, agentID, "default")
	binding := domain.Binding{
		ID: bindingID, TenantID: tenantID, AgentID: agentID, AggregateID: "default",
		ClusterID: "substrate", Atespace: "space", ActorName: actorName,
		ActorUID: "uid-1", HarnessID: "harness-1", CredentialRef: "vela",
	}
	store := &fakeMaintainerStore{
		bindings: map[uuid.UUID]domain.Binding{bindingID: binding},
		egress: []domain.AggregateBindingRecord{{
			TenantID: tenantID, AgentID: agentID, AggregateID: "default",
			State: "suspended", ActiveBindingID: &bindingID,
		}},
	}
	ate := &fakeAte{}
	provisioner := testProvisioner(&fakeStore{}, ate, &fakeProber{})
	provisioner.RetryBase = 30 * time.Second
	provisioner.RetryMax = 10 * time.Minute
	maintainer := &Maintainer{
		Store: store, Provisioner: provisioner,
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	}
	count, err := maintainer.ReclaimExpiredProvisioning(context.Background())
	if err != nil || count != 2 || store.reclaimBase != 30*time.Second || store.reclaimMax != 10*time.Minute {
		t.Fatalf("reclaim count=%d err=%v base=%v max=%v", count, err, store.reclaimBase, store.reclaimMax)
	}
	updated, err := maintainer.ReconcileEgress(context.Background(), 10)
	if err != nil || updated != 1 {
		t.Fatalf("reconcile egress updated=%d err=%v", updated, err)
	}
	if ate.updateEgressCalls != 1 || ate.suspendCalls != 0 {
		t.Fatalf("suspended egress calls update=%d suspend=%d", ate.updateEgressCalls, ate.suspendCalls)
	}
	wantHash, _ := EgressTemplateHash(testProfile().EgressRules)
	if store.egressHashes[bindingID] != wantHash {
		t.Fatalf("stored hash = %q, want %q", store.egressHashes[bindingID], wantHash)
	}
	// Matching hash means no further update call.
	store.egress[0].EgressTemplateHash = &wantHash
	if updated, err := maintainer.ReconcileEgress(context.Background(), 10); err != nil || updated != 0 || ate.updateEgressCalls != 1 {
		t.Fatalf("no-drift egress updated=%d calls=%d err=%v", updated, ate.updateEgressCalls, err)
	}
}

func TestMaintainerRetryRespectsDisabledAttempts(t *testing.T) {
	store := &fakeMaintainerStore{}
	maintainer := &Maintainer{Store: store, Provisioner: testProvisioner(&fakeStore{}, &fakeAte{}, &fakeProber{}), RetryMaxAttempts: 0}
	count, err := maintainer.RetryFailed(context.Background(), 10)
	if err != nil || count != 0 {
		t.Fatalf("disabled retry count=%d err=%v", count, err)
	}
}

func TestMaintainerReclaimExpiredSuspending(t *testing.T) {
	store := &fakeMaintainerStore{reclaimSuspending: 3}
	logger, buf := jsonLogger()
	m := &Maintainer{Store: store, Logger: logger}
	count, err := m.ReclaimExpiredSuspending(context.Background())
	if err != nil || count != 3 {
		t.Fatalf("reclaim suspending count=%d err=%v, want 3", count, err)
	}
	if findAudit(auditEvents(t, buf), "aggregate.suspend_reclaim", "success") == nil {
		t.Fatalf("missing suspend_reclaim audit: %v", auditEvents(t, buf))
	}
}
