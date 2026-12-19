package provision

import (
	"bytes"
	"context"
	"errors"
	"testing"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/ateapi"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/ai-hermes/vela/control-plane/internal/metrics"
	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus/testutil"
)

func identityFixture(t *testing.T, state string) (domain.AggregateBindingRecord, domain.Binding, *fakeMaintainerStore, *fakeAte, *Maintainer, *bytes.Buffer) {
	t.Helper()
	tenantID := "acme"
	agentID := uuid.MustParse("00000000-0000-4000-8000-000000000001")
	name := domain.DedicatedActorName("substrate", "space", tenantID, agentID, "default")
	binding := domain.Binding{
		ID: uuid.New(), TenantID: tenantID, AgentID: agentID, AggregateID: "default",
		ClusterID: "substrate", Atespace: "space", ActorName: name,
		ActorUID: "uid-1", HarnessID: "harness-1", CredentialRef: "vela",
	}
	record := domain.AggregateBindingRecord{
		TenantID: tenantID, AgentID: agentID, AggregateID: "default",
		DesiredActorName: name, State: state, ActiveBindingID: &binding.ID, Generation: 1,
	}
	store := &fakeMaintainerStore{
		identityCandidates: []domain.AggregateBindingRecord{record},
		bindings:           map[uuid.UUID]domain.Binding{binding.ID: binding},
	}
	ate := &fakeAte{createUID: "uid-1"}
	logger, buf := jsonLogger()
	provisioner := testProvisioner(&fakeStore{}, ate, &fakeProber{})
	provisioner.Logger = logger
	m := &Maintainer{Store: store, Provisioner: provisioner, Logger: logger, AggregateDeleteAfter: time.Hour}
	return record, binding, store, ate, m, buf
}

func TestMaintainerIdentityNotFoundMarksLostAndAudits(t *testing.T) {
	_, binding, store, ate, m, buf := identityFixture(t, "active")
	ate.getActorErr = ateapi.ErrNotFound
	before := testutil.ToFloat64(metrics.Default().AggregateLostTotal.WithLabelValues("not_found"))
	count, err := m.ReconcileIdentity(context.Background(), 10)
	if err != nil || count != 1 {
		t.Fatalf("ReconcileIdentity count=%d err=%v", count, err)
	}
	if len(store.lostBindings) != 1 || store.lostBindings[0] != binding.ID || store.lostReasons[0] != "actor_lost" {
		t.Fatalf("lost marks = %v reasons=%v", store.lostBindings, store.lostReasons)
	}
	if got := testutil.ToFloat64(metrics.Default().AggregateLostTotal.WithLabelValues("not_found")); got != before+1 {
		t.Fatalf("lost not_found metric = %v, want %v", got, before+1)
	}
	events := auditEvents(t, buf)
	if entry := findAudit(events, "aggregate.actor_lost", "failure"); entry == nil || entry["binding_id"] != binding.ID.String() {
		t.Fatalf("missing aggregate.actor_lost audit: %v", events)
	}
}

func TestMaintainerIdentityUIDDriftAndUnavailable(t *testing.T) {
	_, binding, store, ate, m, buf := identityFixture(t, "suspended")
	ate.getActorActor = ateapi.Actor{Atespace: "space", Name: binding.ActorName, UID: "uid-other", State: "ACTOR_STATE_RUNNING"}
	before := testutil.ToFloat64(metrics.Default().AggregateLostTotal.WithLabelValues("uid_drift"))
	count, err := m.ReconcileIdentity(context.Background(), 10)
	if err != nil || count != 1 {
		t.Fatalf("ReconcileIdentity count=%d err=%v", count, err)
	}
	if len(store.lostBindings) != 1 || store.lostReasons[0] != "actor_uid_drift" {
		t.Fatalf("lost marks = %v reasons=%v", store.lostBindings, store.lostReasons)
	}
	if got := testutil.ToFloat64(metrics.Default().AggregateLostTotal.WithLabelValues("uid_drift")); got != before+1 {
		t.Fatalf("lost uid_drift metric = %v, want %v", got, before+1)
	}
	if findAudit(auditEvents(t, buf), "aggregate.uid_drift", "failure") == nil {
		t.Fatalf("missing aggregate.uid_drift audit: %v", auditEvents(t, buf))
	}

	// Unavailable/PermissionDenied must not falsely mark the actor lost.
	store.lostBindings = nil
	store.lostReasons = nil
	ate.getActorErr = ateapi.ErrUnavailable
	count, err = m.ReconcileIdentity(context.Background(), 10)
	if err != nil || count != 0 {
		t.Fatalf("unavailable ReconcileIdentity count=%d err=%v", count, err)
	}
	if len(store.lostBindings) != 0 {
		t.Fatalf("unavailable marked lost: %v", store.lostReasons)
	}
}

func TestMaintainerDeleteIdleOutcomes(t *testing.T) {
	tenantID := "acme"
	agentID := uuid.MustParse("00000000-0000-4000-8000-000000000001")
	name := domain.DedicatedActorName("substrate", "space", tenantID, agentID, "default")
	binding := domain.Binding{
		ID: uuid.New(), TenantID: tenantID, AgentID: agentID, AggregateID: "default",
		ClusterID: "substrate", Atespace: "space", ActorName: name,
		ActorUID: "uid-1", HarnessID: "harness-1", CredentialRef: "vela",
	}
	record := domain.AggregateBindingRecord{
		TenantID: tenantID, AgentID: agentID, AggregateID: "default",
		DesiredActorName: name, State: "suspended", ActiveBindingID: &binding.ID, Generation: 1,
	}
	store := &fakeMaintainerStore{
		deleteCandidates: []domain.AggregateBindingRecord{record},
		bindings:         map[uuid.UUID]domain.Binding{binding.ID: binding},
	}
	ate := &fakeAte{}
	logger, buf := jsonLogger()
	provisioner := testProvisioner(&fakeStore{}, ate, &fakeProber{})
	provisioner.Logger = logger
	m := &Maintainer{Store: store, Provisioner: provisioner, Logger: logger, AggregateDeleteAfter: time.Hour}

	// Disabled (0) performs nothing.
	m.AggregateDeleteAfter = 0
	if count, err := m.DeleteIdle(context.Background(), 10); err != nil || count != 0 || ate.deleteCalls != 0 {
		t.Fatalf("disabled delete count=%d err=%v calls=%d", count, err, ate.deleteCalls)
	}
	m.AggregateDeleteAfter = time.Hour

	beforeSuccess := testutil.ToFloat64(metrics.Default().AggregateDeleteTotal.WithLabelValues("success"))
	if count, err := m.DeleteIdle(context.Background(), 10); err != nil || count != 1 {
		t.Fatalf("delete success count=%d err=%v", count, err)
	}
	if len(store.claimedDeleting) != 1 || len(store.retiredAfterDelete) != 1 || ate.deleteCalls != 1 {
		t.Fatalf("delete store calls claim=%v retire=%v ate=%d", store.claimedDeleting, store.retiredAfterDelete, ate.deleteCalls)
	}
	if got := testutil.ToFloat64(metrics.Default().AggregateDeleteTotal.WithLabelValues("success")); got != beforeSuccess+1 {
		t.Fatalf("delete success metric = %v, want %v", got, beforeSuccess+1)
	}
	if findAudit(auditEvents(t, buf), "aggregate.delete", "success") == nil {
		t.Fatalf("missing aggregate.delete success audit: %v", auditEvents(t, buf))
	}

	// NotFound is tolerated and recorded as not_found.
	store.claimedDeleting = nil
	store.retiredAfterDelete = nil
	ate.deleteErr = ateapi.ErrNotFound
	beforeNotFound := testutil.ToFloat64(metrics.Default().AggregateDeleteTotal.WithLabelValues("not_found"))
	if count, err := m.DeleteIdle(context.Background(), 10); err != nil || count != 1 {
		t.Fatalf("delete not_found count=%d err=%v", count, err)
	}
	if got := testutil.ToFloat64(metrics.Default().AggregateDeleteTotal.WithLabelValues("not_found")); got != beforeNotFound+1 {
		t.Fatalf("delete not_found metric = %v, want %v", got, beforeNotFound+1)
	}

	// Other errors keep the row in deleting and record last_error via store.
	store.claimedDeleting = nil
	store.retiredAfterDelete = nil
	ate.deleteErr = errors.New("boom")
	beforeFailed := testutil.ToFloat64(metrics.Default().AggregateDeleteTotal.WithLabelValues("failed"))
	if count, err := m.DeleteIdle(context.Background(), 10); err != nil || count != 0 {
		t.Fatalf("delete failure count=%d err=%v", count, err)
	}
	if len(store.deleteFailures) != 1 || store.deleteFailures[0] != "boom" {
		t.Fatalf("delete failure messages = %v", store.deleteFailures)
	}
	if got := testutil.ToFloat64(metrics.Default().AggregateDeleteTotal.WithLabelValues("failed")); got != beforeFailed+1 {
		t.Fatalf("delete failed metric = %v, want %v", got, beforeFailed+1)
	}
	if findAudit(auditEvents(t, buf), "aggregate.delete", "failure") == nil {
		t.Fatalf("missing aggregate.delete failure audit: %v", auditEvents(t, buf))
	}
}

func TestProvisionerRetireAndResetAuditMetrics(t *testing.T) {
	tenantID := "acme"
	agentID := uuid.MustParse("00000000-0000-4000-8000-000000000001")
	oldName := domain.DedicatedActorNameForGeneration("substrate", "space", tenantID, agentID, "default", 1)
	newName := domain.DedicatedActorNameForGeneration("substrate", "space", tenantID, agentID, "default", 2)
	bindingID := uuid.New()
	store := &fakeStore{
		agentBinding: domain.Binding{ClusterID: "substrate", Atespace: "space", CredentialRef: "vela"},
		records: []domain.AggregateBindingRecord{{
			TenantID: tenantID, AgentID: agentID, AggregateID: "default",
			DesiredActorName: oldName, Generation: 1, State: "active", ActiveBindingID: &bindingID,
		}},
	}
	store.view = domain.AggregateBinding{
		TenantID: tenantID, AgentID: agentID, AggregateID: "default",
		State: "retired", ActorName: oldName, Generation: 1,
	}
	ate := &fakeAte{}
	logger, buf := jsonLogger()
	provisioner := testProvisioner(store, ate, &fakeProber{})
	provisioner.Logger = logger

	beforeDeleteMetric := testutil.ToFloat64(metrics.Default().AggregateDeleteTotal.WithLabelValues("success"))
	if _, err := provisioner.RetireAggregate(context.Background(), tenantID, agentID, "default"); err != nil {
		t.Fatal(err)
	}
	if ate.deleteCalls != 1 || ate.deleted[0] != "space/"+oldName {
		t.Fatalf("retire delete calls=%d deleted=%v", ate.deleteCalls, ate.deleted)
	}
	if got := testutil.ToFloat64(metrics.Default().AggregateDeleteTotal.WithLabelValues("success")); got != beforeDeleteMetric {
		t.Fatal("manual retire must not increment automatic delete metric")
	}
	if findAudit(auditEvents(t, buf), "aggregate.retire", "success") == nil {
		t.Fatalf("missing aggregate.retire audit: %v", auditEvents(t, buf))
	}

	// Reset uses a fresh fixture because fakeStore consumes records.
	store = &fakeStore{
		agentBinding: domain.Binding{ClusterID: "substrate", Atespace: "space", CredentialRef: "vela"},
		records: []domain.AggregateBindingRecord{{
			TenantID: tenantID, AgentID: agentID, AggregateID: "default",
			DesiredActorName: oldName, Generation: 1, State: "active", ActiveBindingID: &bindingID,
		}},
		resetGeneration: 2,
		resetName:       newName,
	}
	store.view = domain.AggregateBinding{
		TenantID: tenantID, AgentID: agentID, AggregateID: "default",
		State: "retired", ActorName: newName, Generation: 2,
	}
	ate = &fakeAte{}
	logger, buf = jsonLogger()
	provisioner = testProvisioner(store, ate, &fakeProber{})
	provisioner.Logger = logger
	beforeReset := testutil.ToFloat64(metrics.Default().AggregateResetTotal.WithLabelValues("success"))
	view, err := provisioner.ResetAggregate(context.Background(), tenantID, agentID, "default")
	if err != nil {
		t.Fatal(err)
	}
	if view.Generation != 2 || view.ActorName != newName || view.State != "retired" {
		t.Fatalf("reset view = %+v", view)
	}
	if ate.deleteCalls != 1 || ate.deleted[0] != "space/"+oldName {
		t.Fatalf("reset delete calls=%d deleted=%v", ate.deleteCalls, ate.deleted)
	}
	if got := testutil.ToFloat64(metrics.Default().AggregateResetTotal.WithLabelValues("success")); got != beforeReset+1 {
		t.Fatalf("reset success metric = %v, want %v", got, beforeReset+1)
	}
	entry := findAudit(auditEvents(t, buf), "aggregate.reset", "success")
	if entry == nil || entry["generation"] == nil || entry["previous_actor_name"] != oldName {
		t.Fatalf("missing aggregate.reset audit: %v", auditEvents(t, buf))
	}

	// In-flight requests reject both operations before deleting the actor.
	store = &fakeStore{
		agentBinding: domain.Binding{ClusterID: "substrate", Atespace: "space", CredentialRef: "vela"},
		records: []domain.AggregateBindingRecord{{
			TenantID: tenantID, AgentID: agentID, AggregateID: "default",
			DesiredActorName: oldName, Generation: 1, State: "active", ActiveBindingID: &bindingID,
		}},
		inFlight: true,
	}
	ate = &fakeAte{}
	provisioner = testProvisioner(store, ate, &fakeProber{})
	if _, err := provisioner.RetireAggregate(context.Background(), tenantID, agentID, "default"); !errors.Is(err, domain.ErrAggregateInFlight) {
		t.Fatalf("retire in-flight error = %v", err)
	}
	if _, err := provisioner.ResetAggregate(context.Background(), tenantID, agentID, "default"); !errors.Is(err, domain.ErrAggregateInFlight) {
		t.Fatalf("reset in-flight error = %v", err)
	}
	if ate.deleteCalls != 0 {
		t.Fatal("in-flight rejections deleted the actor")
	}
}
