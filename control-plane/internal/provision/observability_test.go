package provision

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"strings"
	"testing"

	"github.com/ai-hermes/vela/control-plane/internal/ateapi"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/ai-hermes/vela/control-plane/internal/metrics"
	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus/testutil"
)

func jsonLogger() (*slog.Logger, *bytes.Buffer) {
	var buf bytes.Buffer
	return slog.New(slog.NewJSONHandler(&buf, nil)), &buf
}

func auditEvents(t *testing.T, buf *bytes.Buffer) []map[string]any {
	t.Helper()
	var events []map[string]any
	for _, line := range strings.Split(strings.TrimSpace(buf.String()), "\n") {
		if line == "" {
			continue
		}
		var entry map[string]any
		if err := json.Unmarshal([]byte(line), &entry); err != nil {
			t.Fatalf("invalid log line %q: %v", line, err)
		}
		if entry["audit"] == true {
			events = append(events, entry)
		}
	}
	return events
}

func findAudit(events []map[string]any, event, result string) map[string]any {
	for _, entry := range events {
		if entry["audit_event"] == event && entry["audit_result"] == result {
			return entry
		}
	}
	return nil
}

func TestProvisionMetricsAndAuditSuccess(t *testing.T) {
	m := metrics.Default()
	before := testutil.ToFloat64(m.ProvisionTotal.WithLabelValues("success"))
	agentID := uuid.New()
	store := &fakeStore{
		agentBinding: domain.Binding{ClusterID: "substrate", Atespace: "space", CredentialRef: "vela"},
		claims:       []domain.AggregateClaim{{Outcome: domain.AggregateClaimClaimed}},
	}
	ate := &fakeAte{createUID: "uid-1", resumed: true}
	logger, buf := jsonLogger()
	provisioner := testProvisioner(store, ate, &fakeProber{binding: domain.Binding{ActorUID: "uid-1", HarnessID: "harness-1"}})
	provisioner.Logger = logger
	if _, err := provisioner.EnsureAggregateBinding(context.Background(), "acme", agentID, "default"); err != nil {
		t.Fatal(err)
	}
	if got := testutil.ToFloat64(m.ProvisionTotal.WithLabelValues("success")); got != before+1 {
		t.Fatalf("provision success counter = %v, want %v", got, before+1)
	}
	entry := findAudit(auditEvents(t, buf), "aggregate.provision", "success")
	if entry == nil || entry["tenant_id"] != "acme" || entry["agent_id"] != agentID.String() {
		t.Fatalf("missing aggregate.provision success audit: %v", auditEvents(t, buf))
	}
	if entry["binding_id"] == "" || entry["actor_uid"] != "uid-1" {
		t.Fatalf("provision success audit missing binding/actor fields: %#v", entry)
	}
}

func TestProvisionMetricsAndAuditFailure(t *testing.T) {
	m := metrics.Default()
	before := testutil.ToFloat64(m.ProvisionTotal.WithLabelValues("failed"))
	agentID := uuid.New()
	store := &fakeStore{
		agentBinding: domain.Binding{ClusterID: "substrate", Atespace: "space", CredentialRef: "vela"},
		claims:       []domain.AggregateClaim{{Outcome: domain.AggregateClaimClaimed}},
	}
	logger, buf := jsonLogger()
	provisioner := testProvisioner(store, &fakeAte{createErr: errors.New("boom")}, &fakeProber{})
	provisioner.Logger = logger
	if _, err := provisioner.EnsureAggregateBinding(context.Background(), "acme", agentID, "default"); !errors.Is(err, ErrProvisionFailed) {
		t.Fatalf("error = %v", err)
	}
	if got := testutil.ToFloat64(m.ProvisionTotal.WithLabelValues("failed")); got != before+1 {
		t.Fatalf("provision failed counter = %v, want %v", got, before+1)
	}
	entry := findAudit(auditEvents(t, buf), "aggregate.provision", "failure")
	if entry == nil || entry["error"] == "" {
		t.Fatalf("missing provision failure audit: %v", auditEvents(t, buf))
	}
}

func TestProvisionMetricsAndAuditQuota(t *testing.T) {
	m := metrics.Default()
	before := testutil.ToFloat64(m.ProvisionTotal.WithLabelValues("quota"))
	store := &fakeStore{
		agentBinding: domain.Binding{ClusterID: "substrate", Atespace: "space", CredentialRef: "vela"},
		claimErr:     domain.ErrAggregateQuota,
	}
	logger, buf := jsonLogger()
	provisioner := testProvisioner(store, &fakeAte{}, &fakeProber{})
	provisioner.MaxAggregatesPerAgent = 1
	provisioner.Logger = logger
	if _, err := provisioner.EnsureAggregateBinding(context.Background(), "acme", uuid.New(), "default"); !errors.Is(err, ErrQuota) {
		t.Fatalf("error = %v", err)
	}
	if got := testutil.ToFloat64(m.ProvisionTotal.WithLabelValues("quota")); got != before+1 {
		t.Fatalf("provision quota counter = %v, want %v", got, before+1)
	}
	events := auditEvents(t, buf)
	if findAudit(events, "aggregate.quota_exceeded", "denied") == nil {
		t.Fatalf("missing quota_exceeded audit: %v", events)
	}
	if findAudit(events, "aggregate.provision", "failure") == nil {
		t.Fatalf("missing provision failure audit on quota: %v", events)
	}
}

func TestProvisionMetricsAndAuditCapacity(t *testing.T) {
	m := metrics.Default()
	before := testutil.ToFloat64(m.ProvisionTotal.WithLabelValues("capacity"))
	store := &fakeStore{
		agentBinding: domain.Binding{ClusterID: "substrate", Atespace: "space", CredentialRef: "vela"},
		claims:       []domain.AggregateClaim{{Outcome: domain.AggregateClaimClaimed}},
	}
	logger, buf := jsonLogger()
	provisioner := testProvisioner(store, &fakeAte{createErr: ateapi.ErrCapacity}, &fakeProber{})
	provisioner.Logger = logger
	if _, err := provisioner.EnsureAggregateBinding(context.Background(), "acme", uuid.New(), "default"); !errors.Is(err, ErrProvisionFailed) {
		t.Fatalf("error = %v", err)
	}
	if got := testutil.ToFloat64(m.ProvisionTotal.WithLabelValues("capacity")); got != before+1 {
		t.Fatalf("provision capacity counter = %v, want %v", got, before+1)
	}
	events := auditEvents(t, buf)
	if findAudit(events, "aggregate.capacity_exhausted", "failure") == nil {
		t.Fatalf("missing capacity_exhausted audit: %v", events)
	}
}

func TestResumeMetricsAndAudit(t *testing.T) {
	m := metrics.Default()
	beforeSuccess := testutil.ToFloat64(m.AggregateResumeTotal.WithLabelValues("success"))
	bindingID := uuid.New()
	tenantID, agentID, store, ate, prober, _ := suspendedFixture(t, bindingID)
	logger, buf := jsonLogger()
	provisioner := testProvisioner(store, ate, prober)
	provisioner.Logger = logger
	if _, err := provisioner.EnsureAggregateBinding(context.Background(), tenantID, agentID, "default"); err != nil {
		t.Fatal(err)
	}
	if got := testutil.ToFloat64(m.AggregateResumeTotal.WithLabelValues("success")); got != beforeSuccess+1 {
		t.Fatalf("resume success counter = %v, want %v", got, beforeSuccess+1)
	}
	if findAudit(auditEvents(t, buf), "aggregate.resume", "success") == nil {
		t.Fatalf("missing resume success audit: %v", auditEvents(t, buf))
	}

	beforeCapacity := testutil.ToFloat64(m.AggregateResumeTotal.WithLabelValues("capacity"))
	bindingID = uuid.New()
	tenantID, agentID, store, ate, _, _ = suspendedFixture(t, bindingID)
	ate.resumeErr = ateapi.ErrCapacity
	logger, buf = jsonLogger()
	provisioner = testProvisioner(store, ate, &fakeProber{binding: domain.Binding{ActorUID: "uid-1", HarnessID: "harness-1"}})
	provisioner.Logger = logger
	if _, err := provisioner.EnsureAggregateBinding(context.Background(), tenantID, agentID, "default"); !errors.Is(err, ErrProvisionFailed) {
		t.Fatalf("error = %v", err)
	}
	if got := testutil.ToFloat64(m.AggregateResumeTotal.WithLabelValues("capacity")); got != beforeCapacity+1 {
		t.Fatalf("resume capacity counter = %v, want %v", got, beforeCapacity+1)
	}
	events := auditEvents(t, buf)
	if findAudit(events, "aggregate.capacity_exhausted", "failure") == nil ||
		findAudit(events, "aggregate.resume", "failure") == nil {
		t.Fatalf("missing resume capacity audits: %v", events)
	}
}

func TestMaintainerMetricsAndAudit(t *testing.T) {
	m := metrics.Default()
	beforeReclaim := testutil.ToFloat64(m.ProvisioningReclaimed)
	beforeEgress := testutil.ToFloat64(m.AggregateEgressUpdateTotal.WithLabelValues("success"))
	beforeSuspend := testutil.ToFloat64(m.AggregateSuspendTotal.WithLabelValues("success"))

	bindingID := uuid.New()
	tenantID := "acme"
	agentID := uuid.New()
	actorName := domain.DedicatedActorName("substrate", "space", tenantID, agentID, "default")
	binding := domain.Binding{
		ID: bindingID, TenantID: tenantID, AgentID: agentID, AggregateID: "default",
		ClusterID: "substrate", Atespace: "space", ActorName: actorName,
		ActorUID: "uid-1", HarnessID: "harness-1", CredentialRef: "vela",
	}
	record := domain.AggregateBindingRecord{
		TenantID: tenantID, AgentID: agentID, AggregateID: "default",
		State: "suspended", ActiveBindingID: &bindingID, DesiredActorName: actorName,
	}
	store := &fakeMaintainerStore{
		bindings: map[uuid.UUID]domain.Binding{bindingID: binding},
		egress:   []domain.AggregateBindingRecord{record},
	}
	ate := &fakeAte{}
	logger, buf := jsonLogger()
	provisioner := testProvisioner(&fakeStore{}, ate, &fakeProber{})
	provisioner.Logger = logger
	maintainer := &Maintainer{Store: store, Provisioner: provisioner, Logger: logger}

	if count, err := maintainer.ReclaimExpiredProvisioning(context.Background()); err != nil || count != 2 {
		t.Fatalf("reclaim count=%d err=%v", count, err)
	}
	if got := testutil.ToFloat64(m.ProvisioningReclaimed); got != beforeReclaim+2 {
		t.Fatalf("reclaimed counter = %v, want %v", got, beforeReclaim+2)
	}
	if findAudit(auditEvents(t, buf), "provisioning.reclaim", "success") == nil {
		t.Fatalf("missing provisioning.reclaim audit: %v", auditEvents(t, buf))
	}
	if updated, err := maintainer.ReconcileEgress(context.Background(), 10); err != nil || updated != 1 {
		t.Fatalf("egress updated=%d err=%v", updated, err)
	}
	if got := testutil.ToFloat64(m.AggregateEgressUpdateTotal.WithLabelValues("success")); got != beforeEgress+1 {
		t.Fatalf("egress update counter = %v, want %v", got, beforeEgress+1)
	}
	entry := findAudit(auditEvents(t, buf), "aggregate.egress_update", "success")
	if entry == nil || entry["egress_template_hash"] == "" {
		t.Fatalf("missing egress_update audit: %v", auditEvents(t, buf))
	}
	// Exercise suspend metric/audit helper directly; full suspend lifecycle
	// is covered by integration tests.
	maintainer.recordSuspend(record, &bindingID, "success", nil)
	if got := testutil.ToFloat64(m.AggregateSuspendTotal.WithLabelValues("success")); got != beforeSuspend+1 {
		t.Fatalf("suspend success counter = %v, want %v", got, beforeSuspend+1)
	}
	if findAudit(auditEvents(t, buf), "aggregate.suspend", "success") == nil {
		t.Fatalf("missing suspend audit: %v", auditEvents(t, buf))
	}
	maintainer.recordSuspend(record, &bindingID, "busy", nil)
	maintainer.recordSuspend(record, &bindingID, "failed", errors.New("boom"))
	if findAudit(auditEvents(t, buf), "aggregate.suspend", "busy") == nil ||
		findAudit(auditEvents(t, buf), "aggregate.suspend", "failed") == nil {
		t.Fatalf("missing suspend busy/failed audit: %v", auditEvents(t, buf))
	}
}
