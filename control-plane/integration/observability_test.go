//go:build integration

package integration

import (
	"bytes"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/ateapi"
	"github.com/ai-hermes/vela/control-plane/internal/metrics"
	"github.com/prometheus/client_golang/prometheus/testutil"
)

func integrationJSONLogger() (*slog.Logger, *bytes.Buffer) {
	var buf bytes.Buffer
	return slog.New(slog.NewJSONHandler(&buf, nil)), &buf
}

func integrationAuditEntries(t *testing.T, buf *bytes.Buffer) []map[string]any {
	t.Helper()
	var entries []map[string]any
	for _, line := range strings.Split(strings.TrimSpace(buf.String()), "\n") {
		if line == "" {
			continue
		}
		var entry map[string]any
		if err := json.Unmarshal([]byte(line), &entry); err != nil {
			t.Fatalf("invalid log line %q: %v", line, err)
		}
		if entry["audit"] == true {
			entries = append(entries, entry)
		}
	}
	return entries
}

func findIntegrationAudit(entries []map[string]any, event, result string) map[string]any {
	for _, entry := range entries {
		if entry["audit_event"] == event && entry["audit_result"] == result {
			return entry
		}
	}
	return nil
}

func TestObservabilityProvisionMetricsAndAudit(t *testing.T) {
	env := newPhase2Env(t, 1)
	logger, buf := integrationJSONLogger()
	env.provisioner.Logger = logger
	m := metrics.Default()

	beforeSuccess := testutil.ToFloat64(m.ProvisionTotal.WithLabelValues("success"))
	agent := env.registerDedicated(t, "obs-dedicated")
	env.createRequest(t, agent, "obs-success", "agg-a")
	if got := testutil.ToFloat64(m.ProvisionTotal.WithLabelValues("success")); got != beforeSuccess+1 {
		t.Fatalf("provision success counter = %v, want %v", got, beforeSuccess+1)
	}
	if findIntegrationAudit(integrationAuditEntries(t, buf), "aggregate.provision", "success") == nil {
		t.Fatalf("missing provision success audit: %v", integrationAuditEntries(t, buf))
	}

	beforeQuota := testutil.ToFloat64(m.ProvisionTotal.WithLabelValues("quota"))
	call(t, env.server.URL, "POST", "/v1/agents/"+agent.Agent.ID.String()+"/requests", testAPIToken,
		map[string]string{"requestId": "obs-quota", "prompt": "hello", "aggregateId": "agg-b"}, 503, nil)
	if got := testutil.ToFloat64(m.ProvisionTotal.WithLabelValues("quota")); got != beforeQuota+1 {
		t.Fatalf("provision quota counter = %v, want %v", got, beforeQuota+1)
	}
	entries := integrationAuditEntries(t, buf)
	if findIntegrationAudit(entries, "aggregate.quota_exceeded", "denied") == nil ||
		findIntegrationAudit(entries, "aggregate.provision", "failure") == nil {
		t.Fatalf("missing quota audit events: %v", entries)
	}

	beforeCapacity := testutil.ToFloat64(m.ProvisionTotal.WithLabelValues("capacity"))
	env.ate.setCreateErr(ateapi.ErrCapacity)
	capacityAgent := env.registerDedicated(t, "obs-capacity")
	call(t, env.server.URL, "POST", "/v1/agents/"+capacityAgent.Agent.ID.String()+"/requests", testAPIToken,
		map[string]string{"requestId": "obs-capacity", "prompt": "hello", "aggregateId": "agg-c"}, 503, nil)
	if got := testutil.ToFloat64(m.ProvisionTotal.WithLabelValues("capacity")); got != beforeCapacity+1 {
		t.Fatalf("provision capacity counter = %v, want %v", got, beforeCapacity+1)
	}
	entries = integrationAuditEntries(t, buf)
	if findIntegrationAudit(entries, "aggregate.capacity_exhausted", "failure") == nil {
		t.Fatalf("missing capacity audit events: %v", entries)
	}

	res, err := http.Get(env.server.URL + "/metrics")
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	body, err := io.ReadAll(res.Body)
	if err != nil {
		t.Fatal(err)
	}
	if res.StatusCode != http.StatusOK {
		t.Fatalf("GET /metrics status = %d", res.StatusCode)
	}
	text := string(body)
	for _, want := range []string{
		"vela_http_requests_total",
		"vela_sse_connections_active",
		`vela_provision_total{outcome="quota"}`,
		`vela_provision_total{outcome="capacity"}`,
		`vela_provision_total{outcome="success"}`,
	} {
		if !strings.Contains(text, want) {
			t.Errorf("/metrics output missing %q", want)
		}
	}
}

func TestObservabilityLifecycleMetrics(t *testing.T) {
	env := newPhase2Env(t, 0)
	logger, buf := integrationJSONLogger()
	env.provisioner.Logger = logger
	m := metrics.Default()
	agent := env.registerDedicated(t, "obs-lifecycle")
	first := env.createRequest(t, agent, "life-1", "agg-life")
	env.completeRequest(t, first.ID)
	env.ageAggregate(t, agent.Agent.ID, "agg-life", 20*time.Minute)
	maintainer := env.maintainer(10 * time.Minute)
	maintainer.Logger = logger

	beforeSuspend := testutil.ToFloat64(m.AggregateSuspendTotal.WithLabelValues("success"))
	count, err := maintainer.SuspendIdle(env.ctx, 10)
	if err != nil || count != 1 {
		t.Fatalf("SuspendIdle count=%d err=%v", count, err)
	}
	if got := testutil.ToFloat64(m.AggregateSuspendTotal.WithLabelValues("success")); got != beforeSuspend+1 {
		t.Fatalf("suspend success counter = %v, want %v", got, beforeSuspend+1)
	}
	if findIntegrationAudit(integrationAuditEntries(t, buf), "aggregate.suspend", "success") == nil {
		t.Fatalf("missing suspend audit: %v", integrationAuditEntries(t, buf))
	}

	beforeResume := testutil.ToFloat64(m.AggregateResumeTotal.WithLabelValues("success"))
	env.createRequest(t, agent, "life-2", "agg-life")
	if got := testutil.ToFloat64(m.AggregateResumeTotal.WithLabelValues("success")); got != beforeResume+1 {
		t.Fatalf("resume success counter = %v, want %v", got, beforeResume+1)
	}
	if findIntegrationAudit(integrationAuditEntries(t, buf), "aggregate.resume", "success") == nil {
		t.Fatalf("missing resume audit: %v", integrationAuditEntries(t, buf))
	}

	beforeEgress := testutil.ToFloat64(m.AggregateEgressUpdateTotal.WithLabelValues("success"))
	profile := env.profiles["substrate"]
	profile.EgressRules = phase2EgressRules("other-host.vela-runtime.svc.cluster.local")
	env.profiles["substrate"] = profile
	updated, err := maintainer.ReconcileEgress(env.ctx, 10)
	if err != nil || updated != 1 {
		t.Fatalf("ReconcileEgress updated=%d err=%v", updated, err)
	}
	if got := testutil.ToFloat64(m.AggregateEgressUpdateTotal.WithLabelValues("success")); got != beforeEgress+1 {
		t.Fatalf("egress update success counter = %v, want %v", got, beforeEgress+1)
	}
	entry := findIntegrationAudit(integrationAuditEntries(t, buf), "aggregate.egress_update", "success")
	if entry == nil || entry["egress_template_hash"] == "" {
		t.Fatalf("missing egress audit: %v", integrationAuditEntries(t, buf))
	}
}
