package metrics

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/prometheus/client_golang/prometheus/testutil"
)

func scrape(t *testing.T, m *Metrics) (int, string, string) {
	t.Helper()
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	m.Handler().ServeHTTP(rec, req)
	return rec.Code, rec.Header().Get("Content-Type"), rec.Body.String()
}

func TestHandlerExposesRegistry(t *testing.T) {
	m := New()
	code, contentType, body := scrape(t, m)
	if code != http.StatusOK {
		t.Fatalf("status = %d", code)
	}
	if !strings.Contains(contentType, "text/plain") {
		t.Fatalf("content-type = %q", contentType)
	}
	for _, name := range []string{
		"vela_http_requests_total",
		"vela_http_request_duration_seconds",
		"vela_requests_submitted_total",
		"vela_requests_terminal_total",
		"vela_tenant_quota_rejections_total",
		"vela_dispatch_attempts_total",
		"vela_dispatch_failures_total",
		"vela_dispatch_deferred_total",
		"vela_dispatch_reenqueued_total",
		"vela_dispatch_recovery_errors_total",
		"vela_wait_delivery_total",
		"vela_wait_timeouts_total",
		"vela_wait_cancel_total",
		"vela_tenant_tokens_used_total",
		"vela_policy_evaluations_total",
		"vela_policy_decisions_total",
		"vela_provision_total",
		"vela_provision_duration_seconds",
		"vela_aggregate_resume_total",
		"vela_aggregate_suspend_total",
		"vela_aggregate_egress_update_total",
		"vela_provisioning_reclaimed_total",
		"vela_failed_retry_total",
		"vela_aggregate_delete_total",
		"vela_aggregate_reset_total",
		"vela_aggregate_lost_total",
		"vela_emergency_stop_total",
		"vela_emergency_orphan_actors",
		"vela_sse_connections_active",
		"go_goroutines",
	} {
		if !strings.Contains(body, name) {
			t.Errorf("metrics output missing %s", name)
		}
	}
}

func TestGinMiddlewareNormalizesRoutes(t *testing.T) {
	gin.SetMode(gin.TestMode)
	m := New()
	router := gin.New()
	router.Use(m.GinMiddleware())
	router.GET("/v1/requests/:id", func(c *gin.Context) { c.Status(http.StatusOK) })

	uuidValue := "3f1d8e4a-6f0f-4f43-9d8f-2f7a4f3a1b2c"
	rec := httptest.NewRecorder()
	router.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/v1/requests/"+uuidValue, nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d", rec.Code)
	}
	if got := testutil.ToFloat64(m.HTTPRequests.WithLabelValues("GET", "/v1/requests/:id", "200")); got != 1 {
		t.Fatalf("matched route counter = %v, want 1", got)
	}

	rec = httptest.NewRecorder()
	router.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/no/such/"+uuidValue, nil))
	if rec.Code != http.StatusNotFound {
		t.Fatalf("unmatched status = %d", rec.Code)
	}
	if got := testutil.ToFloat64(m.HTTPRequests.WithLabelValues("GET", "unmatched", "404")); got != 1 {
		t.Fatalf("unmatched route counter = %v, want 1", got)
	}
	if got := testutil.ToFloat64(m.HTTPRequests.WithLabelValues("GET", "/v1/requests/:id", "200")); got != 1 {
		t.Fatalf("unmatched request changed matched counter: %v", got)
	}

	_, _, body := scrape(t, m)
	if strings.Contains(body, uuidValue) {
		t.Fatal("raw UUID leaked into metrics labels")
	}
	if !strings.Contains(body, `route="/v1/requests/:id"`) {
		t.Fatal("normalized route label missing")
	}
	if !strings.Contains(body, `route="unmatched"`) {
		t.Fatal("unmatched route label missing")
	}
}

func TestTenantQuotaRejectionMetric(t *testing.T) {
	m := New()
	for _, quota := range []string{"concurrent", "rpm", "daily_tokens"} {
		for _, origin := range []string{"tenant", "subagent"} {
			if got := testutil.ToFloat64(m.TenantQuotaRejections.WithLabelValues(quota, origin)); got != 0 {
				t.Fatalf("initial quota rejection series %s/%s = %v, want 0", quota, origin, got)
			}
		}
	}

	def := Default()
	beforeTenant := testutil.ToFloat64(def.TenantQuotaRejections.WithLabelValues("concurrent", "tenant"))
	IncTenantQuotaRejection("concurrent", "tenant")
	if got := testutil.ToFloat64(def.TenantQuotaRejections.WithLabelValues("concurrent", "tenant")); got != beforeTenant+1 {
		t.Fatalf("tenant quota rejection counter = %v, want %v", got, beforeTenant+1)
	}
	beforeSubagent := testutil.ToFloat64(def.TenantQuotaRejections.WithLabelValues("daily_tokens", "subagent"))
	IncTenantQuotaRejection("daily_tokens", "subagent")
	if got := testutil.ToFloat64(def.TenantQuotaRejections.WithLabelValues("daily_tokens", "subagent")); got != beforeSubagent+1 {
		t.Fatalf("subagent quota rejection counter = %v, want %v", got, beforeSubagent+1)
	}
}

func TestObserveHTTPMethodAndDuration(t *testing.T) {
	m := New()
	m.ObserveHTTP("BREW", "/custom", 0, 25*time.Millisecond)
	if got := testutil.ToFloat64(m.HTTPRequests.WithLabelValues("OTHER", "/custom", "200")); got != 1 {
		t.Fatalf("normalized method counter = %v, want 1", got)
	}
	families, err := m.Registry.Gather()
	if err != nil {
		t.Fatal(err)
	}
	found := false
	for _, family := range families {
		if family.GetName() != "vela_http_request_duration_seconds" {
			continue
		}
		for _, metric := range family.GetMetric() {
			if metric.GetHistogram().GetSampleCount() == 1 {
				found = true
			}
		}
	}
	if !found {
		t.Fatal("histogram observation was not recorded")
	}
}

func TestPackageHelpersUseDefaultRegistry(t *testing.T) {
	m := Default()
	beforeSSE := testutil.ToFloat64(m.SSEConnectionsActive)
	IncSSEConnectionsActive()
	if got := testutil.ToFloat64(m.SSEConnectionsActive); got != beforeSSE+1 {
		t.Fatalf("SSE gauge = %v, want %v", got, beforeSSE+1)
	}
	DecSSEConnectionsActive()
	if got := testutil.ToFloat64(m.SSEConnectionsActive); got != beforeSSE {
		t.Fatalf("SSE gauge after dec = %v, want %v", got, beforeSSE)
	}

	beforeSubmitted := testutil.ToFloat64(m.RequestsSubmitted.WithLabelValues("dedicated"))
	IncRequestSubmitted("dedicated")
	if got := testutil.ToFloat64(m.RequestsSubmitted.WithLabelValues("dedicated")); got != beforeSubmitted+1 {
		t.Fatalf("submitted counter = %v, want %v", got, beforeSubmitted+1)
	}
	beforeQuota := testutil.ToFloat64(m.ProvisionTotal.WithLabelValues("quota"))
	ObserveProvision("quota", time.Millisecond)
	if got := testutil.ToFloat64(m.ProvisionTotal.WithLabelValues("quota")); got != beforeQuota+1 {
		t.Fatalf("provision quota counter = %v, want %v", got, beforeQuota+1)
	}
	// Unknown label values must collapse into "other" rather than creating
	// unbounded series.
	IncDispatchFailure("tenant-specific-error")
	if got := testutil.ToFloat64(m.DispatchFailures.WithLabelValues("other")); got < 1 {
		t.Fatalf("unexpected reason did not normalize to other: %v", got)
	}
	beforeDelivery := testutil.ToFloat64(m.WaitDeliveries.WithLabelValues("accepted"))
	IncWaitDelivery("accepted")
	if got := testutil.ToFloat64(m.WaitDeliveries.WithLabelValues("accepted")); got != beforeDelivery+1 {
		t.Fatalf("wait delivery counter = %v, want %v", got, beforeDelivery+1)
	}
	IncWaitDelivery("tenant-specific")
	if got := testutil.ToFloat64(m.WaitDeliveries.WithLabelValues("other")); got < 1 {
		t.Fatalf("unexpected wait delivery result did not normalize to other: %v", got)
	}
	beforeTimeout := testutil.ToFloat64(m.WaitTimeouts)
	IncWaitTimeout()
	if got := testutil.ToFloat64(m.WaitTimeouts); got != beforeTimeout+1 {
		t.Fatalf("wait timeout counter = %v, want %v", got, beforeTimeout+1)
	}
	beforeCancel := testutil.ToFloat64(m.WaitCancels.WithLabelValues("accepted"))
	IncWaitCancel("accepted")
	if got := testutil.ToFloat64(m.WaitCancels.WithLabelValues("accepted")); got != beforeCancel+1 {
		t.Fatalf("wait cancel counter = %v, want %v", got, beforeCancel+1)
	}
}

func TestAggregatePhase3MetricsRegisteredAndNormalized(t *testing.T) {
	m := New()
	_, _, body := scrape(t, m)
	for _, want := range []string{
		`vela_aggregate_delete_total{outcome="success"} 0`,
		`vela_aggregate_delete_total{outcome="failed"} 0`,
		`vela_aggregate_delete_total{outcome="not_found"} 0`,
		`vela_aggregate_reset_total{outcome="success"} 0`,
		`vela_aggregate_reset_total{outcome="failed"} 0`,
		`vela_aggregate_lost_total{reason="not_found"} 0`,
		`vela_aggregate_lost_total{reason="uid_drift"} 0`,
		`vela_emergency_stop_total{outcome="success"} 0`,
		`vela_emergency_stop_total{outcome="failed"} 0`,
		`vela_emergency_orphan_actors 0`,
	} {
		if !strings.Contains(body, want) {
			t.Fatalf("metrics output missing %q", want)
		}
	}
	def := Default()
	beforeDelete := testutil.ToFloat64(def.AggregateDeleteTotal.WithLabelValues("not_found"))
	IncAggregateDelete("not_found")
	if got := testutil.ToFloat64(def.AggregateDeleteTotal.WithLabelValues("not_found")); got != beforeDelete+1 {
		t.Fatalf("delete not_found counter = %v", got)
	}
	beforeReset := testutil.ToFloat64(def.AggregateResetTotal.WithLabelValues("success"))
	IncAggregateReset("success")
	if got := testutil.ToFloat64(def.AggregateResetTotal.WithLabelValues("success")); got != beforeReset+1 {
		t.Fatalf("reset success counter = %v", got)
	}
	beforeLost := testutil.ToFloat64(def.AggregateLostTotal.WithLabelValues("uid_drift"))
	IncAggregateLost("uid_drift")
	if got := testutil.ToFloat64(def.AggregateLostTotal.WithLabelValues("uid_drift")); got != beforeLost+1 {
		t.Fatalf("lost uid_drift counter = %v", got)
	}
	// Unknown values collapse into other instead of creating unbounded series.
	IncAggregateLost("tenant-specific")
	if got := testutil.ToFloat64(def.AggregateLostTotal.WithLabelValues("other")); got < 1 {
		t.Fatalf("unexpected lost reason did not normalize to other: %v", got)
	}
	beforeStopFailed := testutil.ToFloat64(def.EmergencyStopTotal.WithLabelValues("failed"))
	IncEmergencyStop("failed")
	if got := testutil.ToFloat64(def.EmergencyStopTotal.WithLabelValues("failed")); got != beforeStopFailed+1 {
		t.Fatalf("emergency stop failed counter = %v, want %v", got, beforeStopFailed+1)
	}
	SetEmergencyOrphanActors(3)
	if got := testutil.ToFloat64(def.EmergencyOrphanActors); got != 3 {
		t.Fatalf("emergency orphan gauge = %v, want 3", got)
	}
}

func TestCallbackMetricsRegisteredAndNormalized(t *testing.T) {
	m := New()
	_, _, body := scrape(t, m)
	for _, want := range []string{
		"vela_callback_deliveries_total",
		"vela_callback_delivery_duration_seconds",
		"vela_callback_outbox_pending",
		"vela_callback_dead_total",
	} {
		if !strings.Contains(body, want) {
			t.Fatalf("metrics output missing %s", want)
		}
	}
	def := Default()
	beforeDelivered := testutil.ToFloat64(def.CallbackDeliveries.WithLabelValues("request.completed", "delivered"))
	IncCallbackDelivery("request.completed", "delivered")
	if got := testutil.ToFloat64(def.CallbackDeliveries.WithLabelValues("request.completed", "delivered")); got != beforeDelivered+1 {
		t.Fatalf("callback delivered counter = %v, want %v", got, beforeDelivered+1)
	}
	IncCallbackDelivery("tenant-event", "weird")
	if got := testutil.ToFloat64(def.CallbackDeliveries.WithLabelValues("other", "other")); got < 1 {
		t.Fatalf("unexpected callback labels did not normalize to other: %v", got)
	}
	ObserveCallbackDeliveryDuration(250 * time.Millisecond)
	beforeDead := testutil.ToFloat64(def.CallbackDeadTotal)
	IncCallbackDead()
	if got := testutil.ToFloat64(def.CallbackDeadTotal); got != beforeDead+1 {
		t.Fatalf("callback dead counter = %v, want %v", got, beforeDead+1)
	}
	SetCallbackOutboxPending(3)
	if got := testutil.ToFloat64(def.CallbackOutboxPending); got != 3 {
		t.Fatalf("callback outbox pending gauge = %v, want 3", got)
	}
	SetCallbackOutboxPending(-1)
	if got := testutil.ToFloat64(def.CallbackOutboxPending); got != 0 {
		t.Fatalf("negative callback outbox pending gauge = %v, want 0", got)
	}
	families, err := def.Registry.Gather()
	if err != nil {
		t.Fatal(err)
	}
	foundDuration := false
	for _, family := range families {
		if family.GetName() != "vela_callback_delivery_duration_seconds" {
			continue
		}
		for _, metric := range family.GetMetric() {
			if metric.GetHistogram().GetSampleCount() >= 1 {
				foundDuration = true
			}
		}
	}
	if !foundDuration {
		t.Fatal("callback delivery duration observation was not recorded")
	}
}

func TestTenantTokensUsedCounter(t *testing.T) {
	m := Default()
	before := testutil.ToFloat64(m.TenantTokensUsed)
	AddTenantTokensUsed(150)
	if got := testutil.ToFloat64(m.TenantTokensUsed); got != before+150 {
		t.Fatalf("tenant tokens used = %v, want %v", got, before+150)
	}
	// A rolled-back or empty charge must never move the counter.
	AddTenantTokensUsed(0)
	AddTenantTokensUsed(-25)
	if got := testutil.ToFloat64(m.TenantTokensUsed); got != before+150 {
		t.Fatalf("non-positive charge moved tenant tokens used to %v", got)
	}
}
