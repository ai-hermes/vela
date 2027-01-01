// Package metrics owns the control-plane Prometheus registry and its
// low-cardinality instrument definitions. It intentionally avoids tenant,
// agent, request, and aggregate identifiers as label values.
package metrics

import (
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// Histogram buckets cover typical API latencies and provisioning timings.
var defaultBuckets = []float64{0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10}

// Metrics holds one isolated Prometheus registry and its collectors.
type Metrics struct {
	Registry *prometheus.Registry

	HTTPRequests        *prometheus.CounterVec
	HTTPRequestDuration *prometheus.HistogramVec

	RequestsSubmitted      *prometheus.CounterVec
	RequestsTerminal       *prometheus.CounterVec
	TenantQuotaRejections  *prometheus.CounterVec
	RequestHarvest         *prometheus.CounterVec
	RequestHarvestDuration prometheus.Histogram
	ToolSnapshots          *prometheus.CounterVec

	DispatchAttempts       prometheus.Counter
	DispatchFailures       *prometheus.CounterVec
	DispatchDeferred       *prometheus.CounterVec
	DispatchReenqueued     prometheus.Counter
	DispatchRecoveryErrors prometheus.Counter

	WaitDeliveries *prometheus.CounterVec
	WaitTimeouts   prometheus.Counter
	WaitCancels    *prometheus.CounterVec

	SubagentDispatches      *prometheus.CounterVec
	SubagentBudgetAnomalies *prometheus.CounterVec

	TenantTokensUsed prometheus.Counter

	PolicyEvaluations *prometheus.CounterVec
	PolicyDecisions   *prometheus.CounterVec

	CallbackDeliveries       *prometheus.CounterVec
	CallbackDeliveryDuration prometheus.Histogram
	CallbackOutboxPending    prometheus.Gauge
	CallbackDeadTotal        prometheus.Counter

	AuditOutboxPending, AuditOutboxOldestAgeSeconds, AuditStorePrivilegedRuntime prometheus.Gauge
	AuditWriteFailures                                                           *prometheus.CounterVec

	ArtifactOperations *prometheus.CounterVec

	ProvisionTotal             *prometheus.CounterVec
	ProvisionDuration          prometheus.Histogram
	AggregateResumeTotal       *prometheus.CounterVec
	AggregateSuspendTotal      *prometheus.CounterVec
	AggregateEgressUpdateTotal *prometheus.CounterVec
	ProvisioningReclaimed      prometheus.Counter
	FailedRetryTotal           *prometheus.CounterVec
	AggregateDeleteTotal       *prometheus.CounterVec
	AggregateResetTotal        *prometheus.CounterVec
	AggregateLostTotal         *prometheus.CounterVec
	EmergencyStopTotal         *prometheus.CounterVec
	EmergencyOrphanActors      prometheus.Gauge

	SSEConnectionsActive prometheus.Gauge
}

// New builds a fresh registry with Go/process collectors and all Vela
// instruments. Each call is independent, which keeps tests isolated.
func New() *Metrics {
	registry := prometheus.NewRegistry()
	m := &Metrics{
		Registry: registry,
		HTTPRequests: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "vela_http_requests_total",
			Help: "Total HTTP requests handled by the control-plane API.",
		}, []string{"method", "route", "status"}),
		HTTPRequestDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "vela_http_request_duration_seconds",
			Help:    "HTTP request latency in seconds.",
			Buckets: defaultBuckets,
		}, []string{"method", "route"}),
		RequestsSubmitted: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "vela_requests_submitted_total",
			Help: "Total requests created by the API, partitioned by isolation policy.",
		}, []string{"isolation_policy"}),
		RequestsTerminal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "vela_requests_terminal_total",
			Help: "Total requests marked terminal by the reconciler.",
		}, []string{"status"}),
		TenantQuotaRejections: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "vela_tenant_quota_rejections_total",
			Help: "Total tenant quota rejections by dimension and admission origin.",
		}, []string{"quota", "origin"}),
		RequestHarvest: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "vela_request_harvest_total",
			Help: "Total request harvest step outcomes by step and low-cardinality result.",
		}, []string{"step", "result"}),
		RequestHarvestDuration: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name:    "vela_request_harvest_duration_seconds",
			Help:    "End-to-end request harvest duration in seconds.",
			Buckets: []float64{0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60, 120},
		}),
		ToolSnapshots: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "vela_tool_snapshot_total",
			Help: "Total tool-call snapshot captures by kind and low-cardinality result.",
		}, []string{"kind", "result"}),
		DispatchAttempts: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "vela_dispatch_attempts_total",
			Help: "Total dispatcher attempts to submit queued requests.",
		}),
		DispatchFailures: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "vela_dispatch_failures_total",
			Help: "Total dispatcher failures by low-cardinality reason.",
		}, []string{"reason"}),
		DispatchDeferred: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "vela_dispatch_deferred_total",
			Help: "Total dispatcher attempts deferred for retry by reason.",
		}, []string{"reason"}),
		DispatchReenqueued: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "vela_dispatch_reenqueued_total",
			Help: "Queued requests re-enqueued after detecting a missing Redis entry.",
		}),
		DispatchRecoveryErrors: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "vela_dispatch_recovery_errors_total",
			Help: "Queued dispatch recovery scans that failed.",
		}),
		WaitDeliveries: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "vela_wait_delivery_total",
			Help: "Total wait delivery attempts by low-cardinality result.",
		}, []string{"result"}),
		WaitTimeouts: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "vela_wait_timeouts_total",
			Help: "Total open waits expired by the timeout scanner.",
		}),
		WaitCancels: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "vela_wait_cancel_total",
			Help: "Total cancel-intent processing outcomes by low-cardinality result.",
		}, []string{"result"}),
		SubagentDispatches: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "vela_subagent_dispatch_total",
			Help: "Total subagent_call dispatch outcomes by low-cardinality result.",
		}, []string{"result"}),
		SubagentBudgetAnomalies: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "vela_subagent_budget_anomalies_total",
			Help: "Total subagent call-tree budget ledger anomalies by kind.",
		}, []string{"kind"}),
		TenantTokensUsed: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "vela_tenant_tokens_used_total",
			Help: "Total tokens charged to tenant daily quota ledgers.",
		}),
		PolicyEvaluations: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "vela_policy_evaluations_total",
			Help: "Total policy hook evaluations by low-cardinality outcome.",
		}, []string{"result"}),
		PolicyDecisions: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "vela_policy_decisions_total",
			Help: "Total policy decision outcomes by low-cardinality decision.",
		}, []string{"decision"}),
		CallbackDeliveries: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "vela_callback_deliveries_total",
			Help: "Total callback delivery attempts by event and low-cardinality outcome.",
		}, []string{"event", "outcome"}),
		CallbackDeliveryDuration: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name:    "vela_callback_delivery_duration_seconds",
			Help:    "Callback delivery attempt duration in seconds.",
			Buckets: []float64{0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 15, 30},
		}),
		CallbackOutboxPending: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "vela_callback_outbox_pending",
			Help: "Current number of non-terminal callback outbox rows.",
		}),
		CallbackDeadTotal: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "vela_callback_dead_total",
			Help: "Total callback deliveries moved to dead.",
		}),
		AuditOutboxPending: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "vela_audit_outbox_pending", Help: "Number of pending audit outbox rows.",
		}),
		AuditOutboxOldestAgeSeconds: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "vela_audit_outbox_oldest_age_seconds", Help: "Age of the oldest pending audit outbox row in seconds.",
		}),
		AuditStorePrivilegedRuntime: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "vela_audit_store_privileged_runtime", Help: "Whether the audit-enabled process has privileged access to audit events.",
		}),
		AuditWriteFailures: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "vela_audit_write_failures_total", Help: "Audit write failures by persistence stage.",
		}, []string{"stage"}),
		ArtifactOperations: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "vela_artifact_operations_total",
			Help: "Total artifact API operations by low-cardinality operation and result.",
		}, []string{"operation", "result"}),
		ProvisionTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "vela_provision_total",
			Help: "Total dedicated actor provisioning outcomes.",
		}, []string{"outcome"}),
		ProvisionDuration: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name:    "vela_provision_duration_seconds",
			Help:    "End-to-end dedicated actor provisioning duration in seconds.",
			Buckets: defaultBuckets,
		}),
		AggregateResumeTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "vela_aggregate_resume_total",
			Help: "Total dedicated aggregate resume outcomes.",
		}, []string{"outcome"}),
		AggregateSuspendTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "vela_aggregate_suspend_total",
			Help: "Total dedicated aggregate suspend outcomes.",
		}, []string{"outcome"}),
		AggregateEgressUpdateTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "vela_aggregate_egress_update_total",
			Help: "Total dedicated aggregate egress policy update outcomes.",
		}, []string{"outcome"}),
		ProvisioningReclaimed: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "vela_provisioning_reclaimed_total",
			Help: "Total expired dedicated provisioning leases reclaimed.",
		}),
		FailedRetryTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "vela_failed_retry_total",
			Help: "Total automatic retries of failed dedicated aggregates.",
		}, []string{"outcome"}),
		AggregateDeleteTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "vela_aggregate_delete_total",
			Help: "Total automatic dedicated aggregate deletion outcomes.",
		}, []string{"outcome"}),
		AggregateResetTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "vela_aggregate_reset_total",
			Help: "Total manual dedicated aggregate reset and emergency force-reset outcomes.",
		}, []string{"outcome"}),
		AggregateLostTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "vela_aggregate_lost_total",
			Help: "Total dedicated aggregate actor loss/drift detections by reason.",
		}, []string{"reason"}),
		EmergencyStopTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "vela_emergency_stop_total",
			Help: "Total dedicated aggregate emergency stop outcomes.",
		}, []string{"outcome"}),
		EmergencyOrphanActors: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "vela_emergency_orphan_actors",
			Help: "Current number of force-reset dedicated Actors awaiting confirmed deletion.",
		}),
		SSEConnectionsActive: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "vela_sse_connections_active",
			Help: "Current number of active SSE progress streams.",
		}),
	}
	registry.MustRegister(
		collectors.NewGoCollector(),
		collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
		m.HTTPRequests,
		m.HTTPRequestDuration,
		m.RequestsSubmitted,
		m.RequestsTerminal,
		m.TenantQuotaRejections,
		m.RequestHarvest,
		m.RequestHarvestDuration,
		m.ToolSnapshots,
		m.DispatchAttempts,
		m.DispatchFailures,
		m.DispatchDeferred,
		m.DispatchReenqueued,
		m.DispatchRecoveryErrors,
		m.WaitDeliveries,
		m.WaitTimeouts,
		m.WaitCancels,
		m.SubagentDispatches,
		m.SubagentBudgetAnomalies,
		m.TenantTokensUsed,
		m.PolicyEvaluations,
		m.PolicyDecisions,
		m.CallbackDeliveries,
		m.CallbackDeliveryDuration,
		m.CallbackOutboxPending,
		m.CallbackDeadTotal,
		m.AuditOutboxPending, m.AuditOutboxOldestAgeSeconds, m.AuditStorePrivilegedRuntime, m.AuditWriteFailures,
		m.ArtifactOperations,
		m.ProvisionTotal,
		m.ProvisionDuration,
		m.AggregateResumeTotal,
		m.AggregateSuspendTotal,
		m.AggregateEgressUpdateTotal,
		m.ProvisioningReclaimed,
		m.FailedRetryTotal,
		m.AggregateDeleteTotal,
		m.AggregateResetTotal,
		m.AggregateLostTotal,
		m.EmergencyStopTotal,
		m.EmergencyOrphanActors,
		m.SSEConnectionsActive,
	)
	m.initSeries()
	return m
}

// initSeries materializes the finite label sets at zero so a scrape always
// exposes every documented metric, including before the first event.
func (m *Metrics) initSeries() {
	for _, stage := range []string{"runtime_journal", "control_outbox", "ledger"} {
		m.AuditWriteFailures.WithLabelValues(stage)
	}
	for _, route := range []string{"/healthz", "/metrics"} {
		m.HTTPRequests.WithLabelValues("GET", route, "200")
		m.HTTPRequestDuration.WithLabelValues("GET", route)
	}
	for _, policy := range []string{"shared", "dedicated"} {
		m.RequestsSubmitted.WithLabelValues(policy)
	}
	for _, status := range []string{"completed", "failed"} {
		m.RequestsTerminal.WithLabelValues(status)
	}
	for _, quota := range []string{"concurrent", "rpm", "daily_tokens"} {
		for _, origin := range []string{"tenant", "subagent"} {
			m.TenantQuotaRejections.WithLabelValues(quota, origin)
		}
	}
	for _, reason := range []string{"resolve", "ready", "admission", "resume", "other"} {
		m.DispatchFailures.WithLabelValues(reason)
		m.DispatchDeferred.WithLabelValues(reason)
	}
	for _, result := range []string{"accepted", "retry", "void", "cleared"} {
		m.WaitDeliveries.WithLabelValues(result)
	}
	for _, result := range []string{"cancelled", "accepted", "retry", "unconfirmed"} {
		m.WaitCancels.WithLabelValues(result)
	}
	for _, result := range []string{"created", "forbidden", "cycle", "depth_exceeded", "budget_exceeded", "quota_exceeded"} {
		m.SubagentDispatches.WithLabelValues(result)
	}
	for _, result := range []string{"allow", "deny", "pending", "error", "timeout"} {
		m.PolicyEvaluations.WithLabelValues(result)
	}
	for _, decision := range []string{"allow", "deny", "timeout", "rejected"} {
		m.PolicyDecisions.WithLabelValues(decision)
	}
	for _, event := range []string{"request.completed", "request.failed", "request.waiting"} {
		for _, outcome := range []string{"delivered", "retry", "dead"} {
			m.CallbackDeliveries.WithLabelValues(event, outcome)
		}
	}
	for _, operation := range []string{"create", "get", "list", "upload", "download_url", "download", "delete"} {
		for _, result := range []string{"success", "error", "denied", "expired", "conflict"} {
			m.ArtifactOperations.WithLabelValues(operation, result)
		}
	}
	for _, outcome := range []string{"success", "failed", "quota", "capacity", "timeout"} {
		m.ProvisionTotal.WithLabelValues(outcome)
	}
	for _, outcome := range []string{"success", "failed", "capacity"} {
		m.AggregateResumeTotal.WithLabelValues(outcome)
	}
	for _, outcome := range []string{"success", "busy", "failed"} {
		m.AggregateSuspendTotal.WithLabelValues(outcome)
		m.AggregateEgressUpdateTotal.WithLabelValues(outcome)
	}
	for _, outcome := range []string{"success", "failed", "skipped"} {
		m.FailedRetryTotal.WithLabelValues(outcome)
	}
	for _, outcome := range []string{"success", "failed", "not_found"} {
		m.AggregateDeleteTotal.WithLabelValues(outcome)
	}
	for _, outcome := range []string{"success", "failed"} {
		m.AggregateResetTotal.WithLabelValues(outcome)
	}
	for _, reason := range []string{"not_found", "uid_drift"} {
		m.AggregateLostTotal.WithLabelValues(reason)
	}
	for _, outcome := range []string{"success", "failed"} {
		m.EmergencyStopTotal.WithLabelValues(outcome)
	}
}

func AddAuditWriteFailures(stage string, delta int64) {
	Default().AuditWriteFailures.WithLabelValues(stage).Add(float64(delta))
}

// Handler returns the Prometheus text exposition handler for this registry.
func (m *Metrics) Handler() http.Handler {
	return promhttp.HandlerFor(m.Registry, promhttp.HandlerOpts{})
}

// Gatherer returns the registry as a prometheus.Gatherer.
func (m *Metrics) Gatherer() prometheus.Gatherer { return m.Registry }

var (
	defaultOnce sync.Once
	defaultM    *Metrics
)

// Default returns the process-wide metrics singleton used by background
// workers and package-level helpers.
func Default() *Metrics {
	defaultOnce.Do(func() { defaultM = New() })
	return defaultM
}

// Handler exposes the default registry.
func Handler() http.Handler { return Default().Handler() }

// GinMiddleware records HTTP request count and latency using the matched
// route template (never raw paths with identifiers). Unmatched requests are
// normalized to "unmatched".
func (m *Metrics) GinMiddleware() gin.HandlerFunc {
	return func(c *gin.Context) {
		start := time.Now()
		c.Next()
		route := c.FullPath()
		if route == "" {
			route = "unmatched"
		}
		m.ObserveHTTP(c.Request.Method, route, c.Writer.Status(), time.Since(start))
	}
}

// ObserveHTTP records one HTTP request using normalized label values.
func (m *Metrics) ObserveHTTP(method, route string, status int, duration time.Duration) {
	if route == "" {
		route = "unmatched"
	}
	if status == 0 {
		status = http.StatusOK
	}
	method = normalizeMethod(method)
	statusLabel := strconv.Itoa(status)
	m.HTTPRequests.WithLabelValues(method, route, statusLabel).Inc()
	m.HTTPRequestDuration.WithLabelValues(method, route).Observe(duration.Seconds())
}

func normalizeMethod(method string) string {
	switch strings.ToUpper(method) {
	case http.MethodGet, http.MethodPost, http.MethodPut, http.MethodPatch, http.MethodDelete, http.MethodHead, http.MethodOptions:
		return strings.ToUpper(method)
	default:
		return "OTHER"
	}
}

func normalizeOneOf(value string, allowed ...string) string {
	for _, candidate := range allowed {
		if value == candidate {
			return value
		}
	}
	return "other"
}

// Package-level helpers instrument background components with the default
// registry. API handlers use the injected *Metrics when provided.

func IncRequestSubmitted(isolationPolicy string) {
	Default().RequestsSubmitted.WithLabelValues(normalizeOneOf(isolationPolicy, "shared", "dedicated")).Inc()
}

func IncRequestTerminal(status string) {
	Default().RequestsTerminal.WithLabelValues(normalizeOneOf(status, "completed", "failed")).Inc()
}

func IncTenantQuotaRejection(quota, origin string) {
	Default().TenantQuotaRejections.WithLabelValues(
		normalizeOneOf(quota, "concurrent", "rpm", "daily_tokens"),
		normalizeOneOf(origin, "tenant", "subagent"),
	).Inc()
}

func IncRequestHarvest(step, result string) {
	Default().RequestHarvest.WithLabelValues(step, normalizeOneOf(result,
		"complete", "truncated", "unavailable", "none", "partial")).Inc()
}

func ObserveRequestHarvestDuration(seconds float64) {
	Default().RequestHarvestDuration.Observe(seconds)
}

func IncToolSnapshot(kind, result string) {
	Default().ToolSnapshots.WithLabelValues(
		normalizeOneOf(kind, "suspend", "final"),
		normalizeOneOf(result, "ok", "truncated", "stale", "unavailable", "failed"),
	).Inc()
}

func IncDispatchAttempt() { Default().DispatchAttempts.Inc() }

func IncDispatchFailure(reason string) {
	Default().DispatchFailures.WithLabelValues(normalizeOneOf(reason, "resolve", "ready", "admission", "resume", "other")).Inc()
}

func IncDispatchDeferred(reason string) {
	Default().DispatchDeferred.WithLabelValues(normalizeOneOf(reason, "resolve", "ready", "admission", "resume", "other")).Inc()
}

func IncWaitDelivery(result string) {
	Default().WaitDeliveries.WithLabelValues(normalizeOneOf(result, "accepted", "retry", "void", "cleared")).Inc()
}

func IncWaitTimeout() { Default().WaitTimeouts.Inc() }

func IncWaitCancel(result string) {
	Default().WaitCancels.WithLabelValues(normalizeOneOf(result, "cancelled", "accepted", "retry", "unconfirmed")).Inc()
}

func IncSubagentBudgetAnomaly(kind string) {
	Default().SubagentBudgetAnomalies.WithLabelValues(kind).Inc()
}

func IncSubagentDispatch(result string) {
	Default().SubagentDispatches.WithLabelValues(normalizeOneOf(result,
		"created", "forbidden", "cycle", "depth_exceeded", "budget_exceeded", "quota_exceeded")).Inc()
}

// AddTenantTokensUsed records tokens committed to a tenant daily ledger. The
// caller must invoke it only after the charging transaction commits so a
// retried or rolled-back transaction never publishes phantom usage.
func AddTenantTokensUsed(tokens int64) {
	if tokens > 0 {
		Default().TenantTokensUsed.Add(float64(tokens))
	}
}

func IncPolicyEvaluation(result string) {
	Default().PolicyEvaluations.WithLabelValues(normalizeOneOf(result, "allow", "deny", "pending", "error", "timeout")).Inc()
}

func IncPolicyDecision(decision string) {
	Default().PolicyDecisions.WithLabelValues(normalizeOneOf(decision, "allow", "deny", "timeout", "rejected")).Inc()
}

func IncCallbackDelivery(event, outcome string) {
	Default().CallbackDeliveries.WithLabelValues(
		normalizeOneOf(event, "request.completed", "request.failed", "request.waiting"),
		normalizeOneOf(outcome, "delivered", "retry", "dead"),
	).Inc()
}

func ObserveCallbackDeliveryDuration(duration time.Duration) {
	Default().CallbackDeliveryDuration.Observe(duration.Seconds())
}

func SetCallbackOutboxPending(count int) {
	if count < 0 {
		count = 0
	}
	Default().CallbackOutboxPending.Set(float64(count))
}

func IncCallbackDead() { Default().CallbackDeadTotal.Inc() }

func IncArtifactOperation(operation, result string) {
	Default().ArtifactOperations.WithLabelValues(
		normalizeOneOf(operation, "create", "get", "list", "upload", "download_url", "download", "delete"),
		normalizeOneOf(result, "success", "error", "denied", "expired", "conflict"),
	).Inc()
}

func ObserveProvision(outcome string, duration time.Duration) {
	m := Default()
	m.ProvisionTotal.WithLabelValues(normalizeOneOf(outcome, "success", "failed", "quota", "capacity", "timeout")).Inc()
	m.ProvisionDuration.Observe(duration.Seconds())
}

func IncAggregateResume(outcome string) {
	Default().AggregateResumeTotal.WithLabelValues(normalizeOneOf(outcome, "success", "failed", "capacity")).Inc()
}

func IncAggregateSuspend(outcome string) {
	Default().AggregateSuspendTotal.WithLabelValues(normalizeOneOf(outcome, "success", "busy", "failed")).Inc()
}

func IncAggregateEgressUpdate(outcome string) {
	Default().AggregateEgressUpdateTotal.WithLabelValues(normalizeOneOf(outcome, "success", "busy", "failed")).Inc()
}

func AddProvisioningReclaimed(count int) {
	if count > 0 {
		Default().ProvisioningReclaimed.Add(float64(count))
	}
}

func IncFailedRetry(outcome string) {
	Default().FailedRetryTotal.WithLabelValues(normalizeOneOf(outcome, "success", "failed", "skipped")).Inc()
}

func IncAggregateDelete(outcome string) {
	Default().AggregateDeleteTotal.WithLabelValues(normalizeOneOf(outcome, "success", "failed", "not_found")).Inc()
}

func IncAggregateReset(outcome string) {
	Default().AggregateResetTotal.WithLabelValues(normalizeOneOf(outcome, "success", "failed")).Inc()
}

func IncAggregateLost(reason string) {
	Default().AggregateLostTotal.WithLabelValues(normalizeOneOf(reason, "not_found", "uid_drift")).Inc()
}

func IncEmergencyStop(outcome string) {
	Default().EmergencyStopTotal.WithLabelValues(normalizeOneOf(outcome, "success", "failed")).Inc()
}

func SetEmergencyOrphanActors(count int64) {
	if count < 0 {
		count = 0
	}
	Default().EmergencyOrphanActors.Set(float64(count))
}

func IncSSEConnectionsActive() { Default().SSEConnectionsActive.Inc() }
func DecSSEConnectionsActive() { Default().SSEConnectionsActive.Dec() }
