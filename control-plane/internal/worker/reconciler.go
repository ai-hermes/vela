package worker

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"sync"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/actor"
	"github.com/ai-hermes/vela/control-plane/internal/audit"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/ai-hermes/vela/control-plane/internal/metrics"
	"github.com/google/uuid"
)

type ReconcileStore interface {
	ListAdmitted(context.Context, uuid.UUID, int) ([]domain.Request, error)
	ObserveRequest(context.Context, domain.RequestObservation) (domain.ObservationResult, error)
	StageRequestSettlement(context.Context, domain.SettleRequestInput, time.Duration) error
	SettleRequestWithHarvest(context.Context, domain.SettleRequestInput, json.RawMessage) error
}

// Lifecycle runs the dedicated-actor phase 2 maintenance tasks. Each method
// is independent so one failing task never blocks the others.
type Lifecycle interface {
	ReclaimExpiredProvisioning(context.Context) (int, error)
	ReclaimExpiredSuspending(context.Context) (int, error)
	RetryFailed(context.Context, int) (int, error)
	SuspendIdle(context.Context, int) (int, error)
	ReconcileEgress(context.Context, int) (int, error)
	ReconcileIdentity(context.Context, int) (int, error)
	DeleteIdle(context.Context, int) (int, error)
}

const (
	// defaultNotFoundLimit bounds consecutive "unknown submission" answers
	// before a request is failed. An admitted submission is durable, so a
	// repeated miss means the Actor lost it (restored snapshot, recreated
	// schema), not that it is still in flight.
	defaultNotFoundLimit = 3
	// maxTrackedNotFound caps the per-request miss counters. Overflowing it
	// only resets counters, which delays a failure instead of hiding one.
	maxTrackedNotFound = 4096
	// maxReasonLength bounds the Actor-supplied reason stored for tenants.
	maxReasonLength = 128
)

type Reconciler struct {
	Canceler  *Canceler
	Store     ReconcileStore
	Resolver  actor.RequestResolver
	Lifecycle Lifecycle
	Config    *ConfigReconciler
	ToolCalls *ToolCallEvaluator
	Interval  time.Duration
	Logger    *slog.Logger
	// HarvestTimeout bounds all harvest steps for one request.
	HarvestTimeout time.Duration
	// HarvestSteps mirrors the harvester pipeline. Direct failure paths use it
	// to record every step as unavailable when the Actor cannot be reached.
	HarvestSteps []HarvestStep
	// NotFoundLimit overrides defaultNotFoundLimit when positive.
	NotFoundLimit int

	cursor   uuid.UUID
	mu       sync.Mutex
	notFound map[uuid.UUID]int
}

func (r *Reconciler) Run(ctx context.Context) error {
	// A persisted approval wait remains evaluable while the Actor is asleep.
	if r.ToolCalls != nil {
		evaluated := make(chan struct{})
		go func() {
			defer close(evaluated)
			r.ToolCalls.run(ctx, r.Interval, r.Logger)
		}()
		defer func() { <-evaluated }()
	}
	timer := time.NewTimer(0)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-timer.C:
			r.once(ctx)
			timer.Reset(r.Interval)
		}
	}
}

func (r *Reconciler) once(ctx context.Context) {
	if err := r.replayDispatch(ctx); err != nil {
		r.Logger.Error("reconcile unknown Submit", "error", err)
	}
	r.reconcileAdmitted(ctx)
	r.runLifecycle(ctx)
	if r.Config != nil {
		if err := r.Config.Reconcile(ctx); err != nil {
			r.Logger.Error("scan config assignments", "error", err)
		}
	}
}

func (r *Reconciler) runLifecycle(ctx context.Context) {
	if r.Lifecycle == nil {
		return
	}
	logger := r.Logger
	if logger == nil {
		logger = slog.Default()
	}
	if count, err := r.Lifecycle.ReclaimExpiredProvisioning(ctx); err != nil {
		logger.Error("reclaim expired provisioning leases", "error", err)
	} else if count > 0 {
		logger.Info("reclaimed expired provisioning leases", "count", count)
	}
	if count, err := r.Lifecycle.ReclaimExpiredSuspending(ctx); err != nil {
		logger.Error("reclaim expired suspending leases", "error", err)
	} else if count > 0 {
		logger.Info("reclaimed expired suspending leases", "count", count)
	}
	if count, err := r.Lifecycle.RetryFailed(ctx, 20); err != nil {
		logger.Error("retry failed dedicated aggregates", "error", err)
	} else if count > 0 {
		logger.Info("retried failed dedicated aggregates", "count", count)
	}
	if count, err := r.Lifecycle.SuspendIdle(ctx, 20); err != nil {
		logger.Error("suspend idle dedicated actors", "error", err)
	} else if count > 0 {
		logger.Info("suspended idle dedicated actors", "count", count)
	}
	if count, err := r.Lifecycle.ReconcileEgress(ctx, 20); err != nil {
		logger.Error("reconcile dedicated actor egress templates", "error", err)
	} else if count > 0 {
		logger.Info("updated dedicated actor egress policies", "count", count)
	}
	if recovery, ok := r.Lifecycle.(interface {
		ReconcileRecovery(context.Context, int) error
	}); ok {
		if err := recovery.ReconcileRecovery(ctx, 20); err != nil {
			logger.Error("scan expired aggregate recoveries", "error", err)
		}
	}
	if count, err := r.Lifecycle.ReconcileIdentity(ctx, 20); err != nil {
		logger.Error("reconcile dedicated actor identities", "error", err)
	} else if count > 0 {
		logger.Info("marked lost dedicated actors failed", "count", count)
	}
	if count, err := r.Lifecycle.DeleteIdle(ctx, 20); err != nil {
		logger.Error("delete idle dedicated aggregates", "error", err)
	} else if count > 0 {
		logger.Info("deleted idle dedicated aggregates", "count", count)
	}
}

func (r *Reconciler) reconcileAdmitted(ctx context.Context) {
	requests, err := r.Store.ListAdmitted(ctx, r.cursor, 100)
	if err != nil {
		r.Logger.Error("list admitted requests", "error", err)
		return
	}
	if len(requests) == 0 {
		r.cursor = uuid.Nil
		return
	}
	r.cursor = requests[len(requests)-1].ID
	groups := make(map[uuid.UUID][]domain.Request)
	for _, req := range requests {
		groups[req.BindingID] = append(groups[req.BindingID], req)
	}
	var wg sync.WaitGroup
	slots := make(chan struct{}, 4)
	for _, group := range groups {
		select {
		case slots <- struct{}{}:
		case <-ctx.Done():
			wg.Wait()
			return
		}
		wg.Add(1)
		go func(group []domain.Request) {
			defer wg.Done()
			defer func() { <-slots }()
			r.reconcileGroup(ctx, group)
		}(group)
	}
	wg.Wait()
}

type aggregateBindingGetter interface {
	GetAggregateBinding(context.Context, string, uuid.UUID, string) (domain.AggregateBindingRecord, error)
}

func (r *Reconciler) reconcileGroup(ctx context.Context, requests []domain.Request) {
	first := requests[0]
	logger := r.Logger.With("tenant_id", first.TenantID, "agent_id", first.AgentID, "binding_id", first.BindingID)
	// R1: while a dedicated aggregate is suspending/suspended, interrupted
	// requests are waiting for an input and must not be polled (or woken by a
	// grouped Ready call). Delivery/cancel workers are the only wake source.
	if getter, ok := r.Store.(aggregateBindingGetter); ok {
		record, stateErr := getter.GetAggregateBinding(ctx, first.TenantID, first.AgentID, first.AggregateID)
		pinned := stateErr == nil && record.ActiveBindingID != nil && *record.ActiveBindingID == first.BindingID
		if pinned && record.State == "config_switching" {
			return
		}
		if pinned && (record.State == "suspending" || record.State == "suspended") {
			kept := requests[:0]
			for _, request := range requests {
				if request.RuntimeState == "interrupted" {
					continue
				}
				kept = append(kept, request)
			}
			if len(kept) == 0 {
				return
			}
			requests = kept
		}
	}
	runtime, err := r.Resolver.Resolve(ctx, first)
	if err != nil {
		logger.Warn("resolve reconciliation route", "error", err)
		return
	}
	if err := runtime.Ready(ctx); err != nil {
		if errors.Is(err, actor.ErrHarnessConflict) {
			// Permanent for this Agent/Actor pair: fail every admitted request in
			// the group instead of leaving them stuck behind a broken Actor.
			logger.Warn("actor harness mismatch; failing admitted requests", "error", err)
			result := json.RawMessage(`{"status":"actor_failed","reason":"actor harness does not match the registered harnessAdapter"}`)
			for _, request := range requests {
				if request.ActorSubmissionID == nil {
					continue
				}
				r.fail(ctx, logger, request, result, "actor harness does not match the registered harnessAdapter")
				r.forget(request.ID)
			}
			return
		}
		logger.Warn("wake actor before reconciliation", "error", err)
		return
	}
	for _, request := range requests {
		if request.ActorSubmissionID == nil {
			continue
		}
		result, status, err := runtime.Query(ctx, *request.ActorSubmissionID)
		if err != nil {
			if errors.Is(err, actor.ErrSubmissionNotFound) {
				// One lost submission must not stall the rest of this binding.
				if r.noteNotFound(request.ID) {
					logger.Warn("actor lost the submission; failing the request",
						"request_id", request.ID, "submission_id", *request.ActorSubmissionID)
					r.fail(ctx, logger, request,
						json.RawMessage(`{"status":"unknown_submission"}`),
						"actor no longer has this submission")
					r.forget(request.ID)
					continue
				}
				logger.Warn("actor does not know the submission yet",
					"request_id", request.ID, "submission_id", *request.ActorSubmissionID)
				continue
			}
			if errors.Is(err, actor.ErrResponseTooLarge) {
				// An oversize body is a property of this submission's stored
				// result, not of the Actor connection: waiting cannot shrink it.
				// Fail terminally here so the rest of the binding still advances.
				logger.Warn("actor response exceeds the configured limit; failing the request",
					"request_id", request.ID, "submission_id", *request.ActorSubmissionID, "error", err)
				r.fail(ctx, logger, request,
					json.RawMessage(`{"status":"actor_failed","reason":"actor response exceeded limit"}`),
					"actor response exceeded limit")
				r.forget(request.ID)
				continue
			}
			logger.Warn("query actor submission", "request_id", request.ID, "error", err)
			// Transport or unavailable Actor: do not spend one full timeout per
			// request on a broken Actor. The scan cursor still advances, so
			// other routes cannot starve.
			return
		}
		r.forget(request.ID)
		switch status {
		case "done":
			r.stage(ctx, logger, request, domain.SettleRequestInput{
				ID: request.ID, Status: "completed", Result: result,
			})
		case "unanswered":
			// Terminal in the Actor: this submission can never receive an answer.
			sanitized, message := unanswered(result)
			logger.Warn("actor submission is unanswered", "request_id", request.ID, "reason", message)
			r.stage(ctx, logger, request, domain.SettleRequestInput{
				ID: request.ID, Status: "failed", Result: sanitized, LastError: message,
			})
		case "failed":
			r.stage(ctx, logger, request, domain.SettleRequestInput{
				ID: request.ID, Status: "failed", Result: result, LastError: "actor submission failed",
			})
		default:
			// Non-terminal (queued/placed/interrupted/etc.): mirror pendingInputs
			// and runtime state before deciding to keep waiting.
			r.observe(ctx, logger, request, result)
		}
	}
	if r.Config != nil && first.AggregateID != "" {
		ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
		defer cancel()
		if err := r.Config.Store.ObserveConfigChildren(ctx, first.BindingID, func(id int64) bool {
			_, status, err := runtime.Query(ctx, id)
			return err == nil && (status == "done" || status == "failed" || status == "unanswered")
		}); err != nil {
			logger.Warn("observe config child submissions", "error", err)
		}
	}
}

func (r *Reconciler) fail(ctx context.Context, logger *slog.Logger, request domain.Request, result json.RawMessage, message string) {
	if err := r.Store.SettleRequestWithHarvest(ctx, domain.SettleRequestInput{
		ID: request.ID, Status: "failed", Result: result, LastError: message,
	}, UnavailableHarvest(r.HarvestSteps)); err != nil {
		if errors.Is(err, domain.ErrHarvestPending) {
			// A harvest worker owns this request; it will settle after the
			// steps finish or the deadline passes.
			logger.Info("request harvest already owns terminal transition",
				"request_id", request.ID)
			return
		}
		logger.Error("mark request failed", "request_id", request.ID, "error", err)
	} else {
		metrics.IncRequestTerminal("failed")
	}
}

// stage records a terminal runtime observation for the harvest worker. An
// active aggregate keeps the request admitted until the worker settles it.
// If suspension already won, the store instead settles directly with
// unavailable harvest so the observation cannot stall behind inactive polling.
func (r *Reconciler) stage(ctx context.Context, logger *slog.Logger, request domain.Request, input domain.SettleRequestInput) {
	if err := r.Store.StageRequestSettlement(ctx, input, r.harvestTimeout()); err != nil {
		if errors.Is(err, domain.ErrHarvestPending) {
			logger.Info("request harvest already staged", "request_id", request.ID)
			return
		}
		if !errors.Is(err, domain.ErrAggregateConfigSwitching) {
			logger.Error("stage request settlement", "request_id", request.ID, "error", err)
		}
	}
}

func (r *Reconciler) harvestTimeout() time.Duration {
	if r.HarvestTimeout <= 0 {
		return 120 * time.Second
	}
	return r.HarvestTimeout
}

func (r *Reconciler) observe(ctx context.Context, logger *slog.Logger, request domain.Request, raw json.RawMessage) {
	if request.ActorSubmissionID == nil {
		return
	}
	var view struct {
		Status        string                `json:"status"`
		State         string                `json:"state"`
		PendingInputs []domain.PendingInput `json:"pendingInputs"`
	}
	if err := json.Unmarshal(raw, &view); err != nil {
		logger.Warn("decode runtime observation", "request_id", request.ID, "error", err)
		return
	}
	// GET /submissions/:id exposes an optional state only for non-terminal
	// submissions (v2 §4.1). Cache only that explicit value; when omitted the
	// store writes NULL (unknown), never inferring from pendingInputs or v1
	// status values such as "placed" (Q9/K).
	runtimeState := ""
	switch view.State {
	case "running", "waiting", "interrupted":
		runtimeState = view.State
	}
	result, err := r.Store.ObserveRequest(ctx, domain.RequestObservation{
		RequestID: request.ID, SubmissionID: *request.ActorSubmissionID,
		IssuedAt: request.IssuedAt, RuntimeState: runtimeState,
		PendingInputs: view.PendingInputs,
		UsageTokens:   domain.TokenUsage(raw),
	})
	if err != nil {
		var lineageErr *domain.SubagentLineageError
		if errors.As(err, &lineageErr) {
			attrs := requestWaitAuditAttrs(request, lineageErr.WaitID, lineageErr.PendingID)
			attrs = append(attrs, "kind", "subagent_call", "result", "lineage_mismatch", "code", "lineage_mismatch")
			if lineageErr.ExistingChildID != uuid.Nil {
				attrs = append(attrs, "existing_child_request_id", lineageErr.ExistingChildID.String())
			}
			audit.Log(logger, "request.subagent.dispatch", audit.ResultFailure, attrs...)
		}
		logger.Error("record runtime observation", "request_id", request.ID, "error", err)
		return
	}
	for _, opened := range result.Opened {
		attrs := requestWaitAuditAttrs(request, opened.ID, opened.PendingID)
		attrs = append(attrs, "kind", opened.Kind)
		if opened.Name != "" {
			attrs = append(attrs, "name", opened.Name)
		}
		audit.Log(logger, "request.wait.open", audit.ResultSuccess, attrs...)
	}
	for _, dispatched := range result.Dispatched {
		// Safe identifiers only: no call_agent prompt or arguments.
		attrs := requestWaitAuditAttrs(request, dispatched.WaitID, dispatched.PendingID)
		attrs = append(attrs,
			"child_request_id", dispatched.ChildRequestID.String(),
			"target_agent_id", dispatched.TargetAgentID.String(),
			"result", "created",
		)
		audit.Log(logger, "request.subagent.dispatch", audit.ResultSuccess, attrs...)
		metrics.IncSubagentDispatch("created")
	}
	for _, rejected := range result.Rejected {
		rejectAttrs := append(requestWaitAuditAttrs(request, rejected.WaitID, rejected.PendingID),
			"kind", rejected.Kind, "code", string(rejected.Code))
		audit.Log(logger, "request.subagent.dispatch", audit.ResultDenied,
			append(rejectAttrs, "result", "rejected")...)
		metrics.IncSubagentDispatch(string(rejected.Code))
		inputAttrs := append(requestWaitAuditAttrs(request, rejected.WaitID, rejected.PendingID),
			"kind", "error",
			"target", rejected.PendingID,
			"source", "runtime",
			"code", string(rejected.Code),
		)
		inputAttrs = appendRequestInputAttrs(inputAttrs, request)
		audit.Log(logger, "request.input", audit.ResultSuccess, inputAttrs...)
	}
	for _, unsupported := range result.Unsupported {
		attrs := append(requestWaitAuditAttrs(request, unsupported.ID, unsupported.PendingID),
			"kind", "error",
			"target", unsupported.PendingID,
			"source", "runtime",
		)
		attrs = appendRequestInputAttrs(attrs, request)
		audit.Log(logger, "request.input", audit.ResultSuccess, attrs...)
	}
}

func requestWaitAuditAttrs(request domain.Request, waitID uuid.UUID, pendingID string) []any {
	return []any{
		"tenant_id", request.TenantID,
		"agent_id", request.AgentID.String(),
		"request_id", request.ID.String(),
		"wait_id", waitID.String(),
		"pending_id", pendingID,
	}
}

func appendRequestInputAttrs(attrs []any, request domain.Request) []any {
	if request.ActorSubmissionID != nil {
		attrs = append(attrs, "submission_id", *request.ActorSubmissionID)
	}
	if request.HarnessID != "" {
		attrs = append(attrs, "actor", request.HarnessID)
	}
	return attrs
}

// noteNotFound counts consecutive unknown-submission answers for one request
// and reports whether the request exhausted its allowance. Groups reconcile
// concurrently, so the counters are guarded.
func (r *Reconciler) noteNotFound(id uuid.UUID) bool {
	limit := r.NotFoundLimit
	if limit <= 0 {
		limit = defaultNotFoundLimit
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.notFound == nil || len(r.notFound) >= maxTrackedNotFound {
		r.notFound = make(map[uuid.UUID]int)
	}
	r.notFound[id]++
	return r.notFound[id] >= limit
}

func (r *Reconciler) forget(id uuid.UUID) {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.notFound, id)
}

// unanswered reduces an Actor record to what a tenant may see. The record's
// `detail` is arbitrary Actor-side JSON and stays in operator logs only; the
// durable reason code is enough to explain the terminal state.
func unanswered(raw json.RawMessage) (json.RawMessage, string) {
	var record struct {
		Reason string `json:"reason"`
	}
	_ = json.Unmarshal(raw, &record)
	reason := record.Reason
	if reason == "" {
		reason = "unspecified"
	}
	if len(reason) > maxReasonLength {
		reason = reason[:maxReasonLength]
	}
	sanitized, err := json.Marshal(map[string]string{"status": "unanswered", "reason": reason})
	if err != nil {
		sanitized = json.RawMessage(`{"status":"unanswered"}`)
	}
	return sanitized, "actor submission unanswered: " + reason
}
