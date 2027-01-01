package worker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/actor"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/ai-hermes/vela/control-plane/internal/metrics"
	"github.com/ai-hermes/vela/control-plane/internal/store"
	"github.com/ai-hermes/vela/control-plane/internal/stream"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

const (
	defaultMaxAttempts = 5
	defaultRetryBase   = 2 * time.Second
	defaultRetryMax    = time.Minute
	retryNotice        = "dispatch deferred; retrying the pinned Actor"
)

var errBudgetAdmissionUnavailable = errors.New("budgeted dispatch awaiting pricing snapshot support")

type DispatchStore interface {
	GetRequestByID(context.Context, uuid.UUID) (domain.Request, error)
	GetRequestRunBudgetMode(context.Context, uuid.UUID) (string, error)
	GetRequestConfigPin(context.Context, uuid.UUID) (*domain.ConfigReference, error)
	GetRequestToolCallPin(context.Context, uuid.UUID) (*domain.ToolCallRequestPin, error)
	GetBinding(context.Context, uuid.UUID) (domain.Binding, error)
	MarkAdmitted(context.Context, uuid.UUID, int64) error
	RecordDispatchFailure(context.Context, domain.Request, string, time.Time) (int, error)
	DeferDispatch(context.Context, domain.Request, time.Time) (bool, error)
	SettleRequest(context.Context, domain.SettleRequestInput) error
}

const dispatchClaimTTL = 2 * time.Minute

type dispatchClaimStore interface {
	ClaimDispatch(context.Context, domain.Request, domain.Binding, string, time.Duration) (store.DispatchClaim, error)
	DispatchClaimCurrent(context.Context, store.DispatchClaim) (bool, error)
	UpdateClaimedDispatch(context.Context, store.DispatchClaim, int64) (bool, error)
	ReleaseDispatchClaim(context.Context, store.DispatchClaim) (bool, error)
}

// DedicatedResumer resumes suspended per-aggregate Actors before dispatch.
// Provisioner implements it; shared Agents never call it.
type DedicatedResumer interface {
	ResumeAggregate(ctx context.Context, tenantID string, agentID uuid.UUID, aggregateID string) error
	RecoverAggregate(ctx context.Context, tenantID string, agentID uuid.UUID, aggregateID string) error
}

type DispatchStream interface {
	Read(context.Context, time.Duration, int64) ([]stream.Message, error)
	Claim(context.Context, time.Duration, string, int64) ([]stream.Message, string, error)
	Ack(context.Context, string) error
}

type Dispatcher struct {
	Store       DispatchStore
	Stream      DispatchStream
	Resolver    actor.RequestResolver
	Resumer     DedicatedResumer
	MinIdle     time.Duration
	Logger      *slog.Logger
	MaxAttempts int
	RetryBase   time.Duration
	RetryMax    time.Duration
	Now         func() time.Time
}

func (d *Dispatcher) Run(ctx context.Context) error {
	claimStart := "0-0"
	for {
		messages, next, err := d.Stream.Claim(ctx, d.MinIdle, claimStart, 20)
		if err != nil && ctx.Err() == nil {
			d.Logger.Error("claim pending messages", "error", err)
		} else {
			d.processBatch(ctx, messages)
			claimStart = next
			if claimStart == "0-0" {
				claimStart = "0-0"
			}
		}
		messages, err = d.Stream.Read(ctx, time.Second, 20)
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			d.Logger.Error("read stream", "error", err)
			continue
		}
		d.processBatch(ctx, messages)
		if ctx.Err() != nil {
			return nil
		}
	}
}

func (d *Dispatcher) processBatch(ctx context.Context, messages []stream.Message) {
	var wg sync.WaitGroup
	slots := make(chan struct{}, 4)
	for _, message := range messages {
		select {
		case slots <- struct{}{}:
		case <-ctx.Done():
			wg.Wait()
			return
		}
		wg.Add(1)
		go func(message stream.Message) {
			defer wg.Done()
			defer func() { <-slots }()
			d.process(ctx, message)
		}(message)
	}
	wg.Wait()
}

func (d *Dispatcher) process(ctx context.Context, message stream.Message) {
	idText, ok := stringValue(message.Values["aggregate_id"])
	if !ok {
		d.Logger.Error("stream message has no aggregate_id", "message_id", message.ID)
		d.ack(ctx, message.ID, d.Logger, "ack malformed message")
		return
	}
	id, err := uuid.Parse(idText)
	if err != nil {
		d.Logger.Error("stream message has invalid aggregate_id", "message_id", message.ID, "error", err)
		d.ack(ctx, message.ID, d.Logger, "ack malformed message")
		return
	}
	request, err := d.Store.GetRequestByID(ctx, id)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			d.Logger.Error("stream message references missing request", "request_id", id, "message_id", message.ID)
			d.ack(ctx, message.ID, d.Logger, "ack missing request message")
			return
		}
		d.Logger.Error("load request", "request_id", id, "error", err)
		return
	}
	if request.Status == "admitted" || request.Status == "completed" || request.Status == "failed" {
		d.ack(ctx, message.ID, d.Logger, "ack already admitted request")
		return
	}
	if request.Status != "queued" {
		d.Logger.Warn("request is not dispatchable", "request_id", id, "status", request.Status)
		return
	}
	if request.CancelRequestedAt != nil {
		d.Logger.Info("skipping queued request with cancel intent", "request_id", id)
		d.ack(ctx, message.ID, d.Logger, "ack cancelled request")
		return
	}
	if request.DispatchNextAttemptAt != nil && d.now().Before(*request.DispatchNextAttemptAt) {
		return
	}
	metrics.IncDispatchAttempt()
	binding, err := d.Store.GetBinding(ctx, request.BindingID)
	if err != nil {
		d.recordError(ctx, message, request, "resolve", fmt.Errorf("load pinned binding: %w", err))
		return
	}
	if err := actor.CheckPinnedBinding(request, binding); err != nil {
		d.recordError(ctx, message, request, "resolve", err)
		return
	}
	dedicated := binding.AggregateID != ""
	canWake := dedicated && d.Resumer != nil
	logger := d.Logger.With("tenant_id", request.TenantID, "agent_id", request.AgentID,
		"binding_id", request.BindingID, "request_id", request.ID)
	claims, claimed := d.Store.(dispatchClaimStore)
	claimed = claimed && dedicated
	var claim store.DispatchClaim
	recover := func() error {
		if recoverer, ok := d.Resumer.(interface {
			RecoverWithDispatchClaim(context.Context, string, uuid.UUID, string, *store.DispatchClaim) error
		}); claimed && ok {
			return recoverer.RecoverWithDispatchClaim(ctx, request.TenantID, request.AgentID, binding.AggregateID, &claim)
		}
		return d.Resumer.RecoverAggregate(ctx, request.TenantID, request.AgentID, binding.AggregateID)
	}
	submitStarted := false
	canCall := func() bool {
		if !claimed {
			return true
		}
		ok, err := claims.DispatchClaimCurrent(ctx, claim)
		if err != nil {
			logger.Warn("validate dispatch claim", "error", err)
		}
		return ok && err == nil && ctx.Err() == nil
	}
	if dedicated {
		logger = logger.With("aggregate_id", binding.AggregateID)
		if d.skipEmergencyDispatch(ctx, request, message.ID, logger) {
			return
		}
		if claimed {
			version := ""
			if profiles, ok := d.Resolver.(interface{ SubstrateVersion(string) string }); ok {
				version = profiles.SubstrateVersion(binding.ClusterID)
			}
			budget := time.Now().Add(dispatchClaimTTL - time.Second)
			claim, err = claims.ClaimDispatch(ctx, request, binding, version, dispatchClaimTTL)
			if err != nil {
				if errors.Is(err, store.ErrDispatchConfigNotMounted) || errors.Is(err, domain.ErrAggregateStateChanged) {
					err = domain.ErrAggregateConfigSwitching
				}
				if !errors.Is(err, pgx.ErrNoRows) && !d.deferFencedDispatch(ctx, request, logger, err) {
					logger.Warn("claim dedicated dispatch", "error", err)
				}
				return
			}
			cleanupParent := context.WithoutCancel(ctx)
			defer func() {
				if !submitStarted {
					cleanup, cancel := context.WithTimeout(cleanupParent, 5*time.Second)
					defer cancel()
					if _, err := claims.ReleaseDispatchClaim(cleanup, claim); err != nil {
						logger.Warn("release dispatch claim", "error", err)
					}
				}
			}()
			work, cancel := context.WithDeadline(ctx, budget)
			defer cancel()
			ctx = work
		}
		if !canCall() {
			return
		}
		if _, ok := d.Store.(AggregateFenceStore); ok {
			if err := fenceDedicatedAggregate(ctx, d.Store, d.Resumer, request, binding, true); err != nil {
				if d.deferFencedDispatch(ctx, request, logger, err) {
					return
				}
				logger.Warn("aggregate fence before dispatch", "error", err)
				d.recordError(ctx, message, request, "resume", fmt.Errorf("aggregate fence: %w", err))
				return
			}
		} else if canWake {
			if err := d.Resumer.ResumeAggregate(ctx, request.TenantID, request.AgentID, binding.AggregateID); err != nil {
				if d.deferFencedDispatch(ctx, request, logger, err) {
					return
				}
				logger.Warn("resume dedicated actor before dispatch", "error", err)
				d.recordError(ctx, message, request, "resume", fmt.Errorf("resume dedicated actor: %w", err))
				return
			}
		}
	}
	runtime, err := d.Resolver.Resolve(ctx, request)
	if err != nil {
		d.recordError(ctx, message, request, "resolve", fmt.Errorf("resolve pinned route: %w", err))
		return
	}
	if !canCall() {
		return
	}
	if readyErr := runtime.Ready(ctx); readyErr != nil {
		if errors.Is(readyErr, actor.ErrHarnessConflict) {
			// A harness mismatch is permanent for this Agent/Actor pair: do not
			// recreate the Actor or burn retry attempts on it.
			d.recordError(ctx, message, request, "harness", readyErr)
			return
		}
		if canWake {
			if !canCall() || d.skipEmergencyDispatch(ctx, request, message.ID, logger) {
				return
			}
			if recoverErr := recover(); recoverErr == nil {
				if !canCall() || d.skipEmergencyDispatch(ctx, request, message.ID, logger) {
					return
				}
				readyErr = runtime.Ready(ctx)
			} else if d.deferFencedDispatch(ctx, request, logger, recoverErr) {
				return
			} else {
				logger.Warn("recover dedicated actor after readiness failure", "error", recoverErr)
				readyErr = fmt.Errorf("%w; resume fallback: %w", readyErr, recoverErr)
			}
		}
		if readyErr != nil {
			d.recordError(ctx, message, request, "ready", fmt.Errorf("actor ready: %w", readyErr))
			return
		}
	}
	budgetMode, err := d.Store.GetRequestRunBudgetMode(ctx, id)
	if err != nil {
		d.recordError(ctx, message, request, "other", fmt.Errorf("read pinned run budget mode: %w", err))
		return
	}
	config := claim.Config
	if !claimed {
		config, err = d.Store.GetRequestConfigPin(ctx, id)
		if err != nil {
			d.recordError(ctx, message, request, "other", err)
			return
		}
	}
	// Re-read under the dispatcher's current state right before Submit so a
	// cancel intent recorded while the Actor was waking prevents dispatch.
	current, err := d.Store.GetRequestByID(ctx, id)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			d.Logger.Error("request disappeared before dispatch", "request_id", id)
			d.ack(ctx, message.ID, d.Logger, "ack missing request message")
			return
		}
		d.Logger.Error("reload request before dispatch", "request_id", id, "error", err)
		return
	}
	if current.Status != "queued" || current.CancelRequestedAt != nil {
		d.Logger.Info("request is no longer dispatchable", "request_id", id,
			"status", current.Status, "cancel_requested", current.CancelRequestedAt != nil)
		d.ack(ctx, message.ID, d.Logger, "ack cancelled request")
		return
	}
	if current.DispatchAttempts != request.DispatchAttempts ||
		(current.DispatchNextAttemptAt == nil) != (request.DispatchNextAttemptAt == nil) {
		return
	}
	if next := current.DispatchNextAttemptAt; next != nil &&
		(!next.Equal(*request.DispatchNextAttemptAt) || d.now().Before(*next)) {
		return
	}
	if err := actor.CheckPinnedBinding(current, binding); err != nil {
		d.recordError(ctx, message, current, "resolve", err)
		return
	}
	if budgetMode != "" {
		d.gateBudgetedDispatch(ctx, message, current, runtime, budgetMode, logger)
		return
	}
	toolCallPin, err := d.Store.GetRequestToolCallPin(ctx, id)
	if err != nil {
		d.recordError(ctx, message, request, "other", fmt.Errorf("read tool.call pin: %w", err))
		return
	}
	if toolCallPin != nil && d.gateToolCallDispatch(ctx, message, current, runtime, logger) {
		return
	}
	begin := func() bool {
		if !claimed {
			return d.beginDispatch(ctx, current, binding, message.ID, logger)
		}
		if !canCall() || d.skipEmergencyDispatch(ctx, request, message.ID, logger) {
			return false
		}
		ok, err := claims.UpdateClaimedDispatch(ctx, claim, 0)
		if err != nil {
			logger.Warn("record possible Submit", "error", err)
		}
		submitStarted = submitStarted || ok
		return ok && err == nil && ctx.Err() == nil
	}
	if !begin() {
		return
	}
	if binding.AggregateID != "" {
		reporter, ok := runtime.(interface{ ClaimMissingSubmissionIdentityWarning() bool })
		if ok && reporter.ClaimMissingSubmissionIdentityWarning() {
			logger.Warn("dedicated actor lacks submissionIdentity capability; continuing admission")
		}
	}
	input := actor.SubmitRequest{
		RequestID: current.RequestID, Prompt: current.Prompt, AggregateID: current.AggregateID,
		TenantID: binding.TenantID, AgentID: binding.AgentID, Config: config,
	}
	submission, err := runtime.Submit(ctx, input)
	if err != nil && canWake {
		if !begin() {
			return
		}
		if recoverErr := recover(); recoverErr == nil {
			if !begin() {
				return
			}
			submission, err = runtime.Submit(ctx, input)
		} else if d.deferFencedDispatch(ctx, current, logger, recoverErr) {
			return
		} else {
			logger.Warn("recover dedicated actor after admission failure", "error", recoverErr)
		}
	}
	if err != nil {
		if claimed {
			logger.Warn("dedicated Submit outcome is unknown", "error", err)
		} else {
			d.recordError(ctx, message, request, "admission", fmt.Errorf("actor admission: %w", err))
		}
		return
	}
	if claimed {
		ok, err := claims.UpdateClaimedDispatch(ctx, claim, submission.SubmissionID)
		if err != nil || !ok {
			logger.Warn("record claimed admission", "error", err)
			return
		}
	} else if err := d.Store.MarkAdmitted(ctx, id, submission.SubmissionID); err != nil {
		if d.handleAdmissionRace(ctx, runtime, id, message, submission, logger) {
			return
		}
		d.recordError(ctx, message, request, "other", fmt.Errorf("record admission: %w", err))
		return
	}
	if dedicated {
		if touchErr := touchAggregateAfterSuccess(ctx, d.Store, request, binding); touchErr != nil {
			logger.Warn("refresh aggregate activity after admission", "error", touchErr)
		}
	}
	if err := d.Stream.Ack(ctx, message.ID); err != nil {
		logger.Error("ack admitted request", "submission_id", submission.SubmissionID, "error", err)
	}
}

func (d *Dispatcher) deferFencedDispatch(ctx context.Context, request domain.Request, logger *slog.Logger, cause error) bool {
	if !IsAggregateDeferred(cause) {
		return false
	}
	next := d.now().Add(d.backoff(request.DispatchAttempts + 1))
	deferred, err := d.Store.DeferDispatch(ctx, request, next)
	if err != nil {
		logger.Error("defer dispatch while aggregate fence settles", "error", err)
	} else if deferred {
		logger.Info("dispatch deferred while dedicated aggregate fence settles", "next_attempt_at", next)
		reason := "suspending"
		if errors.Is(cause, domain.ErrAggregateConfigSwitching) {
			reason = "config_switching"
		}
		metrics.IncDispatchDeferred(reason)
	}
	return true
}

func (d *Dispatcher) gateBudgetedDispatch(ctx context.Context, message stream.Message, request domain.Request,
	runtime actor.Runtime, mode string, logger *slog.Logger) {
	provider, ok := runtime.(capabilitiesRuntime)
	if !ok {
		d.recordError(ctx, message, request, "ready", errors.New("actor runtime does not expose capabilities"))
		return
	}
	capabilities, err := provider.Capabilities(ctx)
	if err != nil {
		d.recordError(ctx, message, request, "ready", fmt.Errorf("probe actor run budget capability: %w", err))
		return
	}
	if d.skipEmergencyDispatch(ctx, request, message.ID, logger) {
		return
	}
	if capabilities.Features.SupportsRunBudget(mode) {
		// A budgeted request can only be submitted with its pinned budget
		// and pricing snapshot. That admission path is added with D5.
		d.recordError(ctx, message, request, "admission", errBudgetAdmissionUnavailable)
		return
	}
	metrics.IncDispatchFailure("admission")
	d.failUnsupportedBudget(ctx, message, request, logger)
}

func (d *Dispatcher) failUnsupportedBudget(ctx context.Context, message stream.Message, request domain.Request, logger *slog.Logger) {
	if err := d.Store.SettleRequest(ctx, domain.SettleRequestInput{
		ID: request.ID, Status: "failed", OnlyQueued: true,
		Result: json.RawMessage(`{"status":"actor_failed","reason":"budget_unsupported"}`),
	}); err != nil {
		logger.Error("settle request with unsupported actor budget", "error", err)
		return
	}
	d.ack(ctx, message.ID, logger, "ack unsupported budget request")
}

// gateToolCallDispatch fails closed before admission when the request carries
// an admission-pinned tool.call subscription but the resolved runtime does not
// declare the measured toolCallPolicy + toolPolicy + verify capability set
// (D7 A). A pinned request must never be silently dispatched as if it had no
// hook; it settles with a bounded failure until a compatible binding exists.
// It returns true when the gate handled the request (bounded failure or
// deferred retry) and false to proceed with admission.
func (d *Dispatcher) gateToolCallDispatch(ctx context.Context, message stream.Message, request domain.Request,
	runtime actor.Runtime, logger *slog.Logger) bool {
	provider, ok := runtime.(capabilitiesRuntime)
	if !ok {
		d.recordError(ctx, message, request, "ready", errors.New("actor runtime does not expose capabilities"))
		return true
	}
	capabilities, err := provider.Capabilities(ctx)
	if err != nil {
		d.recordError(ctx, message, request, "ready", fmt.Errorf("probe actor tool.call policy capability: %w", err))
		return true
	}
	if d.skipEmergencyDispatch(ctx, request, message.ID, logger) {
		return true
	}
	if capabilities.Features.SupportsToolCallPolicy() {
		return false
	}
	metrics.IncDispatchFailure("admission")
	d.failUnsupportedToolCallPolicy(ctx, message, request, logger)
	return true
}

func (d *Dispatcher) failUnsupportedToolCallPolicy(ctx context.Context, message stream.Message, request domain.Request, logger *slog.Logger) {
	if err := d.Store.SettleRequest(ctx, domain.SettleRequestInput{
		ID: request.ID, Status: "failed", OnlyQueued: true,
		Result: json.RawMessage(`{"status":"actor_failed","reason":"tool_call_policy_unsupported"}`),
	}); err != nil {
		logger.Error("settle request with unsupported tool.call policy actor", "error", err)
		return
	}
	d.ack(ctx, message.ID, logger, "ack unsupported tool.call policy request")
}

func (d *Dispatcher) skipEmergencyDispatch(ctx context.Context, request domain.Request, messageID string, logger *slog.Logger) bool {
	emergency, ok := d.Store.(interface {
		EmergencyCancellationPending(context.Context, domain.Request) (bool, error)
	})
	if !ok {
		return false
	}
	covered, err := emergency.EmergencyCancellationPending(ctx, request)
	if err != nil {
		logger.Error("check emergency cutoff before dedicated Actor operation", "error", err)
		return true
	}
	if covered {
		d.ack(ctx, messageID, logger, "ack request covered by emergency cutoff")
	}
	return covered
}

func (d *Dispatcher) beginDispatch(ctx context.Context, request domain.Request, binding domain.Binding, messageID string, logger *slog.Logger) bool {
	emergency, ok := d.Store.(interface {
		BeginEmergencyAwareDispatch(context.Context, domain.Request, bool) (bool, error)
	})
	if !ok {
		return true
	}
	allowed, err := emergency.BeginEmergencyAwareDispatch(ctx, request, binding.AggregateID != "")
	if err != nil {
		logger.Error("check emergency cutoff before dispatch", "error", err)
		return false
	}
	if !allowed {
		d.ack(ctx, messageID, logger, "ack request blocked before dispatch")
	}
	return allowed
}

// handleAdmissionRace handles a failed MarkAdmitted after the Actor already
// accepted a submission. If the request became terminal or received cancel
// intent while Submit was in flight, the new runtime run is cancelled
// best-effort and the stream message is ACKed so no orphan run remains.
func (d *Dispatcher) handleAdmissionRace(ctx context.Context, runtime actor.Runtime,
	id uuid.UUID, message stream.Message, submission actor.Submission, logger *slog.Logger) bool {
	current, err := d.Store.GetRequestByID(ctx, id)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			d.cancelOrphanRuntime(ctx, runtime, submission.SubmissionID, "dispatch_cancelled", logger)
			logger.Warn("request disappeared during dispatch; cancelled orphan runtime run",
				"submission_id", submission.SubmissionID)
			d.ack(ctx, message.ID, d.Logger, "ack cancelled raced request")
			return true
		}
		return false
	}
	if current.Status == "admitted" && current.ActorSubmissionID != nil &&
		*current.ActorSubmissionID == submission.SubmissionID {
		d.ack(ctx, message.ID, d.Logger, "ack admitted raced request")
		return true
	}
	if current.Status != "completed" && current.Status != "failed" && current.CancelRequestedAt == nil {
		return false
	}
	reason := "dispatch_cancelled"
	if current.CancelReason != nil && *current.CancelReason != "" {
		reason = *current.CancelReason
	}
	d.cancelOrphanRuntime(ctx, runtime, submission.SubmissionID, reason, logger)
	logger.Warn("admission race with terminal/cancel intent; cancelled orphan runtime run",
		"status", current.Status, "cancel_requested", current.CancelRequestedAt != nil,
		"submission_id", submission.SubmissionID)
	d.ack(ctx, message.ID, d.Logger, "ack cancelled raced request")
	return true
}

func (d *Dispatcher) cancelOrphanRuntime(ctx context.Context, runtime actor.Runtime,
	submissionID int64, reason string, logger *slog.Logger) {
	cancelRuntime, ok := runtime.(actor.CancelRuntime)
	if !ok {
		logger.Warn("resolved runtime does not expose cancel for orphan run", "submission_id", submissionID)
		return
	}
	runes := []rune(reason)
	if len(runes) > 200 {
		reason = string(runes[:200])
	}
	const maxAttempts = 3
	var lastErr error
	for attempt := 1; attempt <= maxAttempts; attempt++ {
		if _, err := cancelRuntime.Cancel(ctx, submissionID, reason); err == nil {
			return
		} else {
			lastErr = err
		}
		if attempt == maxAttempts || ctx.Err() != nil {
			break
		}
		timer := time.NewTimer(time.Duration(attempt) * 100 * time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
			logger.Warn("cancel of orphan runtime run interrupted", "submission_id", submissionID, "attempt", attempt, "error", lastErr)
			return
		case <-timer.C:
		}
	}
	if ctx.Err() == nil {
		logger.Warn("cancel of orphan runtime run failed after retries", "submission_id", submissionID,
			"attempts", maxAttempts, "error", lastErr)
	}
}

func (d *Dispatcher) recordError(ctx context.Context, message stream.Message, request domain.Request, reason string, err error) {
	metrics.IncDispatchFailure(reason)
	var permanentMessage string
	var mismatch actor.BindingMismatchError
	switch {
	case errors.Is(err, actor.ErrHarnessConflict):
		permanentMessage = actor.ErrHarnessConflict.Error()
	case errors.As(err, &mismatch):
		permanentMessage = mismatch.Error()
	}
	if permanentMessage != "" {
		d.Logger.Warn("dispatch failed permanently", "request_id", request.ID,
			"tenant_id", request.TenantID, "agent_id", request.AgentID, "binding_id", request.BindingID, "error", err)
		if failErr := d.Store.SettleRequest(ctx, domain.SettleRequestInput{
			ID: request.ID, Status: "failed", LastError: permanentMessage, OnlyQueued: true,
		}); failErr != nil {
			d.Logger.Error("mark mismatched request failed", "request_id", request.ID, "error", failErr)
			return
		}
		d.ack(ctx, message.ID, d.Logger, "ack failed request")
		return
	}
	d.Logger.Warn("dispatch deferred", "request_id", request.ID, "tenant_id", request.TenantID,
		"agent_id", request.AgentID, "binding_id", request.BindingID, "error", err)
	maxAttempts := d.maxAttempts()
	// lastError is exposed by tenant GET/SSE. Detailed transport errors can
	// include router addresses; retain those only in operator logs.
	nextAttemptAt := d.now().Add(d.backoff(request.DispatchAttempts + 1))
	attempts, storeErr := d.Store.RecordDispatchFailure(ctx, request, retryNotice, nextAttemptAt)
	if storeErr != nil {
		if errors.Is(storeErr, pgx.ErrNoRows) {
			// The request may still be queued with a new retry schedule. Keep
			// this message pending in case it is the only surviving delivery.
			return
		}
		d.Logger.Error("record dispatch failure", "request_id", request.ID, "error", storeErr)
		return
	}
	if attempts >= maxAttempts {
		if errors.Is(err, errBudgetAdmissionUnavailable) {
			d.failUnsupportedBudget(ctx, message, request, d.Logger)
			return
		}
		reason := fmt.Sprintf("dispatch failed after %d attempts; the pinned Actor is unavailable", attempts)
		if failErr := d.Store.SettleRequest(ctx, domain.SettleRequestInput{
			ID: request.ID, Status: "failed", LastError: reason, OnlyQueued: true,
		}); failErr != nil {
			d.Logger.Error("mark queued request failed", "request_id", request.ID, "error", failErr)
			return
		}
		d.Logger.Warn("dispatch failed permanently", "request_id", request.ID, "attempts", attempts)
		d.ack(ctx, message.ID, d.Logger, "ack failed request")
		return
	}
	metrics.IncDispatchDeferred(reason)
}

func (d *Dispatcher) ack(ctx context.Context, id string, logger *slog.Logger, event string) {
	if err := d.Stream.Ack(ctx, id); err != nil {
		logger.Error(event, "message_id", id, "error", err)
	}
}

func (d *Dispatcher) now() time.Time {
	if d.Now != nil {
		return d.Now()
	}
	return time.Now()
}

func (d *Dispatcher) maxAttempts() int {
	if d.MaxAttempts > 0 {
		return d.MaxAttempts
	}
	return defaultMaxAttempts
}

func (d *Dispatcher) backoff(attempts int) time.Duration {
	base := d.RetryBase
	if base <= 0 {
		base = defaultRetryBase
	}
	limit := d.RetryMax
	if limit <= 0 {
		limit = defaultRetryMax
	}
	if limit < base {
		limit = base
	}
	delay := base
	for i := 1; i < attempts; i++ {
		if delay >= limit/2 {
			return limit
		}
		delay *= 2
	}
	if delay > limit {
		return limit
	}
	return delay
}

func stringValue(value any) (string, bool) {
	switch value := value.(type) {
	case string:
		return value, true
	case []byte:
		return string(value), true
	case json.Number:
		return value.String(), true
	default:
		return "", false
	}
}
