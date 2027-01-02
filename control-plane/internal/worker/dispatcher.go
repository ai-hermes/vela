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
	defaultMaxAttempts    = 5
	defaultRetryBase      = 2 * time.Second
	defaultRetryMax       = time.Minute
	defaultConfigWait     = 10 * time.Minute
	retryNotice           = "dispatch deferred; retrying the pinned Actor"
	configWaitFailedError = "config revision unavailable"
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
	ReleaseRejectedDispatch(context.Context, store.DispatchClaim) (bool, error)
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
	Canceler        *Canceler
	Store           DispatchStore
	Stream          DispatchStream
	Resolver        actor.RequestResolver
	Resumer         DedicatedResumer
	MinIdle         time.Duration
	Logger          *slog.Logger
	MaxAttempts     int
	RetryBase       time.Duration
	RetryMax        time.Duration
	ConfigWaitLimit time.Duration
	Now             func() time.Time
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
	toolCallPin, err := d.Store.GetRequestToolCallPin(ctx, id)
	if err != nil {
		d.recordError(ctx, message, request, "other", fmt.Errorf("read tool.call pin: %w", err))
		return
	}
	if toolCallPin != nil {
		// The admission wire and wait delivery are required before a pinned
		// request can reach Submit, regardless of the Actor's capabilities.
		logger := d.Logger.With("request_id", request.ID)
		if !d.skipEmergencyDispatch(ctx, request, message.ID, logger) {
			metrics.IncDispatchFailure("admission")
			d.failUnsupportedToolCallPolicy(ctx, message, request, logger)
		}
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
	}
	if claimed {
		version := d.substrateVersion(binding.ClusterID)
		budget := time.Now().Add(dispatchClaimTTL - time.Second)
		claim, err = claims.ClaimDispatch(ctx, request, binding, version, dispatchClaimTTL)
		switch {
		case errors.Is(err, pgx.ErrNoRows):
			if !dedicated {
				d.skipEmergencyDispatch(ctx, request, message.ID, logger)
			}
			return
		case err != nil:
			if !d.deferFencedDispatch(ctx, message, request, binding, logger, err, !submitStarted) {
				logger.Warn("claim dispatch", "error", err)
			}
			return
		default:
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
	}
	if dedicated {
		if !canCall() {
			return
		}
		if _, ok := d.Store.(AggregateFenceStore); ok {
			if err := fenceDedicatedAggregate(ctx, d.Store, d.Resumer, request, binding, true); err != nil {
				if d.deferFencedDispatch(ctx, message, request, binding, logger, err, !submitStarted) {
					return
				}
				logger.Warn("aggregate fence before dispatch", "error", err)
				d.recordError(ctx, message, request, "resume", fmt.Errorf("aggregate fence: %w", err))
				return
			}
		} else if canWake {
			if err := d.Resumer.ResumeAggregate(ctx, request.TenantID, request.AgentID, binding.AggregateID); err != nil {
				if d.deferFencedDispatch(ctx, message, request, binding, logger, err, !submitStarted) {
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
			} else if d.deferFencedDispatch(ctx, message, request, binding, logger, recoverErr, !submitStarted) {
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
	model, modelErr := resolveSubmissionModel(ctx, runtime, current)
	if modelErr != nil {
		if errors.Is(modelErr, errModelSelectionUnsupported) {
			d.failModelDispatch(ctx, message, current, claim, claimed, claims,
				"model_selection_unsupported", "model selection not supported", logger)
			return
		}
		d.recordError(ctx, message, current, "ready", modelErr)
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
		// An ambiguous authorization commit must survive for replay or lease cleanup.
		submitStarted = submitStarted || ok || err != nil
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
		TenantID: binding.TenantID, AgentID: binding.AgentID, Config: config, Model: model,
	}
	submission, err := runtime.Submit(ctx, input)
	if err != nil && !errors.Is(err, actor.ErrConfigMismatch) &&
		!errors.Is(err, actor.ErrModelNotAvailable) && !errors.Is(err, actor.ErrInvalidModel) && canWake {
		if !begin() {
			return
		}
		if recoverErr := recover(); recoverErr == nil {
			if !begin() {
				return
			}
			submission, err = runtime.Submit(ctx, input)
		} else if d.deferFencedDispatch(ctx, message, current, binding, logger, recoverErr, !submitStarted) {
			return
		} else {
			logger.Warn("recover dedicated actor after admission failure", "error", recoverErr)
		}
	}
	if err != nil {
		switch {
		case errors.Is(err, actor.ErrConfigMismatch):
			d.handleConfigMismatch(ctx, message, current, binding, claim, claimed, claims, logger)
		case errors.Is(err, actor.ErrModelNotAvailable):
			d.failModelDispatch(ctx, message, current, claim, claimed, claims,
				"model_not_available", "model not available", logger)
		case errors.Is(err, actor.ErrInvalidModel):
			d.failModelDispatch(ctx, message, current, claim, claimed, claims,
				"invalid_model", "invalid model", logger)
		case claimed:
			logger.Warn("Submit outcome is unknown", "error", err)
		default:
			d.recordError(ctx, message, request, "admission", fmt.Errorf("actor admission: %w", err))
		}
		return
	}
	if claimed {
		ok, err := claims.UpdateClaimedDispatch(ctx, claim, submission.SubmissionID)
		if err != nil {
			logger.Warn("record claimed admission", "error", err)
			return
		}
		if !ok {
			if d.handleAdmissionRace(ctx, runtime, id, message, submission, logger) {
				return
			}
			logger.Warn("record claimed admission", "updated", false)
			return
		}
		d.Canceler.cancelAfterAdmission(ctx, id)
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

func (d *Dispatcher) deferFencedDispatch(ctx context.Context, message stream.Message, request domain.Request,
	binding domain.Binding, logger *slog.Logger, cause error, allowConfigFailure bool) bool {
	if !IsAggregateDeferred(cause) && !errors.Is(cause, store.ErrDispatchConfigNotMounted) &&
		!errors.Is(cause, domain.ErrAggregateStateChanged) {
		return false
	}
	configWait := allowConfigFailure && d.isConfigWait(ctx, request, binding, cause)
	if configWait && (d.configWaitExpired(request) || d.configLayerFailed(ctx, request)) &&
		d.failConfigRevisionUnavailable(ctx, message, request, logger) {
		return true
	}
	next := d.now().Add(d.backoff(request.DispatchAttempts + 1))
	if deadline := d.configWaitDeadline(request); configWait && !d.configWaitExpired(request) &&
		!deadline.IsZero() && next.After(deadline) {
		next = deadline
	}
	deferred, err := d.Store.DeferDispatch(ctx, request, next)
	if err != nil {
		logger.Error("defer dispatch while binding fence settles", "error", err)
	} else if deferred {
		logger.Info("dispatch deferred while binding fence settles", "next_attempt_at", next)
		reason := "suspending"
		if errors.Is(cause, domain.ErrAggregateConfigSwitching) || errors.Is(cause, store.ErrDispatchConfigNotMounted) {
			reason = "config_switching"
		}
		metrics.IncDispatchDeferred(reason)
	}
	return true
}

func (d *Dispatcher) handleConfigMismatch(ctx context.Context, message stream.Message, request domain.Request,
	binding domain.Binding, claim store.DispatchClaim, claimed bool, claims dispatchClaimStore, logger *slog.Logger) {
	if claimed {
		released, err := claims.ReleaseRejectedDispatch(ctx, claim)
		if err != nil || !released {
			logger.Warn("release config mismatch dispatch claim", "error", err, "released", released)
			return
		}
	}
	configWait := d.hasMaterializableConfig(ctx, request, binding)
	if !configWait {
		d.recordError(ctx, message, request, "admission", fmt.Errorf("actor admission: %w", actor.ErrConfigMismatch))
		return
	}
	d.markConfigAssignmentStale(ctx, binding, logger)
	if (d.configWaitExpired(request) || d.configLayerFailed(ctx, request)) &&
		d.failConfigRevisionUnavailable(ctx, message, request, logger) {
		return
	}
	next := d.now().Add(d.backoff(request.DispatchAttempts + 1))
	if deadline := d.configWaitDeadline(request); !d.configWaitExpired(request) &&
		!deadline.IsZero() && next.After(deadline) {
		next = deadline
	}
	deferred, err := d.Store.DeferDispatch(ctx, request, next)
	if err != nil {
		logger.Error("defer dispatch after actor config mismatch", "error", err)
		return
	}
	if deferred {
		logger.Warn("dispatch deferred after actor config mismatch", "next_attempt_at", next)
		metrics.IncDispatchDeferred("admission")
	}
}

// failModelDispatch settles a request after a definitive model rejection where
// no submission was created, releasing its claim first so the unadmitted
// settlement is allowed. Unknown outcomes are never settled here.
func (d *Dispatcher) failModelDispatch(ctx context.Context, message stream.Message, request domain.Request,
	claim store.DispatchClaim, claimed bool, claims dispatchClaimStore,
	reason, lastError string, logger *slog.Logger) {
	if claimed {
		released, err := claims.ReleaseRejectedDispatch(ctx, claim)
		if err != nil || !released {
			logger.Warn("release rejected model dispatch claim", "error", err, "released", released)
			return
		}
	}
	result, err := json.Marshal(struct {
		Status string `json:"status"`
		Reason string `json:"reason"`
	}{Status: "actor_failed", Reason: reason})
	if err != nil {
		logger.Error("encode rejected model result", "error", err)
		return
	}
	if err := d.Store.SettleRequest(ctx, domain.SettleRequestInput{
		ID: request.ID, Status: "failed", OnlyQueued: true, OnlyUnadmitted: true,
		Result: result, LastError: lastError,
	}); errors.Is(err, store.ErrDispatchOutcomeUnknown) {
		logger.Info("model dispatch rejection has an unknown outcome; leaving to replay",
			"request_id", request.ID)
		return
	} else if err != nil {
		logger.Error("settle rejected model request", "error", err)
		return
	}
	metrics.IncDispatchFailure("admission")
	logger.Warn("request failed because the pinned Actor rejected its model",
		"request_id", request.ID, "reason", reason)
	d.ack(ctx, message.ID, logger, "ack rejected model request")
}

func (d *Dispatcher) markConfigAssignmentStale(ctx context.Context, binding domain.Binding, logger *slog.Logger) {
	marker, ok := d.Store.(interface {
		MarkConfigAssignmentStale(context.Context, uuid.UUID, string, string) (bool, error)
	})
	if !ok {
		return
	}
	updated, err := marker.MarkConfigAssignmentStale(ctx, binding.ID, binding.ActorUID, store.ConfigMismatchReason)
	if err != nil {
		logger.Warn("mark config assignment stale after config mismatch", "error", err)
		return
	}
	if updated {
		logger.Info("marked config assignment stale after config mismatch")
	}
}

func (d *Dispatcher) substrateVersion(clusterID string) string {
	if profiles, ok := d.Resolver.(interface{ SubstrateVersion(string) string }); ok {
		return profiles.SubstrateVersion(clusterID)
	}
	return ""
}

func (d *Dispatcher) hasMaterializableConfig(ctx context.Context, request domain.Request, binding domain.Binding) bool {
	pin, err := d.Store.GetRequestConfigPin(ctx, request.ID)
	if err != nil || pin == nil {
		return false
	}
	gateStore, ok := d.Store.(interface {
		GetBindingConfigGate(context.Context, uuid.UUID) (domain.BindingConfigGate, error)
	})
	if !ok {
		return false
	}
	gate, err := gateStore.GetBindingConfigGate(ctx, binding.ID)
	return err == nil && gate.AllowsMaterialization(d.substrateVersion(binding.ClusterID))
}

func (d *Dispatcher) isConfigWait(ctx context.Context, request domain.Request, binding domain.Binding, cause error) bool {
	if !errors.Is(cause, store.ErrDispatchConfigNotMounted) && !errors.Is(cause, domain.ErrAggregateConfigSwitching) {
		return false
	}
	if !d.hasMaterializableConfig(ctx, request, binding) {
		return false
	}
	if errors.Is(cause, store.ErrDispatchConfigNotMounted) {
		return true
	}
	kindStore, ok := d.Store.(interface {
		ConfigSwitchKind(context.Context, uuid.UUID) (string, error)
	})
	if !ok {
		return false
	}
	kind, err := kindStore.ConfigSwitchKind(ctx, binding.ID)
	return err == nil && kind == "config"
}

func (d *Dispatcher) configLayerFailed(ctx context.Context, request domain.Request) bool {
	checker, ok := d.Store.(interface {
		ConfigLayerFailed(context.Context, string, string) (bool, error)
	})
	if !ok {
		return false
	}
	pin, err := d.Store.GetRequestConfigPin(ctx, request.ID)
	if err != nil || pin == nil {
		return false
	}
	failed, err := checker.ConfigLayerFailed(ctx, request.TenantID, pin.Digest)
	return err == nil && failed
}

func (d *Dispatcher) configWaitLimit() time.Duration {
	if d.ConfigWaitLimit > 0 {
		return d.ConfigWaitLimit
	}
	return defaultConfigWait
}

func (d *Dispatcher) configWaitDeadline(request domain.Request) time.Time {
	if request.CreatedAt.IsZero() {
		return time.Time{}
	}
	return request.CreatedAt.Add(d.configWaitLimit())
}

func (d *Dispatcher) configWaitExpired(request domain.Request) bool {
	deadline := d.configWaitDeadline(request)
	return !deadline.IsZero() && !d.now().Before(deadline)
}

func (d *Dispatcher) failConfigRevisionUnavailable(ctx context.Context, message stream.Message,
	request domain.Request, logger *slog.Logger) bool {
	err := d.Store.SettleRequest(ctx, domain.SettleRequestInput{
		ID: request.ID, Status: "failed", OnlyQueued: true, OnlyUnadmitted: true,
		Result:    json.RawMessage(`{"status":"actor_failed","reason":"config_revision_unavailable"}`),
		LastError: configWaitFailedError,
	})
	if errors.Is(err, store.ErrDispatchOutcomeUnknown) {
		logger.Info("config wait deadline reached with unknown dispatch outcome; leaving to replay",
			"request_id", request.ID)
		return false
	}
	if err != nil {
		logger.Error("settle request with unavailable config revision", "error", err)
		return false
	}
	logger.Warn("request failed waiting for config revision", "request_id", request.ID)
	d.ack(ctx, message.ID, logger, "ack unavailable config revision request")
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
		logger.Error("check emergency cutoff before Actor operation", "error", err)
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
