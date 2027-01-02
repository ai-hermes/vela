package worker

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/actor"
	"github.com/ai-hermes/vela/control-plane/internal/audit"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/ai-hermes/vela/control-plane/internal/metrics"
	"github.com/ai-hermes/vela/control-plane/internal/store"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

var ErrResolutionUnsupported = errors.New("resolution handler is unsupported")

// ErrWaitTargetDisappeared means a 409 conflict was resolved by checking the
// runtime: the pending target is no longer listed, so the wait can be cleared
// without cancelling the healthy request.
var ErrWaitTargetDisappeared = errors.New("wait target disappeared")

type permanentDeliveryError struct{ err error }

func (e *permanentDeliveryError) Error() string { return e.err.Error() }
func (e *permanentDeliveryError) Unwrap() error { return e.err }

func permanentDelivery(err error) error {
	if err == nil {
		return nil
	}
	return &permanentDeliveryError{err: err}
}

func isPermanentDeliveryError(err error) bool {
	class := ClassifyInputError(err).Class
	return class == InputFailureShape || class == InputFailurePermanent
}

// ResolutionHandler delivers one resolved wait to its subject-specific target.
type ResolutionHandler interface {
	Deliver(ctx context.Context, wait domain.RequestWait, request domain.Request) error
}

type ResolutionHandlers map[string]ResolutionHandler

// UnsupportedResolutionHandler is the explicit placeholder for subject types
// whose activation/policy handling lands in later batches (4.7/4.8).
type UnsupportedResolutionHandler struct{ SubjectType string }

func (h UnsupportedResolutionHandler) Deliver(context.Context, domain.RequestWait, domain.Request) error {
	return fmt.Errorf("%w: %s", ErrResolutionUnsupported, h.SubjectType)
}

type BindingGetter interface {
	GetBinding(context.Context, uuid.UUID) (domain.Binding, error)
}

// SubmissionInputHandler delivers a submission_input wait as a runtime
// POST /submissions/:id/input through the pinned Actor route, waking a
// suspended Actor first when allowed by the binding's lifecycle.
type SubmissionInputHandler struct {
	Store    BindingGetter
	Resolver actor.RequestResolver
	Resumer  DedicatedResumer
}

// RuntimeInputHandler delivers an arbitrary runtime /input request through the
// same resolve/resume/ready path used by submission_input waits.
type RuntimeInputHandler interface {
	DeliverInput(ctx context.Context, request domain.Request, submissionID int64, input actor.InputRequest) (actor.Runtime, actor.InputResult, error)
}

// DeliverInput resolves the pinned Actor, wakes it when allowed,
// waits for readiness, and sends one runtime /input request. It returns the
// resolved runtime so targeted waits can verify unproven 409 conflicts.
func (h SubmissionInputHandler) DeliverInput(ctx context.Context, request domain.Request, submissionID int64, input actor.InputRequest) (actor.Runtime, actor.InputResult, error) {
	return h.deliverInput(ctx, request, submissionID, input, false, nil)
}

// DeliverInputImmediate is the tenant-HTTP path variant: it never wakes or
// resumes a suspended/waking Actor (suspended aggregates return a retryable
// error immediately so the wait worker can wake them later) and never runs the
// recovery fallback. The caller bounds the whole attempt with a short timeout.
func (h SubmissionInputHandler) DeliverInputImmediate(ctx context.Context, request domain.Request, submissionID int64, input actor.InputRequest) (actor.Runtime, actor.InputResult, error) {
	return h.deliverInput(ctx, request, submissionID, input, true, nil)
}

// AggregateBindingStateGetter reports the lifecycle state of a dedicated
// aggregate binding without mutating or waking it.
type AggregateBindingStateGetter interface {
	GetAggregateBinding(context.Context, string, uuid.UUID, string) (domain.AggregateBindingRecord, error)
}

func (h SubmissionInputHandler) deliverInput(ctx context.Context, request domain.Request, submissionID int64,
	input actor.InputRequest, immediate bool, verifyConflict func(context.Context, actor.Runtime) error) (actor.Runtime, actor.InputResult, error) {
	if request.Status != "admitted" {
		return nil, actor.InputResult{}, permanentDelivery(fmt.Errorf("request %s is %s", request.ID, request.Status))
	}
	if submissionID <= 0 {
		return nil, actor.InputResult{}, permanentDelivery(fmt.Errorf("request %s has no actor submission", request.ID))
	}
	if h.Resolver == nil {
		return nil, actor.InputResult{}, errors.New("wait delivery resolver is not configured")
	}
	runtime, err := h.Resolver.Resolve(ctx, request)
	if err != nil {
		if errors.Is(err, actor.ErrHarnessConflict) {
			return nil, actor.InputResult{}, permanentDelivery(err)
		}
		return nil, actor.InputResult{}, fmt.Errorf("resolve actor for wait delivery: %w", err)
	}
	dedicated := false
	op := DrainRPC{Context: ctx}
	aggregateID := request.AggregateID
	var binding domain.Binding
	if h.Store != nil && request.BindingID != uuid.Nil {
		loaded, err := h.Store.GetBinding(ctx, request.BindingID)
		if err != nil {
			return runtime, actor.InputResult{}, fmt.Errorf("load binding for wait delivery: %w", err)
		}
		binding = loaded
		aggregateID = binding.AggregateID
		dedicated = binding.AggregateID != ""
		if persistence, ok := h.Store.(*store.Store); !dedicated && ok {
			var version string
			if profiles, ok := h.Resolver.(interface{ SubstrateVersion(string) string }); ok {
				version = profiles.SubstrateVersion(binding.ClusterID)
			}
			op, err = beginSharedConfigRPC(ctx, persistence, request, binding, submissionID, version)
			if err != nil {
				return runtime, actor.InputResult{}, err
			}
			defer op.Close()
			ctx = op.Context
		}
		if dedicated {
			if immediate {
				if _, ok := h.Store.(AggregateFenceStore); ok {
					if err := fenceDedicatedAggregate(ctx, h.Store, h.Resumer, request, binding, false); err != nil {
						return runtime, actor.InputResult{}, err
					}
				} else {
					stateGetter, ok := h.Store.(AggregateBindingStateGetter)
					if !ok {
						return runtime, actor.InputResult{}, fmt.Errorf("%w: aggregate state is unavailable", actor.ErrInputUnavailable)
					}
					record, stateErr := stateGetter.GetAggregateBinding(ctx, request.TenantID, request.AgentID, binding.AggregateID)
					if stateErr != nil {
						return runtime, actor.InputResult{}, fmt.Errorf("%w: load aggregate state: %v", actor.ErrInputUnavailable, stateErr)
					}
					if record.State == "config_switching" {
						return runtime, actor.InputResult{}, fmt.Errorf("%w: %w", actor.ErrInputUnavailable, domain.ErrAggregateConfigSwitching)
					}
					if record.State != "active" {
						return runtime, actor.InputResult{}, fmt.Errorf("%w: actor aggregate is %s", actor.ErrInputUnavailable, record.State)
					}
				}
			} else if err := fenceDedicatedAggregate(ctx, h.Store, h.Resumer, request, binding, true); err != nil {
				return runtime, actor.InputResult{}, err
			}
		}
	}
	if readyErr := readyForInput(op, runtime, immediate); readyErr != nil {
		if errors.Is(readyErr, actor.ErrHarnessConflict) {
			return runtime, actor.InputResult{}, permanentDelivery(readyErr)
		}
		if dedicated && !immediate {
			if recoverErr := h.Resumer.RecoverAggregate(ctx, request.TenantID, request.AgentID, aggregateID); recoverErr == nil {
				readyErr = runtime.Ready(ctx)
			} else {
				readyErr = fmt.Errorf("%w; recover fallback: %w", readyErr, recoverErr)
			}
		}
		if readyErr != nil {
			if errors.Is(readyErr, actor.ErrHarnessConflict) {
				return runtime, actor.InputResult{}, permanentDelivery(readyErr)
			}
			return runtime, actor.InputResult{}, fmt.Errorf("actor ready for wait delivery: %w", readyErr)
		}
	}
	inputRuntime, ok := runtime.(actor.InputRuntime)
	if !ok {
		return runtime, actor.InputResult{}, permanentDelivery(fmt.Errorf("%w: resolved runtime does not expose input", actor.ErrInputUnsupported))
	}
	if len(bytes.TrimSpace(input.Payload)) == 0 {
		input.Payload = json.RawMessage(`{}`)
	}
	if err := op.Check(); err != nil {
		return runtime, actor.InputResult{}, err
	}
	result, err := inputRuntime.Input(ctx, submissionID, input)
	if verifyConflict != nil && errors.Is(err, actor.ErrInputConflict) {
		if err := op.Check(); err != nil {
			return runtime, result, err
		}
		err = verifyConflict(ctx, runtime)
	}
	if err == nil && dedicated {
		if touchErr := touchAggregateAfterSuccess(ctx, h.Store, request, binding); touchErr != nil {
			return runtime, result, touchErr
		}
	}
	return runtime, result, err
}

func readyForInput(op DrainRPC, runtime actor.Runtime, immediate bool) error {
	if !immediate || op.store == nil {
		return op.Ready(runtime)
	}
	if err := op.Check(); err != nil {
		return err
	}
	if client, ok := runtime.(interface{ ReadyWithoutWake(context.Context) error }); ok {
		return client.ReadyWithoutWake(op.Context)
	}
	return actor.ErrInputUnavailable
}

func (h SubmissionInputHandler) Deliver(ctx context.Context, wait domain.RequestWait, request domain.Request) error {
	return h.deliver(ctx, wait, request, false)
}

// DeliverImmediate is the immediate tenant-input variant of Deliver: it never
// wakes a suspended Actor and keeps 409 conflict verification bounded by ctx.
func (h SubmissionInputHandler) DeliverImmediate(ctx context.Context, wait domain.RequestWait, request domain.Request) error {
	return h.deliver(ctx, wait, request, true)
}

func (h SubmissionInputHandler) deliver(ctx context.Context, wait domain.RequestWait, request domain.Request, immediate bool) error {
	if wait.ResolutionKind == nil || strings.TrimSpace(*wait.ResolutionKind) == "" {
		return permanentDelivery(fmt.Errorf("wait %s has no resolution kind", wait.ID))
	}
	if wait.PendingID == nil || strings.TrimSpace(*wait.PendingID) == "" {
		return permanentDelivery(fmt.Errorf("wait %s has no pending id", wait.ID))
	}
	submissionID := int64(0)
	if request.ActorSubmissionID != nil {
		submissionID = *request.ActorSubmissionID
	} else if wait.SubmissionID != nil {
		submissionID = *wait.SubmissionID
	}
	payload := wait.Resolution
	if len(bytes.TrimSpace(payload)) == 0 {
		payload = json.RawMessage(`{}`)
	}
	key := "cpw:" + wait.ID.String()
	if wait.Kind == "approval" {
		if wait.SubmissionID == nil || *wait.SubmissionID != submissionID {
			return permanentDelivery(errors.New("tool.call approval route changed"))
		}
		key = "tc:" + wait.ID.String() + ":hook"
	}
	verifyConflict := func(ctx context.Context, runtime actor.Runtime) error {
		raw, status, queryErr := runtime.Query(ctx, submissionID)
		if queryErr != nil {
			return fmt.Errorf("%w: verify pending after conflict: %v", actor.ErrInputConflict, queryErr)
		}
		var view struct {
			PendingInputs []domain.PendingInput `json:"pendingInputs"`
		}
		if decodeErr := json.Unmarshal(raw, &view); decodeErr != nil {
			return fmt.Errorf("%w: decode pending after conflict: %v", actor.ErrInputConflict, decodeErr)
		}
		for _, pending := range view.PendingInputs {
			if pending.ID == *wait.PendingID {
				return fmt.Errorf("%w: pending target %s still present (status %s)", actor.ErrInputConflict, *wait.PendingID, status)
			}
		}
		return fmt.Errorf("%w: pending target %s no longer listed (status %s)", ErrWaitTargetDisappeared, *wait.PendingID, status)
	}
	_, _, err := h.deliverInput(ctx, request, submissionID, actor.InputRequest{
		IdempotencyKey: key,
		Target:         *wait.PendingID,
		Kind:           *wait.ResolutionKind,
		Payload:        payload,
	}, immediate, verifyConflict)
	return err
}

// NewResolutionHandlers registers the handlers implemented in this batch and
// explicit unsupported placeholders for future subject types.
func NewResolutionHandlers(store BindingGetter, resolver actor.RequestResolver, resumer DedicatedResumer, logger ...*slog.Logger) ResolutionHandlers {
	var log *slog.Logger
	if len(logger) > 0 {
		log = logger[0]
	}
	handlers := ResolutionHandlers{
		"submission_input": SubmissionInputHandler{Store: store, Resolver: resolver, Resumer: resumer},
		"config_revision":  UnsupportedResolutionHandler{SubjectType: "config_revision"},
	}
	if policyStore, ok := store.(PolicyDecisionStore); ok {
		handlers["policy_decision"] = PolicyDecisionHandler{Store: policyStore, Logger: log}
	} else {
		handlers["policy_decision"] = UnsupportedResolutionHandler{SubjectType: "policy_decision"}
	}
	return handlers
}

type WaitDeliveryStore interface {
	ClaimDueWaits(context.Context, string, time.Duration, int) ([]domain.WaitClaim, error)
	AcceptWait(context.Context, uuid.UUID, int64) (bool, error)
	RetryWaitDelivery(context.Context, uuid.UUID, int64, time.Time, string) (bool, error)
	RetryWaitConflict(context.Context, uuid.UUID, int64, time.Time, string) (bool, error)
	VoidWaitDelivery(context.Context, uuid.UUID, int64, string, string) (bool, error)
	VoidWaitDeliveryStatus(context.Context, uuid.UUID, int64, int, string, string) (bool, error)
	ClearWaitDelivery(context.Context, uuid.UUID, int64, string) (bool, error)
	GetRequestByID(context.Context, uuid.UUID) (domain.Request, error)
}

type waitRejectionStore interface {
	ReopenWaitUserInput(context.Context, uuid.UUID, int64, int, string) (bool, error)
}

// PolicyWaitFailureStore is the policy-specific failure path: reject only the
// intercepted input and void its policy_decision wait without recording
// request cancel intent (waits design §5.5).
type PolicyWaitFailureStore interface {
	VoidPolicyDecisionDelivery(context.Context, uuid.UUID, int64, int, string) (bool, error)
}

func (d *WaitDeliverer) failPolicyWait(ctx context.Context, wait domain.RequestWait, claimGen int64,
	status int, lastError string, logger *slog.Logger) bool {
	if wait.SubjectType != "policy_decision" {
		return false
	}
	store, ok := d.Store.(PolicyWaitFailureStore)
	if !ok {
		logger.Error("policy decision failure store is unavailable", "claim_gen", claimGen)
		return true
	}
	voided, err := store.VoidPolicyDecisionDelivery(ctx, wait.ID, claimGen, status, lastError)
	if err != nil {
		logger.Error("void policy decision delivery", "claim_gen", claimGen, "error", err)
		return true
	}
	if !voided {
		logger.Info("stale wait claim result ignored", "claim_gen", claimGen, "result", "rejected")
		return true
	}
	logger.Warn("policy decision continuation failed; intercepted input rejected without cancelling request",
		"claim_gen", claimGen, "attempts", wait.DeliveryAttempts, "status", status, "error", lastError)
	d.auditDelivery(wait, "rejected", wait.DeliveryAttempts, audit.ResultFailure)
	metrics.IncWaitDelivery("rejected")
	return true
}

type MessageInputStore interface {
	ClaimDueMessageInputs(context.Context, string, time.Duration, int) ([]domain.MessageInputClaim, error)
	AcceptMessageInput(context.Context, uuid.UUID, int64, domain.MessageInputAccept) (bool, error)
	RejectMessageInput(context.Context, uuid.UUID, int64, int, string) (bool, error)
	RetryMessageInput(context.Context, uuid.UUID, int64, time.Time, string) (bool, error)
	DeferMessageInput(context.Context, uuid.UUID, int64, time.Time, string) (bool, error)
}

type WaitDeliverer struct {
	Store    WaitDeliveryStore
	Handlers ResolutionHandlers
	Logger   *slog.Logger
	Interval time.Duration
	Batch    int
	Lease    time.Duration
	// MaxAttempts is the retry cap before a delivery failure voids the wait
	// and records cancel intent on the request.
	MaxAttempts int
	RetryBase   time.Duration
	RetryMax    time.Duration
	Owner       string
	Now         func() time.Time
	ownerOnce   sync.Once
}

func (d *WaitDeliverer) logger() *slog.Logger {
	if d.Logger != nil {
		return d.Logger
	}
	return slog.Default()
}

func (d *WaitDeliverer) now() time.Time {
	if d.Now != nil {
		return d.Now()
	}
	return time.Now()
}

func (d *WaitDeliverer) interval() time.Duration {
	if d.Interval > 0 {
		return d.Interval
	}
	return time.Second
}

func (d *WaitDeliverer) batch() int {
	if d.Batch > 0 {
		return d.Batch
	}
	return 20
}

func (d *WaitDeliverer) lease() time.Duration {
	if d.Lease > 0 {
		return d.Lease
	}
	return 30 * time.Second
}

func (d *WaitDeliverer) maxAttempts() int {
	if d.MaxAttempts > 0 {
		return d.MaxAttempts
	}
	return 5
}

func (d *WaitDeliverer) owner() string {
	if d.Owner != "" {
		return d.Owner
	}
	d.ownerOnce.Do(func() { d.Owner = "wait-deliverer-" + uuid.NewString() })
	return d.Owner
}

func (d *WaitDeliverer) Run(ctx context.Context) error {
	timer := time.NewTimer(0)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-timer.C:
			if err := d.Once(ctx); err != nil && ctx.Err() == nil {
				d.logger().Error("deliver due waits", "error", err)
			}
			timer.Reset(d.interval())
		}
	}
}

func (d *WaitDeliverer) Once(ctx context.Context) error {
	// Claim one wait at a time so each item's lease starts immediately before
	// processing it; a slow earlier item cannot expire later items' leases.
	for processed := 0; processed < d.batch(); processed++ {
		if ctx.Err() != nil {
			return nil
		}
		claims, err := d.Store.ClaimDueWaits(ctx, d.owner(), d.lease(), 1)
		if err != nil {
			return err
		}
		if len(claims) == 0 {
			break
		}
		d.process(ctx, claims[0])
	}
	if messageStore, ok := d.Store.(MessageInputStore); ok {
		for processed := 0; processed < d.batch(); processed++ {
			if ctx.Err() != nil {
				return nil
			}
			claims, err := messageStore.ClaimDueMessageInputs(ctx, d.owner(), d.lease(), 1)
			if err != nil {
				return err
			}
			if len(claims) == 0 {
				break
			}
			d.processMessage(ctx, messageStore, claims[0])
		}
	}
	return nil
}

func (d *WaitDeliverer) process(ctx context.Context, claim domain.WaitClaim) {
	wait := claim.Wait
	logger := d.logger().With(
		"tenant_id", wait.TenantID, "agent_id", wait.AgentID.String(),
		"wait_id", wait.ID.String(), "subject_type", wait.SubjectType, "kind", wait.Kind,
	)
	if wait.DeliveryAttempts >= d.maxAttempts() {
		lastError := fmt.Sprintf("wait delivery lease expired after %d attempts", wait.DeliveryAttempts)
		if d.failPolicyWait(ctx, wait, claim.ClaimGen, http.StatusServiceUnavailable, lastError, logger) {
			return
		}
		voided, voidErr := d.Store.VoidWaitDelivery(ctx, wait.ID, claim.ClaimGen,
			lastError, "wait_delivery_failed")
		if voidErr != nil {
			logger.Error("void wait after reclaimed lease cap", "claim_gen", claim.ClaimGen, "error", voidErr)
			return
		}
		if !voided {
			logger.Info("stale wait claim result ignored", "claim_gen", claim.ClaimGen, "result", "void")
			return
		}
		logger.Warn("wait delivery lease reclaims exhausted attempts; request cancel intent recorded",
			"claim_gen", claim.ClaimGen, "attempts", wait.DeliveryAttempts)
		d.auditDelivery(wait, "void", wait.DeliveryAttempts, audit.ResultFailure)
		metrics.IncWaitDelivery("void")
		return
	}
	var request domain.Request
	var err error
	handler, ok := d.Handlers[wait.SubjectType]
	if !ok {
		err = fmt.Errorf("%w: %s", ErrResolutionUnsupported, wait.SubjectType)
	} else {
		if wait.RequestUUID != nil {
			request, err = d.Store.GetRequestByID(ctx, *wait.RequestUUID)
			if err != nil {
				if errors.Is(err, pgx.ErrNoRows) {
					err = permanentDelivery(fmt.Errorf("wait request %s not found", wait.RequestUUID))
				} else {
					err = fmt.Errorf("load request for wait %s: %w", wait.ID, err)
				}
			}
		}
		if err == nil {
			err = handler.Deliver(ctx, wait, request)
		}
	}
	if err == nil {
		accepted, acceptErr := d.Store.AcceptWait(ctx, wait.ID, claim.ClaimGen)
		if acceptErr != nil {
			logger.Error("mark wait accepted", "claim_gen", claim.ClaimGen, "error", acceptErr)
			return
		}
		if !accepted {
			logger.Info("stale wait claim result ignored", "claim_gen", claim.ClaimGen, "result", "accepted")
			return
		}
		d.auditDelivery(wait, "accepted", wait.DeliveryAttempts, audit.ResultSuccess)
		metrics.IncWaitDelivery("accepted")
		return
	}
	if ctx.Err() != nil {
		return
	}
	if IsInputDeferred(err) {
		attempts := wait.DeliveryAttempts + 1
		next := d.now().Add(deliveryBackoff(attempts, d.RetryBase, d.RetryMax))
		written, retryErr := d.Store.RetryWaitConflict(ctx, wait.ID, claim.ClaimGen, next, err.Error())
		if retryErr != nil {
			logger.Error("defer wait delivery during aggregate suspend", "claim_gen", claim.ClaimGen, "error", retryErr)
			return
		}
		if !written {
			logger.Info("stale wait claim result ignored", "claim_gen", claim.ClaimGen, "result", "deferred")
			return
		}
		logger.Info("wait delivery deferred by Actor lifecycle or mount",
			"claim_gen", claim.ClaimGen, "next_attempt_at", next)
		d.auditDelivery(wait, "retry", wait.DeliveryAttempts, audit.ResultFailure)
		metrics.IncWaitDelivery("retry")
		return
	}
	failure := ClassifyInputError(err)
	switch failure.Class {
	case InputFailureTargetGone:
		if d.failPolicyWait(ctx, wait, claim.ClaimGen, http.StatusServiceUnavailable, err.Error(), logger) {
			return
		}
		attempts := wait.DeliveryAttempts + 1
		cleared, clearErr := d.Store.ClearWaitDelivery(ctx, wait.ID, claim.ClaimGen, err.Error())
		if clearErr != nil {
			logger.Error("clear wait after disappeared target", "claim_gen", claim.ClaimGen, "error", clearErr)
			return
		}
		if !cleared {
			logger.Info("stale wait claim result ignored", "claim_gen", claim.ClaimGen, "result", "cleared")
			return
		}
		logger.Info("wait target disappeared; wait cleared without cancelling request",
			"claim_gen", claim.ClaimGen, "attempts", attempts)
		d.auditDelivery(wait, "cleared", attempts, audit.ResultSuccess)
		metrics.IncWaitDelivery("cleared")
		return
	case InputFailureConflict:
		// 409 is unproven: keep retrying with capped backoff until the target
		// disappears or the request/wait is cancelled or terminal. Conflicts do
		// not increment delivery_attempts, so the pre-delivery lease-reclaim cap
		// check can never void/cancel a healthy request merely due to 409s.
		attempts := wait.DeliveryAttempts + 1
		next := d.now().Add(deliveryBackoff(attempts, d.RetryBase, d.RetryMax))
		written, retryErr := d.Store.RetryWaitConflict(ctx, wait.ID, claim.ClaimGen, next, err.Error())
		if retryErr != nil {
			logger.Error("record wait conflict retry", "claim_gen", claim.ClaimGen, "error", retryErr)
			return
		}
		if !written {
			logger.Info("stale wait claim result ignored", "claim_gen", claim.ClaimGen, "result", "retry")
			return
		}
		logger.Warn("wait input conflict unresolved; retrying", "claim_gen", claim.ClaimGen,
			"delivery_attempts", wait.DeliveryAttempts, "next_attempt_at", next, "error", err)
		d.auditDelivery(wait, "retry", wait.DeliveryAttempts, audit.ResultFailure)
		metrics.IncWaitDelivery("retry")
		return
	case InputFailureShape:
		if d.failPolicyWait(ctx, wait, claim.ClaimGen, http.StatusServiceUnavailable, err.Error(), logger) {
			return
		}
		if wait.ResolutionSource != nil && *wait.ResolutionSource == "user" &&
			wait.ResolutionKey != nil && wait.ResolutionHash != nil {
			if rejectStore, ok := d.Store.(waitRejectionStore); ok {
				reopened, reopenErr := rejectStore.ReopenWaitUserInput(ctx, wait.ID, claim.ClaimGen, failure.Status, failure.Message)
				if reopenErr != nil {
					logger.Error("reopen wait after user input rejection", "claim_gen", claim.ClaimGen, "error", reopenErr)
					return
				}
				if !reopened {
					logger.Info("stale wait claim result ignored", "claim_gen", claim.ClaimGen, "result", "rejected")
					return
				}
				logger.Warn("user wait input rejected by runtime; wait reopened with lastRejection",
					"claim_gen", claim.ClaimGen, "status", failure.Status, "error", err)
				d.auditDelivery(wait, "rejected", wait.DeliveryAttempts, audit.ResultFailure)
				metrics.IncWaitDelivery("rejected")
				return
			}
		}
		fallthrough
	case InputFailurePermanent:
		if d.failPolicyWait(ctx, wait, claim.ClaimGen, http.StatusServiceUnavailable, err.Error(), logger) {
			return
		}
		attempts := wait.DeliveryAttempts + 1
		voided, voidErr := d.Store.VoidWaitDeliveryStatus(ctx, wait.ID, claim.ClaimGen,
			failure.Status, failure.Message, "wait_delivery_failed")
		if voidErr != nil {
			logger.Error("void wait after permanent delivery failure", "claim_gen", claim.ClaimGen, "error", voidErr)
			return
		}
		if !voided {
			logger.Info("stale wait claim result ignored", "claim_gen", claim.ClaimGen, "result", "void")
			return
		}
		logger.Warn("wait delivery failed permanently; request cancel intent recorded",
			"claim_gen", claim.ClaimGen, "attempts", attempts, "error", err)
		d.auditDelivery(wait, "void", attempts, audit.ResultFailure)
		metrics.IncWaitDelivery("void")
		return
	default:
		attempts := wait.DeliveryAttempts + 1
		if attempts >= d.maxAttempts() {
			if d.failPolicyWait(ctx, wait, claim.ClaimGen, http.StatusServiceUnavailable, err.Error(), logger) {
				return
			}
			voided, voidErr := d.Store.VoidWaitDeliveryStatus(ctx, wait.ID, claim.ClaimGen,
				http.StatusServiceUnavailable, err.Error(), "wait_delivery_failed")
			if voidErr != nil {
				logger.Error("void wait after delivery retry cap", "claim_gen", claim.ClaimGen, "error", voidErr)
				return
			}
			if !voided {
				logger.Info("stale wait claim result ignored", "claim_gen", claim.ClaimGen, "result", "void")
				return
			}
			logger.Warn("wait delivery exhausted retries; request cancel intent recorded",
				"claim_gen", claim.ClaimGen, "attempts", attempts, "error", err)
			d.auditDelivery(wait, "void", attempts, audit.ResultFailure)
			metrics.IncWaitDelivery("void")
			return
		}
		next := d.now().Add(deliveryBackoff(attempts, d.RetryBase, d.RetryMax))
		written, retryErr := d.Store.RetryWaitDelivery(ctx, wait.ID, claim.ClaimGen, next, err.Error())
		if retryErr != nil {
			logger.Error("record wait delivery retry", "claim_gen", claim.ClaimGen, "error", retryErr)
			return
		}
		if !written {
			logger.Info("stale wait claim result ignored", "claim_gen", claim.ClaimGen, "result", "retry")
			return
		}
		logger.Warn("wait delivery deferred", "claim_gen", claim.ClaimGen, "attempts", attempts,
			"next_attempt_at", next, "error", err)
		d.auditDelivery(wait, "retry", attempts, audit.ResultFailure)
		metrics.IncWaitDelivery("retry")
		return
	}
}

func (d *WaitDeliverer) processMessage(ctx context.Context, store MessageInputStore, claim domain.MessageInputClaim) {
	receipt := claim.Receipt
	logger := d.logger().With(
		"tenant_id", receipt.TenantID, "agent_id", receipt.AgentID.String(),
		"request_id", receipt.RequestUUID.String(), "input_id", receipt.ID.String(), "kind", receipt.Kind,
	)
	if receipt.DeliveryAttempts >= d.maxAttempts() {
		lastError := fmt.Sprintf("message delivery lease expired after %d attempts", receipt.DeliveryAttempts)
		rejected, rejectErr := store.RejectMessageInput(ctx, receipt.ID, claim.ClaimGen, 503, lastError)
		if rejectErr != nil {
			logger.Error("reject message after reclaimed lease cap", "claim_gen", claim.ClaimGen, "error", rejectErr)
			return
		}
		if !rejected {
			logger.Info("stale message claim result ignored", "claim_gen", claim.ClaimGen, "result", "rejected")
			return
		}
		d.auditMessageInput(receipt, domain.Request{}, "rejected", audit.ResultFailure, "retry_cap")
		return
	}
	request, err := d.Store.GetRequestByID(ctx, receipt.RequestUUID)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			d.rejectMessage(ctx, store, claim, logger, 404, "request not found")
			return
		}
		d.retryMessage(ctx, store, claim, logger, err)
		return
	}
	if request.Status == "completed" || request.Status == "failed" {
		d.rejectMessage(ctx, store, claim, logger, 409, "message input cannot target a terminal submission")
		return
	}
	submissionID := int64(0)
	if request.ActorSubmissionID != nil {
		submissionID = *request.ActorSubmissionID
	}
	if submissionID <= 0 {
		// No actor submission yet: keep the message queued rather than
		// rejecting it (Q13).
		d.retryMessage(ctx, store, claim, logger, errors.New("request has not been submitted to an actor"))
		return
	}
	handler, ok := d.Handlers["submission_input"]
	if !ok {
		d.rejectMessage(ctx, store, claim, logger, 501, "input delivery is not configured")
		return
	}
	runtimeHandler, ok := handler.(RuntimeInputHandler)
	if !ok {
		d.rejectMessage(ctx, store, claim, logger, 501, "input delivery is not configured")
		return
	}
	_, result, err := runtimeHandler.DeliverInput(ctx, request, submissionID, actor.InputRequest{
		IdempotencyKey: "cpi:" + receipt.ID.String(),
		Kind:           "message",
		Payload:        receipt.Payload,
	})
	if err == nil {
		accepted, acceptErr := store.AcceptMessageInput(ctx, receipt.ID, claim.ClaimGen, domain.MessageInputAccept{
			RuntimeInputID: result.InputID, CreatedSubmissionID: result.CreatedSubmissionID,
		})
		if acceptErr != nil {
			logger.Error("mark message accepted", "claim_gen", claim.ClaimGen, "error", acceptErr)
			return
		}
		if !accepted {
			logger.Info("stale message claim result ignored", "claim_gen", claim.ClaimGen, "result", "accepted")
			return
		}
		d.auditMessageInput(receipt, request, "accepted", audit.ResultSuccess, "accepted")
		return
	}
	if ctx.Err() != nil {
		return
	}
	if IsInputDeferred(err) {
		next := d.now().Add(deliveryBackoff(receipt.DeliveryAttempts+1, d.RetryBase, d.RetryMax))
		written, retryErr := store.DeferMessageInput(ctx, receipt.ID, claim.ClaimGen, next, err.Error())
		if retryErr != nil {
			logger.Error("defer message input during aggregate suspend", "claim_gen", claim.ClaimGen, "error", retryErr)
			return
		}
		if !written {
			logger.Info("stale message claim result ignored", "claim_gen", claim.ClaimGen, "result", "deferred")
			return
		}
		logger.Info("message input deferred by Actor lifecycle or mount",
			"claim_gen", claim.ClaimGen, "next_attempt_at", next)
		d.auditMessageInput(receipt, request, "retry", audit.ResultFailure, "retry")
		return
	}
	failure := ClassifyInputError(err)
	if failure.Class != InputFailureRetryable {
		d.rejectMessage(ctx, store, claim, logger, failure.Status, failure.Message)
		return
	}
	d.retryMessage(ctx, store, claim, logger, err)
}

func (d *WaitDeliverer) rejectMessage(ctx context.Context, store MessageInputStore, claim domain.MessageInputClaim,
	logger *slog.Logger, status int, message string) {
	rejected, err := store.RejectMessageInput(ctx, claim.Receipt.ID, claim.ClaimGen, status, message)
	if err != nil {
		logger.Error("reject message input", "claim_gen", claim.ClaimGen, "error", err)
		return
	}
	if !rejected {
		logger.Info("stale message claim result ignored", "claim_gen", claim.ClaimGen, "result", "rejected")
		return
	}
	logger.Warn("message input rejected by runtime", "claim_gen", claim.ClaimGen, "status", status, "error", message)
	d.auditMessageInput(claim.Receipt, domain.Request{}, "rejected", audit.ResultFailure, "rejected")
}

func (d *WaitDeliverer) retryMessage(ctx context.Context, store MessageInputStore, claim domain.MessageInputClaim,
	logger *slog.Logger, cause error) {
	receipt := claim.Receipt
	attempts := receipt.DeliveryAttempts + 1
	if attempts >= d.maxAttempts() {
		d.rejectMessage(ctx, store, claim, logger, http.StatusServiceUnavailable, InputErrorMessage(cause))
		return
	}
	next := d.now().Add(deliveryBackoff(attempts, d.RetryBase, d.RetryMax))
	written, err := store.RetryMessageInput(ctx, receipt.ID, claim.ClaimGen, next, cause.Error())
	if err != nil {
		logger.Error("record message input retry", "claim_gen", claim.ClaimGen, "error", err)
		return
	}
	if !written {
		logger.Info("stale message claim result ignored", "claim_gen", claim.ClaimGen, "result", "retry")
		return
	}
	logger.Warn("message delivery deferred", "claim_gen", claim.ClaimGen, "attempts", attempts,
		"next_attempt_at", next, "error", cause)
	d.auditMessageInput(receipt, domain.Request{}, "retry", audit.ResultFailure, "retry")
}

func (d *WaitDeliverer) auditMessageInput(receipt domain.InputReceipt, request domain.Request,
	result, auditResult, outcome string) {
	attrs := []any{
		"tenant_id", receipt.TenantID,
		"agent_id", receipt.AgentID.String(),
		"request_id", receipt.RequestUUID.String(),
		"kind", "message",
		"source", "user",
		"result", result,
		"outcome", outcome,
	}
	if request.ActorSubmissionID != nil {
		attrs = append(attrs, "submission_id", *request.ActorSubmissionID)
	}
	if request.HarnessID != "" {
		attrs = append(attrs, "actor", request.HarnessID)
	}
	audit.Log(d.logger(), "request.input", auditResult, attrs...)
}

func userRejectionStatus(err error) (int, bool) {
	failure := ClassifyInputError(err)
	if failure.Class == InputFailureShape {
		return failure.Status, true
	}
	return 0, false
}

func messageRejectionStatus(err error) (int, bool) {
	failure := ClassifyInputError(err)
	if failure.Class == InputFailureRetryable {
		return 0, false
	}
	return failure.Status, true
}

func runtimeInputErrorMessage(err error) string { return InputErrorMessage(err) }

func (d *WaitDeliverer) auditDelivery(wait domain.RequestWait, result string, attempts int, auditResult string) {
	attrs := []any{
		"tenant_id", wait.TenantID,
		"agent_id", wait.AgentID.String(),
		"wait_id", wait.ID.String(),
		"subject_type", wait.SubjectType,
		"kind", wait.Kind,
		"result", result,
		"attempts", attempts,
	}
	if wait.RequestUUID != nil {
		attrs = append(attrs, "request_id", wait.RequestUUID.String())
	}
	if wait.SubmissionID != nil {
		attrs = append(attrs, "submission_id", *wait.SubmissionID)
	}
	if wait.PendingID != nil {
		attrs = append(attrs, "pending_id", *wait.PendingID)
	}
	if wait.Name != nil && *wait.Name != "" {
		attrs = append(attrs, "name", *wait.Name)
	}
	audit.Log(d.logger(), "request.wait.delivery", auditResult, attrs...)
}

type WaitTimeoutStore interface {
	ExpireDueWaits(context.Context, int) ([]domain.ExpiredWait, error)
}

type WaitTimeoutScanner struct {
	Store    WaitTimeoutStore
	Logger   *slog.Logger
	Interval time.Duration
	Batch    int
}

func (s *WaitTimeoutScanner) logger() *slog.Logger {
	if s.Logger != nil {
		return s.Logger
	}
	return slog.Default()
}

func (s *WaitTimeoutScanner) interval() time.Duration {
	if s.Interval > 0 {
		return s.Interval
	}
	return time.Second
}

func (s *WaitTimeoutScanner) batch() int {
	if s.Batch > 0 {
		return s.Batch
	}
	return 50
}

func (s *WaitTimeoutScanner) Run(ctx context.Context) error {
	timer := time.NewTimer(0)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-timer.C:
			if err := s.Once(ctx); err != nil && ctx.Err() == nil {
				s.logger().Error("expire due waits", "error", err)
			}
			timer.Reset(s.interval())
		}
	}
}

func (s *WaitTimeoutScanner) Once(ctx context.Context) error {
	expired, err := s.Store.ExpireDueWaits(ctx, s.batch())
	if err != nil {
		return err
	}
	for _, item := range expired {
		if item.ResolutionSource == "timer" {
			inputAttrs := []any{
				"tenant_id", item.TenantID,
				"agent_id", item.AgentID.String(),
				"wait_id", item.ID.String(),
				"kind", item.Kind,
				"source", "timer",
				"resolution_kind", item.ResolutionKind,
			}
			if item.RequestUUID != nil {
				inputAttrs = append(inputAttrs, "request_id", item.RequestUUID.String())
			}
			if item.PendingID != nil {
				inputAttrs = append(inputAttrs, "target", *item.PendingID)
			}
			var resolution struct {
				Output struct {
					FiredAt string `json:"firedAt"`
				} `json:"output"`
			}
			if json.Unmarshal(item.Resolution, &resolution) == nil && resolution.Output.FiredAt != "" {
				inputAttrs = append(inputAttrs, "fired_at", resolution.Output.FiredAt)
			}
			audit.Log(s.logger(), "request.input", audit.ResultSuccess, inputAttrs...)
			continue
		}
		attrs := []any{
			"tenant_id", item.TenantID,
			"agent_id", item.AgentID.String(),
			"wait_id", item.ID.String(),
			"kind", item.Kind,
		}
		if item.RequestUUID != nil {
			attrs = append(attrs, "request_id", item.RequestUUID.String())
		}
		if item.ChildRequestID != nil {
			attrs = append(attrs, "child_request_id", item.ChildRequestID.String())
		}
		if item.PendingID != nil {
			attrs = append(attrs, "pending_id", *item.PendingID)
		}
		if item.Name != nil && *item.Name != "" {
			attrs = append(attrs, "name", *item.Name)
		}
		audit.Log(s.logger(), "request.wait.expired", audit.ResultSuccess, attrs...)
		metrics.IncWaitTimeout()
		inputAttrs := []any{
			"tenant_id", item.TenantID,
			"agent_id", item.AgentID.String(),
			"wait_id", item.ID.String(),
			"kind", item.Kind,
			"source", "timeout",
		}
		if item.RequestUUID != nil {
			inputAttrs = append(inputAttrs, "request_id", item.RequestUUID.String())
		}
		if item.PendingID != nil {
			inputAttrs = append(inputAttrs, "target", *item.PendingID)
		}
		audit.Log(s.logger(), "request.input", audit.ResultSuccess, inputAttrs...)
	}
	return nil
}

type CancelStore interface {
	SettleQueuedCancellations(context.Context, int) ([]domain.SettledCancellation, error)
	ClaimCancelCandidates(context.Context, time.Duration, int) ([]domain.CancelClaim, error)
	RecordCancelFailure(context.Context, uuid.UUID, int64, time.Time) (int, bool, error)
	MarkCancelAccepted(context.Context, uuid.UUID, int64) (bool, error)
	SettleCancelUnconfirmed(context.Context, uuid.UUID, int64, string) (bool, error)
	GetBinding(context.Context, uuid.UUID) (domain.Binding, error)
}

type Canceler struct {
	Store       CancelStore
	Resolver    actor.RequestResolver
	Resumer     DedicatedResumer
	Logger      *slog.Logger
	Interval    time.Duration
	Batch       int
	Lease       time.Duration
	MaxAttempts int
	RetryBase   time.Duration
	RetryMax    time.Duration
	Now         func() time.Time
}

func (c *Canceler) logger() *slog.Logger {
	if c.Logger != nil {
		return c.Logger
	}
	return slog.Default()
}

func (c *Canceler) now() time.Time {
	if c.Now != nil {
		return c.Now()
	}
	return time.Now()
}

func (c *Canceler) interval() time.Duration {
	if c.Interval > 0 {
		return c.Interval
	}
	return time.Second
}

func (c *Canceler) batch() int {
	if c.Batch > 0 {
		return c.Batch
	}
	return 20
}

func (c *Canceler) lease() time.Duration {
	if c.Lease > 0 {
		return c.Lease
	}
	return 30 * time.Second
}

func (c *Canceler) maxAttempts() int {
	if c.MaxAttempts > 0 {
		return c.MaxAttempts
	}
	return 5
}

func (c *Canceler) Run(ctx context.Context) error {
	timer := time.NewTimer(0)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-timer.C:
			if err := c.Once(ctx); err != nil && ctx.Err() == nil {
				c.logger().Error("advance request cancellations", "error", err)
			}
			timer.Reset(c.interval())
		}
	}
}

func (c *Canceler) Once(ctx context.Context) error {
	if emergency, ok := c.Store.(interface {
		CancelEmergencyRequests(context.Context, int) error
	}); ok {
		if err := emergency.CancelEmergencyRequests(ctx, c.batch()); err != nil {
			return err
		}
	}
	if deadlineCanceler, ok := c.Store.(interface {
		CancelExpiredSubagentRequests(context.Context, int) (int64, error)
	}); ok {
		if _, err := deadlineCanceler.CancelExpiredSubagentRequests(ctx, c.batch()); err != nil {
			return err
		}
	}
	queued, err := c.Store.SettleQueuedCancellations(ctx, c.batch())
	if err != nil {
		return err
	}
	for _, item := range queued {
		attrs := []any{
			"tenant_id", item.TenantID,
			"agent_id", item.AgentID.String(),
			"request_id", item.ID.String(),
			"state", "cancelled",
		}
		if item.ActorSubmissionID != nil {
			attrs = append(attrs, "submission_id", *item.ActorSubmissionID)
		}
		if item.CancelReason != nil {
			attrs = append(attrs, "cancel_reason", *item.CancelReason)
		}
		audit.Log(c.logger(), "request.cancel", audit.ResultSuccess, attrs...)
		metrics.IncWaitCancel("cancelled")
		metrics.IncRequestTerminal("failed")
	}
	// Claim one admitted cancel candidate at a time so each item gets its own
	// lease immediately before processing; a slow first item cannot expire a
	// later item's lease or inflate its cancel attempts.
	for processed := 0; processed < c.batch(); processed++ {
		if ctx.Err() != nil {
			return nil
		}
		claims, err := c.Store.ClaimCancelCandidates(ctx, c.lease(), 1)
		if err != nil {
			return err
		}
		if len(claims) == 0 {
			break
		}
		c.processCancelClaim(ctx, claims[0])
	}
	return nil
}

func (c *Canceler) processCancelClaim(ctx context.Context, claim domain.CancelClaim) {
	request := claim.Request
	claimGen := claim.ClaimGen
	logger := c.logger().With(
		"tenant_id", request.TenantID, "agent_id", request.AgentID.String(),
		"request_id", request.ID.String(),
	)
	result, err := c.cancelAdmitted(ctx, request)
	if err != nil {
		if ctx.Err() != nil {
			return
		}
		if IsAggregateDeferred(err) {
			next := c.now().Add(deliveryBackoff(claim.Attempt+1, c.RetryBase, c.RetryMax))
			if deferrer, ok := c.Store.(interface {
				DeferCancel(context.Context, uuid.UUID, int64, time.Time) (bool, error)
			}); ok {
				if _, deferErr := deferrer.DeferCancel(ctx, request.ID, claimGen, next); deferErr != nil {
					logger.Error("defer cancel during aggregate suspend", "claim_gen", claimGen, "error", deferErr)
					return
				}
			}
			logger.Info("cancel deferred while dedicated aggregate suspends",
				"claim_gen", claimGen, "next_attempt_at", next)
			return
		}
		logger.Warn("cancel admitted request failed", "error", err)
		attempts := claim.Attempt + 1
		next := c.now()
		if attempts < c.maxAttempts() {
			next = c.now().Add(deliveryBackoff(attempts, c.RetryBase, c.RetryMax))
		}
		storedAttempts, recorded, recordErr := c.Store.RecordCancelFailure(ctx, request.ID, claimGen, next)
		if recordErr != nil {
			logger.Error("record cancel failure", "error", recordErr)
			return
		}
		if !recorded {
			logger.Info("stale cancel claim result ignored", "result", "failure")
			return
		}
		c.auditCancel(audit.ResultFailure, "error", request, storedAttempts)
		if storedAttempts >= c.maxAttempts() {
			c.settleUnconfirmed(ctx, request, claimGen, storedAttempts, logger)
			return
		}
		metrics.IncWaitCancel("retry")
		return
	}
	accepted, err := c.Store.MarkCancelAccepted(ctx, request.ID, claimGen)
	if err != nil {
		logger.Error("mark cancel accepted", "error", err)
		return
	}
	if !accepted {
		logger.Info("stale cancel claim result ignored", "result", "accepted")
		return
	}
	c.auditCancel(audit.ResultSuccess, result.State, request, claim.Attempt)
	metrics.IncWaitCancel("accepted")
}

func (c *Canceler) settleUnconfirmed(ctx context.Context, request domain.Request, claimGen int64,
	attempts int, logger *slog.Logger) {
	settled, err := c.Store.SettleCancelUnconfirmed(ctx, request.ID, claimGen, "cancel_unconfirmed")
	if err != nil {
		logger.Error("settle cancel unconfirmed", "error", err)
		return
	}
	if !settled {
		logger.Info("stale cancel claim result ignored", "result", "cancel_unconfirmed")
		return
	}
	logger.Warn("cancel unconfirmed after max attempts; request failed")
	c.auditCancel(audit.ResultFailure, "cancel_unconfirmed", request, attempts)
	metrics.IncWaitCancel("unconfirmed")
	metrics.IncRequestTerminal("failed")
}

func (c *Canceler) auditCancel(result, state string, request domain.Request, attempt int) {
	attrs := []any{
		"tenant_id", request.TenantID,
		"agent_id", request.AgentID.String(),
		"request_id", request.ID.String(),
		"state", state,
		"attempt", attempt,
	}
	if request.ActorSubmissionID != nil {
		attrs = append(attrs, "submission_id", *request.ActorSubmissionID)
	}
	audit.Log(c.logger(), "request.cancel", result, attrs...)
}

func (c *Canceler) cancelAdmitted(ctx context.Context, request domain.Request) (actor.CancelResult, error) {
	if request.ActorSubmissionID == nil || *request.ActorSubmissionID <= 0 {
		return actor.CancelResult{}, errors.New("admitted request has no actor submission")
	}
	if c.Resolver == nil {
		return actor.CancelResult{}, errors.New("cancel resolver is not configured")
	}
	runtime, err := c.Resolver.Resolve(ctx, request)
	if err != nil {
		return actor.CancelResult{}, fmt.Errorf("resolve actor for cancel: %w", err)
	}
	dedicated := false
	op := DrainRPC{Context: ctx}
	aggregateID := request.AggregateID
	var binding domain.Binding
	if c.Store != nil && request.BindingID != uuid.Nil {
		loaded, err := c.Store.GetBinding(ctx, request.BindingID)
		if err != nil {
			return actor.CancelResult{}, fmt.Errorf("load binding for cancel: %w", err)
		}
		binding = loaded
		aggregateID = binding.AggregateID
		dedicated = binding.AggregateID != ""
		if dedicated {
			op, err = BeginDrainRPC(ctx, c.Store, request)
			if err != nil {
				return actor.CancelResult{}, err
			}
			defer op.Close()
			ctx = op.Context
			if !op.Switching() {
				if err := fenceDedicatedAggregate(ctx, c.Store, c.Resumer, request, binding, true); err != nil {
					return actor.CancelResult{}, err
				}
			}
		}
	}
	if readyErr := op.Ready(runtime); readyErr != nil {
		if dedicated && !op.Switching() && op.Check() == nil && c.Resumer != nil {
			if recoverErr := c.Resumer.RecoverAggregate(ctx, request.TenantID, request.AgentID, aggregateID); recoverErr == nil {
				readyErr = op.Ready(runtime)
			} else {
				readyErr = fmt.Errorf("%w; recover fallback: %w", readyErr, recoverErr)
			}
		}
		if readyErr != nil {
			return actor.CancelResult{}, fmt.Errorf("actor ready for cancel: %w", readyErr)
		}
	}
	cancelRuntime, ok := runtime.(actor.CancelRuntime)
	if !ok {
		return actor.CancelResult{}, fmt.Errorf("%w: resolved runtime does not expose cancel", actor.ErrCancelUnsupported)
	}
	reason := ""
	if request.CancelReason != nil {
		reason = *request.CancelReason
	}
	runes := []rune(reason)
	if len(runes) > 200 {
		reason = string(runes[:200])
	}
	if err := op.Check(); err != nil {
		return actor.CancelResult{}, err
	}
	result, err := cancelRuntime.Cancel(ctx, *request.ActorSubmissionID, reason)
	if err == nil && dedicated && !op.Switching() {
		if touchErr := touchAggregateAfterSuccess(ctx, c.Store, request, binding); touchErr != nil {
			return result, touchErr
		}
	}
	return result, err
}

func deliveryBackoff(attempts int, base, limit time.Duration) time.Duration {
	if base <= 0 {
		base = 2 * time.Second
	}
	if limit <= 0 {
		limit = time.Minute
	}
	if limit < base {
		limit = base
	}
	if attempts <= 1 {
		return base
	}
	delay := base
	for i := 1; i < attempts && delay < limit; i++ {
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
