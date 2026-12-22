package worker

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/actor"
	"github.com/ai-hermes/vela/control-plane/internal/audit"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

var ErrResolutionUnsupported = errors.New("resolution handler is unsupported")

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
	var permanent *permanentDeliveryError
	if errors.As(err, &permanent) {
		return true
	}
	return errors.Is(err, ErrResolutionUnsupported) ||
		errors.Is(err, actor.ErrSubmissionNotFound) ||
		errors.Is(err, actor.ErrInputInvalid) ||
		errors.Is(err, actor.ErrInputTooLarge) ||
		errors.Is(err, actor.ErrInputUnsupported) ||
		errors.Is(err, actor.ErrHarnessConflict)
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
// suspended dedicated Actor first when needed.
type SubmissionInputHandler struct {
	Store    BindingGetter
	Resolver actor.RequestResolver
	Resumer  DedicatedResumer
}

func (h SubmissionInputHandler) Deliver(ctx context.Context, wait domain.RequestWait, request domain.Request) error {
	if wait.ResolutionKind == nil || strings.TrimSpace(*wait.ResolutionKind) == "" {
		return permanentDelivery(fmt.Errorf("wait %s has no resolution kind", wait.ID))
	}
	if wait.PendingID == nil || strings.TrimSpace(*wait.PendingID) == "" {
		return permanentDelivery(fmt.Errorf("wait %s has no pending id", wait.ID))
	}
	if request.Status != "admitted" {
		return permanentDelivery(fmt.Errorf("wait %s request %s is %s", wait.ID, request.ID, request.Status))
	}
	submissionID := int64(0)
	if request.ActorSubmissionID != nil {
		submissionID = *request.ActorSubmissionID
	} else if wait.SubmissionID != nil {
		submissionID = *wait.SubmissionID
	}
	if submissionID <= 0 {
		return permanentDelivery(fmt.Errorf("wait %s has no actor submission", wait.ID))
	}
	if h.Resolver == nil {
		return errors.New("wait delivery resolver is not configured")
	}
	runtime, err := h.Resolver.Resolve(ctx, request)
	if err != nil {
		if errors.Is(err, actor.ErrHarnessConflict) {
			return permanentDelivery(err)
		}
		return fmt.Errorf("resolve actor for wait delivery: %w", err)
	}
	dedicated := false
	aggregateID := request.AggregateID
	if h.Resumer != nil && h.Store != nil && request.BindingID != uuid.Nil {
		binding, err := h.Store.GetBinding(ctx, request.BindingID)
		if err != nil {
			return fmt.Errorf("load binding for wait delivery: %w", err)
		}
		aggregateID = binding.AggregateID
		dedicated = binding.AggregateID != ""
		if dedicated {
			if err := h.Resumer.ResumeAggregate(ctx, request.TenantID, request.AgentID, binding.AggregateID); err != nil {
				return fmt.Errorf("resume dedicated actor for wait delivery: %w", err)
			}
		}
	}
	if readyErr := runtime.Ready(ctx); readyErr != nil {
		if errors.Is(readyErr, actor.ErrHarnessConflict) {
			return permanentDelivery(readyErr)
		}
		if dedicated {
			if recoverErr := h.Resumer.RecoverAggregate(ctx, request.TenantID, request.AgentID, aggregateID); recoverErr == nil {
				readyErr = runtime.Ready(ctx)
			} else {
				readyErr = fmt.Errorf("%w; recover fallback: %w", readyErr, recoverErr)
			}
		}
		if readyErr != nil {
			if errors.Is(readyErr, actor.ErrHarnessConflict) {
				return permanentDelivery(readyErr)
			}
			return fmt.Errorf("actor ready for wait delivery: %w", readyErr)
		}
	}
	inputRuntime, ok := runtime.(actor.InputRuntime)
	if !ok {
		return permanentDelivery(fmt.Errorf("%w: resolved runtime does not expose input", actor.ErrInputUnsupported))
	}
	payload := wait.Resolution
	if len(bytes.TrimSpace(payload)) == 0 {
		payload = json.RawMessage(`{}`)
	}
	_, err = inputRuntime.Input(ctx, submissionID, actor.InputRequest{
		IdempotencyKey: "cpw:" + wait.ID.String(),
		Target:         *wait.PendingID,
		Kind:           *wait.ResolutionKind,
		Payload:        payload,
	})
	if err != nil {
		return err
	}
	return nil
}

// NewResolutionHandlers registers the handlers implemented in this batch and
// explicit unsupported placeholders for future subject types.
func NewResolutionHandlers(store BindingGetter, resolver actor.RequestResolver, resumer DedicatedResumer) ResolutionHandlers {
	return ResolutionHandlers{
		"submission_input": SubmissionInputHandler{Store: store, Resolver: resolver, Resumer: resumer},
		"config_revision":  UnsupportedResolutionHandler{SubjectType: "config_revision"},
		"policy_decision":  UnsupportedResolutionHandler{SubjectType: "policy_decision"},
	}
}

type WaitDeliveryStore interface {
	ClaimDueWaits(context.Context, string, time.Duration, int) ([]domain.WaitClaim, error)
	AcceptWait(context.Context, uuid.UUID, int64) (bool, error)
	RetryWaitDelivery(context.Context, uuid.UUID, int64, time.Time, string) (bool, error)
	VoidWaitDelivery(context.Context, uuid.UUID, int64, string, string) (bool, error)
	GetRequestByID(context.Context, uuid.UUID) (domain.Request, error)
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
	claims, err := d.Store.ClaimDueWaits(ctx, d.owner(), d.lease(), d.batch())
	if err != nil {
		return err
	}
	for _, claim := range claims {
		if ctx.Err() != nil {
			return nil
		}
		d.process(ctx, claim)
	}
	return nil
}

func (d *WaitDeliverer) process(ctx context.Context, claim domain.WaitClaim) {
	wait := claim.Wait
	logger := d.logger().With(
		"tenant_id", wait.TenantID, "agent_id", wait.AgentID.String(),
		"wait_id", wait.ID.String(), "subject_type", wait.SubjectType, "kind", wait.Kind,
	)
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
		return
	}
	if ctx.Err() != nil {
		return
	}
	if isPermanentDeliveryError(err) {
		attempts := wait.DeliveryAttempts + 1
		voided, voidErr := d.Store.VoidWaitDelivery(ctx, wait.ID, claim.ClaimGen,
			err.Error(), "wait_delivery_failed")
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
		return
	}
	attempts := wait.DeliveryAttempts + 1
	if attempts >= d.maxAttempts() {
		voided, voidErr := d.Store.VoidWaitDelivery(ctx, wait.ID, claim.ClaimGen,
			err.Error(), "wait_delivery_failed")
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
}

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
	ScheduleCancelRetry(context.Context, uuid.UUID, int, time.Time) (bool, error)
	SettleCancelUnconfirmed(context.Context, uuid.UUID, int, string) (bool, error)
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
	}
	claims, err := c.Store.ClaimCancelCandidates(ctx, c.lease(), c.batch())
	if err != nil {
		return err
	}
	for _, claim := range claims {
		if ctx.Err() != nil {
			return nil
		}
		c.processCancelClaim(ctx, claim)
	}
	return nil
}

func (c *Canceler) processCancelClaim(ctx context.Context, claim domain.CancelClaim) {
	request := claim.Request
	attempt := claim.Attempt
	logger := c.logger().With(
		"tenant_id", request.TenantID, "agent_id", request.AgentID.String(),
		"request_id", request.ID.String(), "attempt", attempt,
	)
	auditBase := func(result, state string, extra ...any) {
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
		attrs = append(attrs, extra...)
		audit.Log(c.logger(), "request.cancel", result, attrs...)
	}
	result, err := c.cancelAdmitted(ctx, request)
	if ctx.Err() != nil {
		return
	}
	if err != nil {
		logger.Warn("cancel admitted request failed", "error", err)
		auditBase(audit.ResultFailure, "error")
		if attempt >= c.maxAttempts() {
			c.settleUnconfirmed(ctx, request, attempt, logger, auditBase)
			return
		}
		next := c.now().Add(deliveryBackoff(attempt, c.RetryBase, c.RetryMax))
		if _, scheduleErr := c.Store.ScheduleCancelRetry(ctx, request.ID, attempt, next); scheduleErr != nil {
			logger.Error("schedule cancel retry", "error", scheduleErr)
		}
		return
	}
	auditBase(audit.ResultSuccess, result.State)
	if result.State == "settled" {
		next := c.now().Add(deliveryBackoff(attempt, c.RetryBase, c.RetryMax))
		if _, scheduleErr := c.Store.ScheduleCancelRetry(ctx, request.ID, attempt, next); scheduleErr != nil {
			logger.Error("schedule cancel terminal observation", "error", scheduleErr)
		}
		return
	}
	if attempt >= c.maxAttempts() {
		c.settleUnconfirmed(ctx, request, attempt, logger, auditBase)
		return
	}
	next := c.now().Add(deliveryBackoff(attempt, c.RetryBase, c.RetryMax))
	if _, scheduleErr := c.Store.ScheduleCancelRetry(ctx, request.ID, attempt, next); scheduleErr != nil {
		logger.Error("schedule cancel retry", "error", scheduleErr)
	}
}

func (c *Canceler) settleUnconfirmed(ctx context.Context, request domain.Request, attempt int,
	logger *slog.Logger, auditBase func(string, string, ...any)) {
	settled, err := c.Store.SettleCancelUnconfirmed(ctx, request.ID, attempt, "cancel_unconfirmed")
	if err != nil {
		logger.Error("settle cancel unconfirmed", "error", err)
		return
	}
	if !settled {
		logger.Info("stale cancel claim result ignored", "result", "cancel_unconfirmed")
		return
	}
	logger.Warn("cancel unconfirmed after max attempts; request failed")
	auditBase(audit.ResultFailure, "cancel_unconfirmed")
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
	aggregateID := request.AggregateID
	if c.Resumer != nil && c.Store != nil && request.BindingID != uuid.Nil {
		binding, err := c.Store.GetBinding(ctx, request.BindingID)
		if err != nil {
			return actor.CancelResult{}, fmt.Errorf("load binding for cancel: %w", err)
		}
		aggregateID = binding.AggregateID
		dedicated = binding.AggregateID != ""
		if dedicated {
			if err := c.Resumer.ResumeAggregate(ctx, request.TenantID, request.AgentID, binding.AggregateID); err != nil {
				return actor.CancelResult{}, fmt.Errorf("resume dedicated actor for cancel: %w", err)
			}
		}
	}
	if readyErr := runtime.Ready(ctx); readyErr != nil {
		if dedicated {
			if recoverErr := c.Resumer.RecoverAggregate(ctx, request.TenantID, request.AgentID, aggregateID); recoverErr == nil {
				readyErr = runtime.Ready(ctx)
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
	return cancelRuntime.Cancel(ctx, *request.ActorSubmissionID, reason)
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
