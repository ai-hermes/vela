package worker

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"sync"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/actor"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/ai-hermes/vela/control-plane/internal/metrics"
)

// HarvestStep is one ordered phase of request harvest. Steps run after the
// runtime reports a terminal state and before the request is settled, so they
// may read data that is only available while the Actor still knows the
// submission. A step returns the value recorded under its Name() in
// agent_requests.harvest (for example "complete" or "unavailable").
//
// Steps must be idempotent: a worker whose lease expires can lose the claim,
// and another worker then reruns the whole pipeline. Steps must also honor the
// context deadline; the framework records every unexecuted step as
// "unavailable" once the harvest deadline passes.
type HarvestStep interface {
	Name() string
	Harvest(ctx context.Context, request HarvestRequest) (string, error)
}

// HarvestRequest is the input to one harvest step.
type HarvestRequest struct {
	Request    domain.Request
	Settlement domain.SettleRequestInput
	// Runtime resolves the Actor for this request. It is lazy so steps that
	// only need the terminal result (for example artifact import) do not
	// require a reachable Actor.
	Runtime func(context.Context) (actor.Runtime, error)
	// Deadline is the absolute end of all harvest steps for this request.
	Deadline time.Time
}

// HarvestStore is the persistence contract for the harvest worker.
type HarvestStore interface {
	ClaimPendingHarvests(context.Context, string, time.Duration, int) ([]domain.HarvestClaim, error)
	CompleteHarvest(context.Context, domain.HarvestClaim, json.RawMessage, bool) (bool, error)
}

// Harvester claims staged requests, runs the configured steps in order, and
// settles each request in the same transaction that stores the harvest result.
// Callbacks are inserted by that settlement, so they always follow harvest.
type Harvester struct {
	Store       HarvestStore
	Resolver    actor.RequestResolver
	Steps       []HarvestStep
	Interval    time.Duration
	Concurrency int
	Timeout     time.Duration
	// Lease must exceed the worst-case step duration. It defaults to twice
	// Timeout so a slow request is not reclaimed while it is still running.
	Lease  time.Duration
	Owner  string
	Logger *slog.Logger
}

// Run starts the harvest loop. It returns nil when the context is cancelled.
func (h *Harvester) Run(ctx context.Context) error {
	if h.Store == nil {
		return nil
	}
	timer := time.NewTimer(0)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-timer.C:
			h.once(ctx)
			timer.Reset(h.interval())
		}
	}
}

func (h *Harvester) once(ctx context.Context) {
	claims, err := h.Store.ClaimPendingHarvests(ctx, h.owner(), h.lease(), h.concurrency())
	if err != nil {
		h.logger().Error("claim pending request harvests", "error", err)
		return
	}
	if len(claims) == 0 {
		return
	}
	var wg sync.WaitGroup
	for _, claim := range claims {
		wg.Add(1)
		go func(claim domain.HarvestClaim) {
			defer wg.Done()
			h.harvest(ctx, claim)
		}(claim)
	}
	wg.Wait()
}

func (h *Harvester) harvest(ctx context.Context, claim domain.HarvestClaim) {
	started := time.Now()
	stepCtx, cancel := h.stepContext(ctx, claim)
	defer cancel()
	result := make(map[string]string, len(h.Steps))
	timedOut := !claim.DeadlineAt.IsZero() && !time.Now().Before(claim.DeadlineAt)
	for _, step := range h.Steps {
		value := "unavailable"
		if stepCtx.Err() == nil {
			value = h.runStep(stepCtx, step, claim)
		}
		timedOut = timedOut || errors.Is(stepCtx.Err(), context.DeadlineExceeded)
		result[step.Name()] = value
		metrics.IncRequestHarvest(step.Name(), value)
	}
	metrics.ObserveRequestHarvestDuration(time.Since(started).Seconds())
	harvest, err := json.Marshal(result)
	if err != nil {
		// map[string]string is always marshalable; keep the failure explicit.
		h.logger().Error("encode request harvest result", "request_id", claim.Request.ID, "error", err)
		return
	}
	// Settlement must finish even when the step deadline has already expired.
	// Use the parent context, not the cancelled step context.
	settled, err := h.Store.CompleteHarvest(ctx, claim, harvest, timedOut)
	if err != nil {
		h.logger().Error("complete request harvest", "request_id", claim.Request.ID, "error", err)
		return
	}
	if !settled {
		h.logger().Warn("request harvest lease was lost", "request_id", claim.Request.ID, "owner", claim.LeaseOwner)
		return
	}
	metrics.IncRequestTerminal(claim.Settlement.Status)
}

func (h *Harvester) runStep(ctx context.Context, step HarvestStep, claim domain.HarvestClaim) string {
	value, err := step.Harvest(ctx, HarvestRequest{
		Request:    claim.Request,
		Settlement: claim.Settlement,
		Runtime: func(ctx context.Context) (actor.Runtime, error) {
			if h.Resolver == nil {
				return nil, errHarvestResolverUnavailable
			}
			return h.Resolver.Resolve(ctx, claim.Request)
		},
		Deadline: claim.DeadlineAt,
	})
	if err != nil {
		h.logger().Warn("request harvest step failed",
			"request_id", claim.Request.ID, "step", step.Name(), "error", err)
		return "unavailable"
	}
	if value == "" {
		return "unavailable"
	}
	return value
}

var errHarvestResolverUnavailable = errors.New("harvest runtime resolver is not configured")

func (h *Harvester) stepContext(ctx context.Context, claim domain.HarvestClaim) (context.Context, context.CancelFunc) {
	if !claim.DeadlineAt.IsZero() {
		remaining := time.Until(claim.DeadlineAt)
		if remaining <= 0 {
			cancelled, cancel := context.WithCancel(ctx)
			cancel()
			return cancelled, cancel
		}
		return context.WithTimeout(ctx, remaining)
	}
	return context.WithTimeout(ctx, h.timeout())
}

// UnavailableHarvest builds the harvest object for a terminal path that cannot
// run harvest (lost Actor, unreachable runtime, forced cancellation).
func UnavailableHarvest(steps []HarvestStep) json.RawMessage {
	result := make(map[string]string, len(steps))
	for _, step := range steps {
		result[step.Name()] = "unavailable"
	}
	harvest, _ := json.Marshal(result)
	return harvest
}

// HarvestStepNames returns the harvest keys in pipeline order. The store uses
// the same names for terminal paths that bypass the worker and must record
// every step as unavailable.
func HarvestStepNames(steps []HarvestStep) []string {
	names := make([]string, 0, len(steps))
	for _, step := range steps {
		names = append(names, step.Name())
	}
	return names
}

func (h *Harvester) interval() time.Duration {
	if h.Interval <= 0 {
		return time.Second
	}
	return h.Interval
}

func (h *Harvester) concurrency() int {
	if h.Concurrency <= 0 {
		return 1
	}
	return h.Concurrency
}

func (h *Harvester) timeout() time.Duration {
	if h.Timeout <= 0 {
		return 120 * time.Second
	}
	return h.Timeout
}

func (h *Harvester) lease() time.Duration {
	if h.Lease <= 0 {
		return 2 * h.timeout()
	}
	return h.Lease
}

func (h *Harvester) owner() string {
	if h.Owner == "" {
		return "harvester"
	}
	return h.Owner
}

func (h *Harvester) logger() *slog.Logger {
	if h.Logger == nil {
		return slog.Default()
	}
	return h.Logger
}
