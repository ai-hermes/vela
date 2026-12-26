package worker

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	mathrand "math/rand"
	"net/http"
	"sync"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/callback"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/ai-hermes/vela/control-plane/internal/metrics"
	"github.com/ai-hermes/vela/control-plane/internal/policy"
	"github.com/google/uuid"
)

const (
	defaultCallbackMaxAttempts = 7
	defaultCallbackBatch       = 20
	defaultCallbackInterval    = time.Second
	defaultCallbackCleanup     = time.Hour
)

// Callback retry backoff delays after failed attempts 1..6 (docs/callbacks.md
// §6.2). Failure 7 moves the delivery to dead.
var callbackRetryDelays = []time.Duration{
	time.Minute,
	5 * time.Minute,
	30 * time.Minute,
	2 * time.Hour,
	6 * time.Hour,
	12 * time.Hour,
}

// CallbackRetryDelay returns the backoff delay after the given failed attempt
// number, with ±10% jitter from randFloat (a value in [0,1)).
func CallbackRetryDelay(failedAttempt int, randFloat func() float64) time.Duration {
	if failedAttempt < 1 {
		failedAttempt = 1
	}
	index := failedAttempt - 1
	if index >= len(callbackRetryDelays) {
		index = len(callbackRetryDelays) - 1
	}
	base := callbackRetryDelays[index]
	if randFloat == nil {
		return base
	}
	jitter := (randFloat()*2 - 1) * 0.1
	return time.Duration(float64(base) * (1 + jitter))
}

type CallbackDeliveryStore interface {
	ClaimDueCallbackDeliveries(context.Context, int, int, int) (domain.CallbackClaimResult, error)
	GetCallbackEndpointForDelivery(context.Context, string, uuid.UUID) (domain.CallbackEndpoint, bool, error)
	CompleteCallbackDelivery(context.Context, uuid.UUID, time.Time, int) (bool, error)
	RetryCallbackDelivery(context.Context, uuid.UUID, time.Time, time.Duration, string, *int) (bool, error)
	DeadCallbackDelivery(context.Context, uuid.UUID, time.Time, string, *int) (bool, error)
	CleanupCallbackDeliveries(context.Context) (int64, int64, error)
	CountPendingCallbackDeliveries(context.Context) (int, error)
}

// tenantTokenUsageCleaner is implemented by stores that own the tenant token
// ledger. The hourly callback cleanup loop also prunes that ledger so no new
// background loop is needed (docs/tenant-quotas.md §3).
type tenantTokenUsageCleaner interface {
	CleanupTenantTokenUsage(context.Context) (int64, error)
}

// CallbackDeliverer delivers signed request callback events from the outbox
// (docs/callbacks.md §5–§7). It runs inside the reconciler process.
type CallbackDeliverer struct {
	Store     CallbackDeliveryStore
	KeyRing   *policy.KeyRing
	Allowlist []string
	// HTTPClient overrides the guarded outbound client (primarily tests).
	HTTPClient *http.Client
	Logger     *slog.Logger
	Interval   time.Duration
	// CleanupInterval controls the dead/delivered retention cleanup cadence.
	CleanupInterval        time.Duration
	Batch                  int
	PerEndpointConcurrency int
	MaxAttempts            int
	Now                    func() time.Time
	// Rand supplies [0,1) values for retry jitter (primarily tests).
	Rand func() float64

	clientOnce sync.Once
	client     *http.Client
}

func (d *CallbackDeliverer) logger() *slog.Logger {
	if d.Logger != nil {
		return d.Logger
	}
	return slog.Default()
}

func (d *CallbackDeliverer) interval() time.Duration {
	if d.Interval > 0 {
		return d.Interval
	}
	return defaultCallbackInterval
}

func (d *CallbackDeliverer) cleanupInterval() time.Duration {
	if d.CleanupInterval > 0 {
		return d.CleanupInterval
	}
	return defaultCallbackCleanup
}

func (d *CallbackDeliverer) batch() int {
	if d.Batch > 0 {
		return d.Batch
	}
	return defaultCallbackBatch
}

func (d *CallbackDeliverer) perEndpointConcurrency() int {
	if d.PerEndpointConcurrency > 0 {
		return d.PerEndpointConcurrency
	}
	return 4
}

func (d *CallbackDeliverer) maxAttempts() int {
	if d.MaxAttempts > 0 {
		return d.MaxAttempts
	}
	return defaultCallbackMaxAttempts
}

func (d *CallbackDeliverer) randFloat() float64 {
	if d.Rand != nil {
		return d.Rand()
	}
	return mathrand.Float64()
}

func (d *CallbackDeliverer) httpClient() *http.Client {
	d.clientOnce.Do(func() {
		if d.HTTPClient != nil {
			d.client = d.HTTPClient
			return
		}
		d.client = callback.NewHTTPClient(d.Allowlist)
	})
	return d.client
}

func (d *CallbackDeliverer) decryptSecret(endpoint domain.CallbackEndpoint) ([]byte, error) {
	if d.KeyRing == nil {
		return nil, policy.ErrSecretKeyMissing
	}
	if endpoint.SecretKeyVersion <= 0 || len(endpoint.SecretCiphertext) == 0 {
		return nil, policy.ErrKeyVersion
	}
	return d.KeyRing.Decrypt(endpoint.SecretCiphertext, endpoint.SecretKeyVersion)
}

func (d *CallbackDeliverer) Run(ctx context.Context) error {
	timer := time.NewTimer(0)
	defer timer.Stop()
	cleanupTimer := time.NewTimer(d.cleanupInterval())
	defer cleanupTimer.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-timer.C:
			if _, err := d.claimAndDispatch(ctx); err != nil && ctx.Err() == nil {
				d.logger().Error("deliver callback events", "error", err)
			}
			timer.Reset(d.interval())
		case <-cleanupTimer.C:
			if err := d.CleanupOnce(ctx); err != nil && ctx.Err() == nil {
				d.logger().Error("cleanup callback deliveries", "error", err)
			}
			cleanupTimer.Reset(d.cleanupInterval())
		}
	}
}

// Once claims and delivers one batch of due outbox rows, waiting for the
// started deliveries to settle. The production loop uses claimAndDispatch
// directly so a slow endpoint never blocks other endpoints.
func (d *CallbackDeliverer) Once(ctx context.Context) error {
	wg, err := d.claimAndDispatch(ctx)
	if err != nil {
		return err
	}
	wg.Wait()
	return nil
}

// claimAndDispatch claims due outbox rows and starts per-endpoint delivery
// goroutines without waiting for them to finish. The returned WaitGroup
// completes when all started deliveries have settled (used by tests and Once).
func (d *CallbackDeliverer) claimAndDispatch(ctx context.Context) (*sync.WaitGroup, error) {
	result, err := d.Store.ClaimDueCallbackDeliveries(ctx, d.batch(), d.perEndpointConcurrency(), d.maxAttempts())
	if err != nil {
		return nil, err
	}
	for _, event := range result.TimedOutDeadEvents {
		metrics.IncCallbackDelivery(event, "dead")
		metrics.IncCallbackDead()
	}
	if len(result.TimedOutDeadEvents) > 0 {
		d.logger().Warn("callback lease-timeout attempts exhausted; moved to dead",
			"count", len(result.TimedOutDeadEvents))
	}
	if len(result.Deliveries) == 0 {
		d.refreshPending(ctx)
		return &sync.WaitGroup{}, nil
	}

	groups := groupCallbackClaimsByEndpoint(result.Deliveries)
	var wg sync.WaitGroup
	for _, group := range groups {
		wg.Add(1)
		go func(claims []domain.CallbackDeliveryClaim) {
			defer wg.Done()
			d.deliverGroup(ctx, claims)
		}(group)
	}
	d.refreshPending(ctx)
	return &wg, nil
}

// deliverGroup delivers one endpoint's claimed rows with bounded concurrency.
// The group size already respects the global per-endpoint cap, so each claim
// runs in its own goroutine without exceeding it.
func (d *CallbackDeliverer) deliverGroup(ctx context.Context, claims []domain.CallbackDeliveryClaim) {
	var wg sync.WaitGroup
	for _, claim := range claims {
		wg.Add(1)
		go func(claim domain.CallbackDeliveryClaim) {
			defer wg.Done()
			d.process(ctx, claim)
		}(claim)
	}
	wg.Wait()
}

// groupCallbackClaimsByEndpoint partitions claims by endpoint; rows with no
// endpoint (deleted endpoint) form their own pseudo-group keyed by uuid.Nil.
func groupCallbackClaimsByEndpoint(claims []domain.CallbackDeliveryClaim) [][]domain.CallbackDeliveryClaim {
	byKey := make(map[uuid.UUID][]domain.CallbackDeliveryClaim, len(claims))
	order := make([]uuid.UUID, 0, len(claims))
	for _, claim := range claims {
		key := uuid.Nil
		if claim.Delivery.EndpointID != nil {
			key = *claim.Delivery.EndpointID
		}
		if _, exists := byKey[key]; !exists {
			order = append(order, key)
		}
		byKey[key] = append(byKey[key], claim)
	}
	groups := make([][]domain.CallbackDeliveryClaim, 0, len(order))
	for _, key := range order {
		groups = append(groups, byKey[key])
	}
	return groups
}

func (d *CallbackDeliverer) refreshPending(ctx context.Context) {
	count, err := d.Store.CountPendingCallbackDeliveries(ctx)
	if err != nil {
		if ctx.Err() == nil {
			d.logger().Warn("count pending callback deliveries", "error", err)
		}
		return
	}
	metrics.SetCallbackOutboxPending(count)
}

// CleanupOnce removes expired dead and delivered outbox rows and prunes
// tenant token ledger days older than 90 days. Each cleanup runs regardless
// of the other's outcome, and their errors are joined so a callback failure
// can neither skip the ledger pruning nor hide its error.
func (d *CallbackDeliverer) CleanupOnce(ctx context.Context) error {
	dead, delivered, callbackErr := d.Store.CleanupCallbackDeliveries(ctx)
	if callbackErr != nil {
		callbackErr = fmt.Errorf("cleanup callback deliveries: %w", callbackErr)
	} else if dead > 0 || delivered > 0 {
		d.logger().Info("cleaned callback deliveries",
			"dead_removed", dead, "delivered_removed", delivered)
	}
	var ledgerErr error
	if cleaner, ok := d.Store.(tenantTokenUsageCleaner); ok {
		removed, err := cleaner.CleanupTenantTokenUsage(ctx)
		if err != nil {
			ledgerErr = fmt.Errorf("cleanup tenant token usage: %w", err)
		} else if removed > 0 {
			d.logger().Info("cleaned tenant token usage", "days_removed", removed)
		}
	}
	return errors.Join(callbackErr, ledgerErr)
}

func (d *CallbackDeliverer) process(ctx context.Context, claim domain.CallbackDeliveryClaim) {
	delivery := claim.Delivery
	logger := d.logger().With(
		"tenant_id", delivery.TenantID,
		"request_id", delivery.RequestID.String(),
		"delivery_id", delivery.ID.String(),
		"event", delivery.Event,
	)
	started := time.Now()
	if delivery.EndpointID == nil {
		d.finishDead(ctx, logger, claim, "endpoint_deleted", nil, started)
		return
	}
	endpoint, found, err := d.Store.GetCallbackEndpointForDelivery(ctx, delivery.TenantID, *delivery.EndpointID)
	if err != nil {
		logger.Error("load callback endpoint for delivery", "error", err)
		return
	}
	if !found {
		d.finishDead(ctx, logger, claim, "endpoint_deleted", nil, started)
		return
	}
	if !endpoint.Enabled {
		d.finishDead(ctx, logger, claim, "endpoint_disabled", nil, started)
		return
	}
	secret, err := d.decryptSecret(endpoint)
	if err != nil {
		d.finishFailure(ctx, logger, claim, "secret_unavailable", nil, started)
		return
	}
	body, err := callback.WithAttempt(delivery.Payload, delivery.Attempts+1)
	if err != nil {
		logger.Error("encode callback payload for delivery", "error", err)
		d.finishFailure(ctx, logger, claim, "network", nil, started)
		return
	}
	statusCode, sendErr := callback.Send(ctx, d.httpClient(), callback.Delivery{
		DeliveryID: delivery.ID.String(),
		EndpointID: endpoint.ID.String(),
		URL:        endpoint.URL,
		TimeoutMS:  endpoint.TimeoutMS,
		Event:      delivery.Event,
		Body:       body,
		Secret:     secret,
	})
	if sendErr == nil {
		written, writeErr := d.Store.CompleteCallbackDelivery(ctx, delivery.ID, claim.LeaseUntil, statusCode)
		if writeErr != nil {
			logger.Error("record callback delivery success", "error", writeErr)
			return
		}
		if !written {
			logger.Info("stale callback lease result ignored", "result", "delivered")
			return
		}
		metrics.IncCallbackDelivery(delivery.Event, "delivered")
		metrics.ObserveCallbackDeliveryDuration(time.Since(started))
		logger.Info("callback delivered", "status_code", statusCode)
		return
	}
	if ctx.Err() != nil {
		return
	}
	kind := callback.ErrorKind(sendErr)
	var statusValue *int
	var sendResponseStatus int
	var sendErrValue *callback.Error
	if errors.As(sendErr, &sendErrValue) && sendErrValue.Status > 0 {
		sendResponseStatus = sendErrValue.Status
		value := sendResponseStatus
		statusValue = &value
	}
	code := callbackErrorCode(kind)
	if code == "http_status" && sendResponseStatus == http.StatusGone {
		code = "gone"
	}
	if code == "gone" {
		d.finishDead(ctx, logger, claim, code, statusValue, started)
		return
	}
	d.finishFailure(ctx, logger, claim, code, statusValue, started)
}

func callbackErrorCode(kind string) string {
	switch kind {
	case "timeout", "network", "blocked", "http_status", "secret_unavailable":
		return kind
	default:
		return "network"
	}
}

func (d *CallbackDeliverer) finishFailure(ctx context.Context, logger *slog.Logger,
	claim domain.CallbackDeliveryClaim, code string, statusCode *int, started time.Time) {
	delivery := claim.Delivery
	failedAttempt := delivery.Attempts + 1
	if failedAttempt >= d.maxAttempts() {
		d.finishDead(ctx, logger, claim, code, statusCode, started)
		return
	}
	delay := CallbackRetryDelay(failedAttempt, d.randFloat)
	written, err := d.Store.RetryCallbackDelivery(ctx, delivery.ID, claim.LeaseUntil,
		delay, code, statusCode)
	if err != nil {
		logger.Error("record callback delivery retry", "error", err, "code", code)
		return
	}
	if !written {
		logger.Info("stale callback lease result ignored", "result", "retry")
		return
	}
	metrics.IncCallbackDelivery(delivery.Event, "retry")
	metrics.ObserveCallbackDeliveryDuration(time.Since(started))
	logger.Warn("callback delivery failed; retry scheduled",
		"attempt", failedAttempt, "code", code, "next_delay_seconds", delay.Seconds())
}

func (d *CallbackDeliverer) finishDead(ctx context.Context, logger *slog.Logger,
	claim domain.CallbackDeliveryClaim, code string, statusCode *int, started time.Time) {
	delivery := claim.Delivery
	written, err := d.Store.DeadCallbackDelivery(ctx, delivery.ID, claim.LeaseUntil, code, statusCode)
	if err != nil {
		logger.Error("record callback delivery dead", "error", err, "code", code)
		return
	}
	if !written {
		logger.Info("stale callback lease result ignored", "result", "dead")
		return
	}
	metrics.IncCallbackDelivery(delivery.Event, "dead")
	metrics.IncCallbackDead()
	metrics.ObserveCallbackDeliveryDuration(time.Since(started))
	logger.Warn("callback delivery moved to dead", "code", code, "attempts", delivery.Attempts+1)
}
