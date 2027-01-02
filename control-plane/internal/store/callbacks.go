package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/callback"
	"github.com/ai-hermes/vela/control-plane/internal/db"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"
)

// ErrCallbackEndpointNotRegistered is returned when a submitted callbackUrl
// does not byte-match an enabled endpoint in the tenant/agent scope.
var ErrCallbackEndpointNotRegistered = errors.New("callback endpoint not registered")

// Redrive conflict errors (docs/callbacks.md §6.3). Unknown or cross-tenant
// deliveries surface as pgx.ErrNoRows (404).
var (
	ErrCallbackDeliveryNotDead  = errors.New("callback delivery is not dead")
	ErrCallbackEndpointDisabled = errors.New("callback endpoint is disabled")
	ErrCallbackEndpointDeleted  = errors.New("callback endpoint is deleted")
)

func callbackEndpointFromDB(row db.VelaCallbackEndpoint) domain.CallbackEndpoint {
	endpoint := domain.CallbackEndpoint{
		ID: row.ID, TenantID: row.TenantID, URL: row.URL, Enabled: row.Enabled,
		Events: append([]string(nil), row.Events...), TimeoutMS: int(row.TimeoutMs),
		HasSecret:        len(row.SecretCiphertext) > 0,
		SecretCiphertext: append([]byte(nil), row.SecretCiphertext...),
		SecretKeyVersion: int(row.SecretKeyVersion),
	}
	if row.AgentID.Valid {
		value := row.AgentID.UUID
		endpoint.AgentID = &value
	}
	if row.CreatedAt.Valid {
		endpoint.CreatedAt = row.CreatedAt.Time
	}
	if row.UpdatedAt.Valid {
		endpoint.UpdatedAt = row.UpdatedAt.Time
	}
	return endpoint
}

func (s *Store) CreateCallbackEndpoint(ctx context.Context, endpoint domain.CallbackEndpoint) (domain.CallbackEndpoint, error) {
	params := db.InsertCallbackEndpointParams{
		ID: endpoint.ID, TenantID: endpoint.TenantID, URL: endpoint.URL,
		Enabled: endpoint.Enabled, Events: endpoint.Events, TimeoutMs: int32(endpoint.TimeoutMS),
		SecretCiphertext: endpoint.SecretCiphertext, SecretKeyVersion: int32(endpoint.SecretKeyVersion),
	}
	if endpoint.AgentID != nil {
		params.AgentID = uuid.NullUUID{UUID: *endpoint.AgentID, Valid: true}
	}
	row, err := s.queries.InsertCallbackEndpoint(ctx, params)
	if err != nil {
		return domain.CallbackEndpoint{}, registryError(err)
	}
	return callbackEndpointFromDB(row), nil
}

func (s *Store) ListCallbackEndpoints(ctx context.Context, tenantID string) ([]domain.CallbackEndpoint, error) {
	rows, err := s.queries.ListCallbackEndpoints(ctx, tenantID)
	if err != nil {
		return nil, fmt.Errorf("list callback endpoints: %w", err)
	}
	endpoints := make([]domain.CallbackEndpoint, 0, len(rows))
	for _, row := range rows {
		endpoints = append(endpoints, callbackEndpointFromDB(row))
	}
	return endpoints, nil
}

func (s *Store) GetCallbackEndpoint(ctx context.Context, tenantID string, id uuid.UUID) (domain.CallbackEndpoint, error) {
	row, err := s.queries.GetCallbackEndpoint(ctx, db.GetCallbackEndpointParams{TenantID: tenantID, ID: id})
	if err != nil {
		return domain.CallbackEndpoint{}, err
	}
	return callbackEndpointFromDB(row), nil
}

func (s *Store) UpdateCallbackEndpoint(ctx context.Context, endpoint domain.CallbackEndpoint) (domain.CallbackEndpoint, error) {
	params := db.UpdateCallbackEndpointParams{
		TenantID: endpoint.TenantID, ID: endpoint.ID,
		Enabled: endpoint.Enabled, Events: endpoint.Events, TimeoutMs: int32(endpoint.TimeoutMS),
		SecretCiphertext: endpoint.SecretCiphertext, SecretKeyVersion: int32(endpoint.SecretKeyVersion),
	}
	if endpoint.AgentID != nil {
		params.AgentID = uuid.NullUUID{UUID: *endpoint.AgentID, Valid: true}
	}
	row, err := s.queries.UpdateCallbackEndpoint(ctx, params)
	if err != nil {
		return domain.CallbackEndpoint{}, registryError(err)
	}
	return callbackEndpointFromDB(row), nil
}

func (s *Store) DeleteCallbackEndpoint(ctx context.Context, tenantID string, id uuid.UUID) error {
	rows, err := s.queries.DeleteCallbackEndpoint(ctx, db.DeleteCallbackEndpointParams{TenantID: tenantID, ID: id})
	if err != nil {
		return fmt.Errorf("delete callback endpoint: %w", err)
	}
	if rows == 0 {
		return pgx.ErrNoRows
	}
	return nil
}

// ResolveCallbackEndpointForRequest resolves an exact callbackUrl match against
// enabled endpoints in the tenant whose agent_id is null or equals agentID.
func (s *Store) ResolveCallbackEndpointForRequest(ctx context.Context, tenantID string, agentID uuid.UUID, rawURL string) (uuid.UUID, error) {
	id, err := s.queries.ResolveCallbackEndpointForRequest(ctx, db.ResolveCallbackEndpointForRequestParams{
		TenantID: tenantID, URL: rawURL, AgentID: agentID,
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return uuid.Nil, ErrCallbackEndpointNotRegistered
	}
	if err != nil {
		return uuid.Nil, fmt.Errorf("resolve callback endpoint: %w", err)
	}
	return id, nil
}

// isCallbackEndpointForeignKeyViolation identifies the request -> endpoint FK.
// The resolving SELECT takes FOR KEY SHARE so a concurrent endpoint delete
// waits instead of racing this insert; this mapping is a defensive fallback to
// the documented 4xx instead of surfacing 503.
func isCallbackEndpointForeignKeyViolation(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && pgErr.Code == "23503" &&
		pgErr.ConstraintName == "agent_requests_callback_endpoint_id_fkey"
}

// resolveCallbackEndpointTx resolves and key-share-locks the endpoint inside
// the submit transaction so a concurrent delete waits for the request insert.
func resolveCallbackEndpointTx(ctx context.Context, q *db.Queries, tenantID string, agentID uuid.UUID, rawURL *string) (uuid.NullUUID, error) {
	if rawURL == nil {
		return uuid.NullUUID{}, nil
	}
	id, err := q.ResolveCallbackEndpointForRequest(ctx, db.ResolveCallbackEndpointForRequestParams{
		TenantID: tenantID, URL: *rawURL, AgentID: agentID,
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return uuid.NullUUID{}, ErrCallbackEndpointNotRegistered
	}
	if err != nil {
		return uuid.NullUUID{}, fmt.Errorf("resolve callback endpoint: %w", err)
	}
	return uuid.NullUUID{UUID: id, Valid: true}, nil
}

// maxCallbackPayloadBytes stays below the callback_deliveries payload CHECK
// (64 KiB of jsonb text) to leave room for PostgreSQL jsonb formatting.
const maxCallbackPayloadBytes = 48 << 10

func callbackEventsContain(events []string, event string) bool {
	for _, candidate := range events {
		if candidate == event {
			return true
		}
	}
	return false
}

func buildCallbackRequestPayload(row db.VelaAgentRequest, callbackURL pgtype.Text, waiting bool) callback.RequestPayload {
	payload := callback.RequestPayload{
		ID: row.ID.String(), TenantID: row.TenantID, AgentID: row.AgentID.String(),
		HarnessID: row.HarnessID, RequestID: row.RequestID, AggregateID: row.AggregateID,
		PromptHash: row.PromptHash, Model: decodeRequestModel(row.Model),
		Status: row.Status, Waiting: waiting,
	}
	if row.CancelReason.Valid {
		payload.Cancellation = domain.RequestCancellationFor(
			row.Status,
			row.CancelReason.String,
			row.ActorSubmissionID.Valid,
			row.Result,
		)
	}
	if row.ActorSubmissionID.Valid {
		value := row.ActorSubmissionID.Int64
		payload.ActorSubmissionID = &value
	}
	if row.LastError.Valid {
		value := row.LastError.String
		payload.LastError = &value
	}
	if row.ParentRequestID.Valid {
		value := row.ParentRequestID.UUID.String()
		payload.ParentRequestID = &value
	}
	if row.BudgetTokens.Valid {
		value := row.BudgetTokens.Int64
		payload.BudgetTokens = &value
	}
	if row.BudgetDeadlineAt.Valid {
		value := row.BudgetDeadlineAt.Time.UTC()
		payload.BudgetDeadlineAt = &value
	}
	if len(row.Artifacts) > 0 {
		payload.Artifacts = append(json.RawMessage(nil), row.Artifacts...)
	}
	if callbackURL.Valid {
		value := callbackURL.String
		payload.CallbackURL = &value
	}
	if row.CreatedAt.Valid {
		payload.CreatedAt = row.CreatedAt.Time.UTC()
	}
	if row.UpdatedAt.Valid {
		payload.UpdatedAt = row.UpdatedAt.Time.UTC()
	}
	return payload
}

// marshalBoundedCallbackPayload serializes the event payload while keeping it
// within the 64 KiB outbox bound. Prompt, result and raw arguments are never
// part of the payload; optional metadata is dropped first if it does not fit.
func marshalBoundedCallbackPayload(payload callback.EventPayload) ([]byte, error) {
	payload.OccurredAt = payload.OccurredAt.UTC()
	if payload.PendingInput != nil {
		payload.PendingInput.DeadlineAt = payload.PendingInput.DeadlineAt.UTC()
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		return nil, err
	}
	if len(raw) <= maxCallbackPayloadBytes {
		return raw, nil
	}
	payload.Request.Artifacts = nil
	if raw, err = json.Marshal(payload); err != nil {
		return nil, err
	}
	if len(raw) <= maxCallbackPayloadBytes {
		return raw, nil
	}
	if payload.PendingInput != nil {
		payload.PendingInput.Name = truncateProtectedText(payload.PendingInput.Name, 256)
		payload.PendingInput.Summary = truncateProtectedText(payload.PendingInput.Summary, 1024)
	}
	if payload.Request.LastError != nil {
		value := truncateProtectedText(*payload.Request.LastError, 512)
		payload.Request.LastError = &value
	}
	if raw, err = json.Marshal(payload); err != nil {
		return nil, err
	}
	if len(raw) <= maxCallbackPayloadBytes {
		return raw, nil
	}
	// D3d: the settlement-time producedArtifacts snapshot is optional event
	// metadata. Drop it before the core-only fallback so an oversized artifact
	// set cannot block the terminal callback; the snapshot itself stays durable
	// for SSE replay.
	payload.Request.ProducedArtifacts = nil
	if raw, err = json.Marshal(payload); err != nil {
		return nil, err
	}
	if len(raw) <= maxCallbackPayloadBytes {
		return raw, nil
	}
	// Last resort: keep only the bounded core list-shaped fields.
	payload.Request = callback.RequestPayload{
		ID: payload.Request.ID, TenantID: payload.Request.TenantID,
		AgentID: payload.Request.AgentID, HarnessID: payload.Request.HarnessID,
		RequestID: payload.Request.RequestID, AggregateID: payload.Request.AggregateID,
		PromptHash: payload.Request.PromptHash, Status: payload.Request.Status,
		Waiting: payload.Request.Waiting, Cancellation: payload.Request.Cancellation,
		CreatedAt: payload.Request.CreatedAt, UpdatedAt: payload.Request.UpdatedAt,
	}
	if raw, err = json.Marshal(payload); err != nil {
		return nil, err
	}
	if len(raw) > maxCallbackPayloadBytes {
		return nil, fmt.Errorf("callback payload exceeds %d bytes", maxCallbackPayloadBytes)
	}
	return raw, nil
}

// insertCallbackDeliveryTx writes one outbox row inside the triggering state
// change transaction. It is a no-op for child/subagent requests, requests
// without a callback endpoint, deleted endpoints and unsubscribed events.
func insertCallbackDeliveryTx(ctx context.Context, q *db.Queries, row db.GetRequestByIDRow,
	event, dedupeKey string, occurredAt time.Time, waiting bool,
	pending *callback.PendingInputPayload, producedArtifacts json.RawMessage) error {
	request := row.VelaAgentRequest
	if request.Origin == "subagent" || !request.CallbackEndpointID.Valid {
		return nil
	}
	endpoint, err := q.GetCallbackEndpoint(ctx, db.GetCallbackEndpointParams{
		TenantID: request.TenantID, ID: request.CallbackEndpointID.UUID,
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("load callback endpoint for outbox: %w", err)
	}
	if !callbackEventsContain(endpoint.Events, event) {
		return nil
	}
	if occurredAt.IsZero() {
		if request.UpdatedAt.Valid {
			occurredAt = request.UpdatedAt.Time
		} else {
			occurredAt = time.Now().UTC()
		}
	}
	deliveryID := uuid.New()
	requestPayload := buildCallbackRequestPayload(request, row.CallbackUrl, waiting)
	requestPayload.ProducedArtifacts = producedArtifacts
	payload, err := marshalBoundedCallbackPayload(callback.EventPayload{
		ID: deliveryID.String(), Event: event, OccurredAt: occurredAt.UTC(), Attempt: 1,
		Request: requestPayload, PendingInput: pending,
	})
	if err != nil {
		return fmt.Errorf("marshal callback payload: %w", err)
	}
	if err := q.InsertCallbackDelivery(ctx, db.InsertCallbackDeliveryParams{
		ID: deliveryID, TenantID: request.TenantID,
		EndpointID: uuid.NullUUID{UUID: endpoint.ID, Valid: true},
		RequestID:  request.ID, Event: event, DedupeKey: dedupeKey, Payload: payload,
	}); err != nil {
		return fmt.Errorf("insert callback delivery: %w", err)
	}
	return nil
}

// producedSnapshotForCallback keeps the settlement-time snapshot on the
// request.completed event only (docs/agent-artifacts.md §6).
func producedSnapshotForCallback(event string, produced json.RawMessage) json.RawMessage {
	if event != callback.EventCompleted {
		return nil
	}
	return produced
}

func callbackDeliveryFromClaimRow(row db.CallbackDeliveryRow) domain.CallbackDelivery {
	delivery := domain.CallbackDelivery{
		ID: row.ID, TenantID: row.TenantID, RequestID: row.RequestID,
		Event: row.Event, DedupeKey: row.DedupeKey,
		Payload: append([]byte(nil), row.Payload...), Status: row.Status,
		Attempts: int(row.Attempts),
	}
	if row.EndpointID.Valid {
		value := row.EndpointID.UUID
		delivery.EndpointID = &value
	}
	if row.NextAttemptAt.Valid {
		delivery.NextAttemptAt = row.NextAttemptAt.Time
	}
	if row.LeaseUntil.Valid {
		value := row.LeaseUntil.Time
		delivery.LeaseUntil = &value
	}
	if row.LastError.Valid {
		value := row.LastError.String
		delivery.LastError = &value
	}
	if row.LastStatusCode.Valid {
		value := int(row.LastStatusCode.Int32)
		delivery.LastStatusCode = &value
	}
	if row.CreatedAt.Valid {
		delivery.CreatedAt = row.CreatedAt.Time
	}
	if row.DeliveredAt.Valid {
		value := row.DeliveredAt.Time
		delivery.DeliveredAt = &value
	}
	if row.DeadAt.Valid {
		value := row.DeadAt.Time
		delivery.DeadAt = &value
	}
	return delivery
}

// ClaimDueCallbackDeliveries claims due outbox rows for one delivery worker.
// Per-endpoint concurrency is enforced globally: endpoint rows are locked with
// FOR NO KEY UPDATE SKIP LOCKED so only one replica claims for a given endpoint
// at a time (without blocking FOR KEY SHARE FK writes), and candidate endpoints
// are ordered by earliest due delivery so low-id endpoints cannot starve the
// rest. The in-flight (delivering, active lease) count is read from the
// database before claiming up to perEndpoint - inFlight due rows.
//
// Expired-lease delivering rows count their timed-out attempt (attempts++).
// When that exhausts maxAttempts the row is moved straight to dead and reported
// via TimedOutDeadEvents instead of being redelivered forever.
func (s *Store) ClaimDueCallbackDeliveries(ctx context.Context, limit, perEndpoint, maxAttempts int) (domain.CallbackClaimResult, error) {
	if limit <= 0 {
		limit = 20
	}
	if perEndpoint <= 0 {
		perEndpoint = 4
	}
	if maxAttempts <= 0 {
		maxAttempts = 7
	}
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return domain.CallbackClaimResult{}, fmt.Errorf("begin claim callback deliveries transaction: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	q := s.queries.WithTx(tx)

	result := domain.CallbackClaimResult{
		Deliveries: make([]domain.CallbackDeliveryClaim, 0, limit),
	}

	// Claim per endpoint. Locking endpoint rows first serializes claimers for
	// each endpoint across replicas, making the per-endpoint cap a global one.
	// Endpoints already at cap are filtered out of the candidate set in SQL so
	// a backlog of full endpoints cannot starve later endpoints; the in-flight
	// count read below stays the correctness guard for the global cap.
	endpointIDs, err := q.ListDueCallbackEndpointsForClaim(ctx, db.ListDueCallbackEndpointsForClaimParams{
		PerEndpointCap: int32(perEndpoint),
		ClaimLimit:     int32(limit),
	})
	if err != nil {
		return domain.CallbackClaimResult{}, fmt.Errorf("list due callback endpoints: %w", err)
	}
	for _, endpointID := range endpointIDs {
		inFlight, countErr := q.CountInFlightCallbackDeliveries(ctx, db.CountInFlightCallbackDeliveriesParams{
			EndpointID: endpointID,
		})
		if countErr != nil {
			return domain.CallbackClaimResult{}, fmt.Errorf("count in-flight callback deliveries for endpoint %s: %w", endpointID, countErr)
		}
		slots := perEndpoint - int(inFlight)
		if slots <= 0 {
			continue
		}
		if remaining := limit - len(result.Deliveries); slots > remaining {
			slots = remaining
		}
		rows, listErr := q.ListDueCallbackDeliveriesForEndpointForClaim(ctx, db.ListDueCallbackDeliveriesForEndpointForClaimParams{
			EndpointID: endpointID, ClaimLimit: int32(slots),
		})
		if listErr != nil {
			return domain.CallbackClaimResult{}, fmt.Errorf("list due callback deliveries for endpoint %s: %w", endpointID, listErr)
		}
		for _, row := range rows {
			claim, timedOutDead, claimErr := s.claimRow(ctx, q, row, maxAttempts)
			if claimErr != nil {
				return domain.CallbackClaimResult{}, claimErr
			}
			if claim != nil {
				result.Deliveries = append(result.Deliveries, *claim)
			} else if timedOutDead != "" {
				result.TimedOutDeadEvents = append(result.TimedOutDeadEvents, timedOutDead)
			}
		}
	}

	// Deleted endpoints leave endpoint_id NULL; claim those rows too so they
	// are immediately moved to dead (endpoint_deleted) rather than leaking.
	if len(result.Deliveries) < limit {
		rows, listErr := q.ListDueCallbackDeliveriesWithoutEndpointForClaim(ctx, db.ListDueCallbackDeliveriesWithoutEndpointForClaimParams{
			ClaimLimit: int32(limit - len(result.Deliveries)),
		})
		if listErr != nil {
			return domain.CallbackClaimResult{}, fmt.Errorf("list due callback deliveries without endpoint: %w", listErr)
		}
		for _, row := range rows {
			claim, timedOutDead, claimErr := s.claimRow(ctx, q, row, maxAttempts)
			if claimErr != nil {
				return domain.CallbackClaimResult{}, claimErr
			}
			if claim != nil {
				result.Deliveries = append(result.Deliveries, *claim)
			} else if timedOutDead != "" {
				result.TimedOutDeadEvents = append(result.TimedOutDeadEvents, timedOutDead)
			}
		}
	}

	if err := tx.Commit(ctx); err != nil {
		return domain.CallbackClaimResult{}, fmt.Errorf("commit claim callback deliveries: %w", err)
	}
	return result, nil
}

// claimRow marks one locked due row as delivering (new claim) or reclaims it
// after an expired lease. It returns a deliverable claim, or a non-empty
// timedOutDead event when the lease timeout exhausted attempts and moved the
// row to dead.
func (s *Store) claimRow(ctx context.Context, q *db.Queries, row db.CallbackDeliveryRow, maxAttempts int) (*domain.CallbackDeliveryClaim, string, error) {
	leaseMillis := int64(row.TimeoutMs) + 30_000
	delivery := callbackDeliveryFromClaimRow(row)
	if row.Status == "delivering" {
		reclaimed, err := q.ReclaimExpiredCallbackDelivery(ctx, db.ReclaimExpiredCallbackDeliveryParams{
			ID: row.ID, LeaseMillis: leaseMillis, MaxAttempts: int32(maxAttempts),
		})
		if err != nil {
			return nil, "", fmt.Errorf("reclaim expired callback delivery %s: %w", row.ID, err)
		}
		if reclaimed.Status == "dead" {
			return nil, delivery.Event, nil
		}
		delivery.Attempts = int(reclaimed.Attempts)
		delivery.Status = "delivering"
		leaseValue := reclaimed.LeaseUntil.Time
		delivery.LeaseUntil = &leaseValue
		return &domain.CallbackDeliveryClaim{
			Delivery: delivery, LeaseUntil: reclaimed.LeaseUntil.Time,
			TimeoutMS: int(row.TimeoutMs), LeaseExpired: true,
		}, "", nil
	}
	leaseUntil, err := q.ClaimCallbackDelivery(ctx, db.ClaimCallbackDeliveryParams{
		ID: row.ID, LeaseMillis: leaseMillis,
	})
	if err != nil {
		return nil, "", fmt.Errorf("claim callback delivery %s: %w", row.ID, err)
	}
	delivery.Status = "delivering"
	delivery.LeaseUntil = &leaseUntil
	return &domain.CallbackDeliveryClaim{
		Delivery: delivery, LeaseUntil: leaseUntil, TimeoutMS: int(row.TimeoutMs),
	}, "", nil
}

// GetCallbackEndpointForDelivery loads the current endpoint state for a
// delivery attempt; found=false means the endpoint was deleted.
func (s *Store) GetCallbackEndpointForDelivery(ctx context.Context, tenantID string, id uuid.UUID) (domain.CallbackEndpoint, bool, error) {
	row, err := s.queries.GetCallbackEndpoint(ctx, db.GetCallbackEndpointParams{TenantID: tenantID, ID: id})
	if errors.Is(err, pgx.ErrNoRows) {
		return domain.CallbackEndpoint{}, false, nil
	}
	if err != nil {
		return domain.CallbackEndpoint{}, false, fmt.Errorf("load callback endpoint for delivery: %w", err)
	}
	return callbackEndpointFromDB(row), true, nil
}

func callbackStatusParam(status *int) pgtype.Int4 {
	if status == nil || *status <= 0 {
		return pgtype.Int4{}
	}
	return pgtype.Int4{Int32: int32(*status), Valid: true}
}

// CompleteCallbackDelivery records a 2xx delivery fenced by the claim lease.
func (s *Store) CompleteCallbackDelivery(ctx context.Context, id uuid.UUID, leaseUntil time.Time, statusCode int) (bool, error) {
	rows, err := s.queries.CompleteCallbackDelivery(ctx, db.CompleteCallbackDeliveryParams{
		ID: id, LeaseUntil: leaseUntil, LastStatusCode: callbackStatusParam(&statusCode),
	})
	if err != nil {
		return false, fmt.Errorf("complete callback delivery %s: %w", id, err)
	}
	return rows == 1, nil
}

// RetryCallbackDelivery schedules a retry after delay, fenced by the lease.
func (s *Store) RetryCallbackDelivery(ctx context.Context, id uuid.UUID, leaseUntil time.Time,
	delay time.Duration, lastError string, statusCode *int) (bool, error) {
	rows, err := s.queries.RetryCallbackDelivery(ctx, db.RetryCallbackDeliveryParams{
		ID: id, LeaseUntil: leaseUntil, LastError: lastError,
		DelaySeconds: delay.Seconds(), LastStatusCode: callbackStatusParam(statusCode),
	})
	if err != nil {
		return false, fmt.Errorf("retry callback delivery %s: %w", id, err)
	}
	return rows == 1, nil
}

// DeadCallbackDelivery marks a delivery dead immediately, fenced by the lease.
func (s *Store) DeadCallbackDelivery(ctx context.Context, id uuid.UUID, leaseUntil time.Time,
	lastError string, statusCode *int) (bool, error) {
	rows, err := s.queries.DeadCallbackDelivery(ctx, db.DeadCallbackDeliveryParams{
		ID: id, LeaseUntil: leaseUntil, LastError: lastError,
		LastStatusCode: callbackStatusParam(statusCode),
	})
	if err != nil {
		return false, fmt.Errorf("dead callback delivery %s: %w", id, err)
	}
	return rows == 1, nil
}

// CleanupCallbackDeliveries removes dead rows older than 30 days and delivered
// rows older than 7 days (docs/callbacks.md §6.3).
func (s *Store) CleanupCallbackDeliveries(ctx context.Context) (int64, int64, error) {
	dead, err := s.queries.DeleteExpiredDeadCallbackDeliveries(ctx)
	if err != nil {
		return 0, 0, fmt.Errorf("delete expired dead callback deliveries: %w", err)
	}
	delivered, err := s.queries.DeleteExpiredDeliveredCallbackDeliveries(ctx)
	if err != nil {
		return dead, 0, fmt.Errorf("delete expired delivered callback deliveries: %w", err)
	}
	return dead, delivered, nil
}

// CountPendingCallbackDeliveries returns non-terminal outbox rows for the
// vela_callback_outbox_pending gauge.
func (s *Store) CountPendingCallbackDeliveries(ctx context.Context) (int, error) {
	count, err := s.queries.CountPendingCallbackDeliveries(ctx)
	if err != nil {
		return 0, fmt.Errorf("count pending callback deliveries: %w", err)
	}
	return int(count), nil
}

func callbackDeliverySummaryFromDB(row db.VelaCallbackDelivery) domain.CallbackDeliverySummary {
	summary := domain.CallbackDeliverySummary{
		ID: row.ID, RequestID: row.RequestID, Event: row.Event,
		Status: row.Status, Attempts: int(row.Attempts),
	}
	if row.EndpointID.Valid {
		value := row.EndpointID.UUID
		summary.EndpointID = &value
	}
	if row.LastError.Valid {
		value := row.LastError.String
		summary.LastError = &value
	}
	if row.LastStatusCode.Valid {
		value := int(row.LastStatusCode.Int32)
		summary.LastStatusCode = &value
	}
	if row.CreatedAt.Valid {
		summary.CreatedAt = row.CreatedAt.Time
	}
	if row.DeliveredAt.Valid {
		value := row.DeliveredAt.Time
		summary.DeliveredAt = &value
	}
	if row.DeadAt.Valid {
		value := row.DeadAt.Time
		summary.DeadAt = &value
	}
	return summary
}

// ListCallbackDeliveries returns tenant-scoped safe delivery rows ordered by
// createdAt DESC, id DESC using the same keyset cursor as §5 Pagination. The
// payload column is never selected.
func (s *Store) ListCallbackDeliveries(ctx context.Context, tenantID string,
	filter domain.CallbackDeliveryFilter, limit int) ([]domain.CallbackDeliverySummary, error) {
	params := db.ListCallbackDeliveriesParams{
		TenantID: tenantID, LimitCount: int32(limit),
	}
	if filter.Status != nil {
		params.Status = pgtype.Text{String: *filter.Status, Valid: true}
	}
	if filter.RequestID != nil {
		params.RequestID = uuid.NullUUID{UUID: *filter.RequestID, Valid: true}
	}
	if filter.EndpointID != nil {
		params.EndpointID = uuid.NullUUID{UUID: *filter.EndpointID, Valid: true}
	}
	if filter.Event != nil {
		params.Event = pgtype.Text{String: *filter.Event, Valid: true}
	}
	if filter.CursorTime != nil {
		params.CursorCreatedAt = pgtype.Timestamptz{Time: *filter.CursorTime, Valid: true}
	}
	if filter.CursorID != nil {
		params.CursorID = uuid.NullUUID{UUID: *filter.CursorID, Valid: true}
	}
	rows, err := s.queries.ListCallbackDeliveries(ctx, params)
	if err != nil {
		return nil, fmt.Errorf("list callback deliveries: %w", err)
	}
	items := make([]domain.CallbackDeliverySummary, 0, len(rows))
	for _, row := range rows {
		items = append(items, callbackDeliverySummaryFromDB(row))
	}
	return items, nil
}

// RedriveCallbackDelivery resets one dead delivery to pending under a row lock
// so concurrent redrives have exactly one winner. It keeps the same delivery
// id/payload (receiver dedupe remains valid) and rejects disabled/deleted
// endpoints with a conflict. Terminal timestamps and stale outcome fields are
// cleared so the pending row is clean before the worker retries it.
func (s *Store) RedriveCallbackDelivery(ctx context.Context, tenantID string, id uuid.UUID) (domain.CallbackDeliverySummary, error) {
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return domain.CallbackDeliverySummary{}, fmt.Errorf("begin redrive callback delivery transaction: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	q := s.queries.WithTx(tx)
	row, err := q.GetCallbackDeliveryForRedrive(ctx, db.GetCallbackDeliveryForRedriveParams{
		TenantID: tenantID, DeliveryID: id,
	})
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return domain.CallbackDeliverySummary{}, err
		}
		return domain.CallbackDeliverySummary{}, fmt.Errorf("load callback delivery %s for redrive: %w", id, err)
	}
	summary := callbackDeliverySummaryFromDB(row.VelaCallbackDelivery)
	if row.Status != "dead" {
		return summary, ErrCallbackDeliveryNotDead
	}
	if !row.EndpointExists {
		return summary, ErrCallbackEndpointDeleted
	}
	if !row.EndpointEnabled {
		return summary, ErrCallbackEndpointDisabled
	}
	updated, err := q.RedriveCallbackDelivery(ctx, db.RedriveCallbackDeliveryParams{
		TenantID: tenantID, DeliveryID: id,
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return summary, ErrCallbackDeliveryNotDead
	}
	if err != nil {
		return domain.CallbackDeliverySummary{}, fmt.Errorf("redrive callback delivery %s: %w", id, err)
	}
	if err := tx.Commit(ctx); err != nil {
		return domain.CallbackDeliverySummary{}, fmt.Errorf("commit redrive callback delivery %s: %w", id, err)
	}
	return callbackDeliverySummaryFromDB(updated), nil
}
