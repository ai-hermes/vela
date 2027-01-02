package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/db"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
)

var ErrPayloadConflict = errors.New("requestId already exists with different payload")

// ModelSelectionCapability reports whether the runtime bound to a request
// declares features.modelSelection. It performs runtime I/O, so the store
// invokes it before opening an observation transaction (never inside one).
type ModelSelectionCapability func(context.Context, domain.Request) (bool, error)

type Store struct {
	pool              *pgxpool.Pool
	queries           *db.Queries
	hub               *notifyHub
	subagentLimits    domain.SubagentLimits
	quotaDefaults     domain.TenantQuotaLimits
	harvestSteps      []string
	harvestMu         sync.RWMutex
	modelCapabilityMu sync.RWMutex
	modelCapability   ModelSelectionCapability
	log               *slog.Logger
	businessAudit     bool
	toolAudit         bool

	listenerConfig *pgx.ConnConfig
	listenerCancel context.CancelFunc
	listenerDone   chan struct{}
}

type openConfig struct {
	maxConns        int
	subagentLimits  domain.SubagentLimits
	quotaDefaults   domain.TenantQuotaLimits
	harvestSteps    []string
	modelCapability ModelSelectionCapability
	logger          *slog.Logger
	businessAudit   bool
	toolAudit       bool
}

// WithLogger injects the store's structured logger (used for ledger anomaly
// warnings instead of the global slog default).
func WithLogger(logger *slog.Logger) OpenOption {
	return func(config *openConfig) {
		if logger != nil {
			config.logger = logger
		}
	}
}

func (s *Store) logger() *slog.Logger {
	if s != nil && s.log != nil {
		return s.log
	}
	return slog.Default()
}

// OpenOption customizes store construction.
type OpenOption func(*openConfig)

func WithBusinessAudit(enabled bool) OpenOption {
	return func(config *openConfig) { config.businessAudit = enabled }
}

func WithToolAuditCollection(enabled bool) OpenOption {
	return func(config *openConfig) { config.toolAudit = enabled }
}

// WithMaxConns overrides the default pool size for a single control-plane
// process. A non-positive value keeps the default.
func WithMaxConns(n int) OpenOption {
	return func(config *openConfig) {
		if n > 0 {
			config.maxConns = n
		}
	}
}

// WithSubagentLimits injects the startup-validated subagent call-tree limits.
// The store never re-reads CONTROL_SUBAGENT_* environment variables in a
// transaction path.
func WithSubagentLimits(limits domain.SubagentLimits) OpenOption {
	return func(config *openConfig) {
		config.subagentLimits = limits
	}
}

// WithTenantQuotaDefaults injects the startup-validated global tenant-quota
// defaults. The store never re-reads CONTROL_TENANT_QUOTA_* environment
// variables in a transaction path.
func WithTenantQuotaDefaults(limits domain.TenantQuotaLimits) OpenOption {
	return func(config *openConfig) {
		config.quotaDefaults = limits
	}
}

// WithModelSelectionCapability injects the runtime capability probe used to
// resolve subagent child default models from the child Agent's active revision.
// The probe is always called outside store transactions; an unset probe or a
// failed probe is treated as "capability not declared" (runtime default model).
func WithModelSelectionCapability(probe ModelSelectionCapability) OpenOption {
	return func(config *openConfig) { config.modelCapability = probe }
}

// SetModelSelectionCapability wires the capability probe after construction so
// the control-plane process can share the actor resolver with the store. It is
// intended for startup wiring before any worker starts.
func (s *Store) SetModelSelectionCapability(probe ModelSelectionCapability) {
	s.modelCapabilityMu.Lock()
	defer s.modelCapabilityMu.Unlock()
	s.modelCapability = probe
}

func (s *Store) modelSelectionCapability() ModelSelectionCapability {
	s.modelCapabilityMu.RLock()
	defer s.modelCapabilityMu.RUnlock()
	return s.modelCapability
}

// WithHarvestStepNames configures the ordered harvest keys used when a forced
// terminal path cannot run harvest. It mirrors the worker pipeline so direct
// settlement records the same unavailable outcomes as an unreachable Actor.
func WithHarvestStepNames(names []string) OpenOption {
	return func(config *openConfig) {
		config.harvestSteps = append([]string(nil), names...)
	}
}

// SetHarvestStepNames updates the direct-settlement harvest keys. Startup
// wiring should prefer WithHarvestStepNames so the names are fixed before
// Open starts its listener. The lock keeps late test or construction-time
// configuration safe if an integrator cannot use the Open option.
func (s *Store) SetHarvestStepNames(names []string) {
	s.harvestMu.Lock()
	defer s.harvestMu.Unlock()
	s.harvestSteps = append([]string(nil), names...)
}

func normalizeSubagentLimits(limits domain.SubagentLimits) domain.SubagentLimits {
	defaults := domain.DefaultSubagentLimits()
	if limits.MaxDepth <= 0 {
		limits.MaxDepth = defaults.MaxDepth
	}
	if limits.MaxFanout <= 0 {
		limits.MaxFanout = defaults.MaxFanout
	}
	if limits.MaxCalls <= 0 {
		limits.MaxCalls = defaults.MaxCalls
	}
	if limits.MaxDuration <= 0 {
		limits.MaxDuration = defaults.MaxDuration
	}
	if limits.MaxTokens <= 0 {
		limits.MaxTokens = defaults.MaxTokens
	}
	return limits
}

func Open(ctx context.Context, databaseURL string, options ...OpenOption) (*Store, error) {
	optionsConfig := openConfig{
		maxConns:       16,
		subagentLimits: domain.DefaultSubagentLimits(),
		quotaDefaults:  domain.DefaultTenantQuotaLimits(),
		logger:         slog.Default(),
	}
	for _, option := range options {
		option(&optionsConfig)
	}
	config, err := pgxpool.ParseConfig(databaseURL)
	if err != nil {
		// pgx parse errors may include the original DSN and its password.
		return nil, errors.New("invalid PostgreSQL connection configuration")
	}
	config.MaxConns = int32(optionsConfig.maxConns)
	config.MinConns = 1
	config.MaxConnIdleTime = 5 * time.Minute
	config.ConnConfig.RuntimeParams["application_name"] = "vela-control-plane"
	pool, err := pgxpool.NewWithConfig(ctx, config)
	if err != nil {
		return nil, fmt.Errorf("open PostgreSQL: %w", err)
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("ping PostgreSQL: %w", err)
	}
	listenerConfig := config.ConnConfig.Copy()
	listenerConfig.RuntimeParams["application_name"] = "vela-control-plane-listener"
	listenerCtx, listenerCancel := context.WithCancel(context.Background())
	s := &Store{
		pool:            pool,
		queries:         db.New(pool),
		hub:             newNotifyHub(),
		subagentLimits:  normalizeSubagentLimits(optionsConfig.subagentLimits),
		quotaDefaults:   optionsConfig.quotaDefaults,
		harvestSteps:    optionsConfig.harvestSteps,
		modelCapability: optionsConfig.modelCapability,
		log:             optionsConfig.logger,
		businessAudit:   optionsConfig.businessAudit,
		toolAudit:       optionsConfig.toolAudit,
		listenerConfig:  listenerConfig,
		listenerCancel:  listenerCancel,
		listenerDone:    make(chan struct{}),
	}
	go func() {
		defer close(s.listenerDone)
		s.runListener(listenerCtx)
	}()
	return s, nil
}

func (s *Store) Close() {
	if s.listenerCancel != nil {
		s.listenerCancel()
	}
	s.pool.Close()
	if s.listenerDone != nil {
		<-s.listenerDone
	}
}

func (s *Store) Ping(ctx context.Context) error { return s.pool.Ping(ctx) }

func (s *Store) CreateRequest(ctx context.Context, tenantID string, agentID uuid.UUID, requestID, aggregateID, prompt string, models ...*domain.ModelRef) (domain.Request, bool, error) {
	return s.CreateRequestWithCallbackEndpoint(ctx, tenantID, agentID, requestID, aggregateID, prompt, nil, models...)
}

// CreateRequestWithCallbackEndpoint admits a request and optionally links it
// to a registered callback endpoint. Idempotent replay uses the first
// admission and never compares or overwrites a later callbackUrl.
func (s *Store) CreateRequestWithCallbackEndpoint(ctx context.Context, tenantID string, agentID uuid.UUID, requestID, aggregateID, prompt string, callbackURL *string, models ...*domain.ModelRef) (domain.Request, bool, error) {
	return s.AdmitRequest(ctx, tenantID, agentID, requestID, aggregateID, prompt, callbackURL, domain.RunBudgetOverride{}, models...)
}

func (s *Store) AdmitRequest(ctx context.Context, tenantID string, agentID uuid.UUID, requestID, aggregateID, prompt string, callbackURL *string, override domain.RunBudgetOverride, models ...*domain.ModelRef) (domain.Request, bool, error) {
	model := firstRequestModel(models)
	if aggregateID == "" {
		aggregateID = "default"
	}
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return domain.Request{}, false, err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	q := s.queries.WithTx(tx)
	// FOR KEY SHARE serializes with enable/disable (which take FOR UPDATE) but
	// lets concurrent submissions for this Agent proceed and does not block
	// unrelated FK key-share checks.
	agent, err := q.GetAgentForKeyShare(ctx, db.GetAgentForKeyShareParams{TenantID: tenantID, ID: agentID})
	if err != nil {
		return domain.Request{}, false, err
	}
	hash := domain.HashPrompt(prompt)
	replay, err := requestReplayTx(ctx, q, tenantID, agentID, requestID, hash, aggregateID, override, model)
	if err != nil {
		return domain.Request{}, false, err
	}
	if replay != nil {
		return *replay, false, tx.Commit(ctx)
	}
	callbackEndpointID, err := resolveCallbackEndpointTx(ctx, q, tenantID, agentID, callbackURL)
	if err != nil {
		return domain.Request{}, false, err
	}
	if !agent.Enabled {
		return domain.Request{}, false, ErrAgentDisabled
	}
	binding, err := q.GetAgentBinding(ctx, db.GetAgentBindingParams{TenantID: tenantID, AgentID: agentID})
	if err != nil {
		return domain.Request{}, false, err
	}
	harnessID := binding.HarnessID

	revisionID, budget, err := resolveRequestRunBudget(ctx, tx, tenantID, agentID, override)
	if err != nil {
		return domain.Request{}, false, err
	}
	replay, rejection, err := admitTenantRequestTx(ctx, tx, q, tenantID, agentID, requestID, hash, aggregateID, override, model, s.quotaDefaults)
	if err != nil {
		return domain.Request{}, false, err
	}
	if replay != nil {
		return *replay, false, tx.Commit(ctx)
	}
	if rejection != nil {
		return domain.Request{}, false, rejection
	}
	id := uuid.New()
	dbNow, err := q.SelectDBClock(ctx)
	if err != nil {
		return domain.Request{}, false, fmt.Errorf("read DB clock for request: %w", err)
	}
	rows, err := q.InsertRequest(ctx, db.InsertRequestParams{
		ID: id, TenantID: tenantID, HarnessID: harnessID,
		RequestID: requestID, AggregateID: aggregateID, Prompt: prompt, PromptHash: hash,
		AgentID: agentID, BindingID: binding.ID,
		BudgetTokens:       pgtype.Int8{Int64: s.subagentLimits.MaxTokens, Valid: true},
		BudgetDeadlineAt:   pgtype.Timestamptz{Time: dbNow.Add(s.subagentLimits.MaxDuration), Valid: true},
		CallbackEndpointID: callbackEndpointID,
		Model:              encodeRequestModel(model),
	})
	if err != nil {
		if isCallbackEndpointForeignKeyViolation(err) {
			return domain.Request{}, false, ErrCallbackEndpointNotRegistered
		}
		return domain.Request{}, false, fmt.Errorf("insert request: %w", err)
	}
	created := rows == 1
	if created {
		if err := pinRequestConfigTx(ctx, tx, id); err != nil {
			return domain.Request{}, false, err
		}
		if err := pinRequestToolCallTx(ctx, tx, q, id, tenantID, agentID); err != nil {
			return domain.Request{}, false, err
		}
		if err := insertRequestRunBudget(ctx, tx, id, revisionID, budget, override); err != nil {
			return domain.Request{}, false, err
		}
		payload, err := json.Marshal(domain.QueuedEvent{
			RequestDBID: id, TenantID: tenantID, HarnessID: harnessID,
			RequestID: requestID, Prompt: prompt, PromptHash: hash,
		})
		if err != nil {
			return domain.Request{}, false, err
		}
		if err := q.InsertOutbox(ctx, db.InsertOutboxParams{
			AggregateID: id, EventType: domain.RequestQueuedEvent, Payload: payload,
		}); err != nil {
			return domain.Request{}, false, fmt.Errorf("insert outbox: %w", err)
		}
	}
	row, err := q.GetRequestByNaturalKey(ctx, db.GetRequestByNaturalKeyParams{
		TenantID: tenantID, AgentID: agentID, RequestID: requestID,
	})
	if err != nil {
		return domain.Request{}, false, err
	}
	request := requestWithCallback(row.VelaAgentRequest, row.CallbackUrl)
	if request.PromptHash != hash || request.AggregateID != aggregateID || !override.MatchesDigest(row.RunBudgetOverrideDigest.String) ||
		!sameRequestModel(row.VelaAgentRequest.Model, model) {
		return domain.Request{}, false, ErrPayloadConflict
	}
	if err := tx.Commit(ctx); err != nil {
		return domain.Request{}, false, err
	}
	return request, created, nil
}

func (s *Store) CreateRequestWithBinding(ctx context.Context, tenantID string, agentID, bindingID uuid.UUID, requestID, aggregateID, prompt string, models ...*domain.ModelRef) (domain.Request, bool, error) {
	return s.CreateRequestWithBindingWithCallbackEndpoint(ctx, tenantID, agentID, bindingID, requestID, aggregateID, prompt, nil, models...)
}

// CreateRequestWithBindingWithCallbackEndpoint is the dedicated-agent variant
// of CreateRequestWithCallbackEndpoint.
func (s *Store) CreateRequestWithBindingWithCallbackEndpoint(ctx context.Context, tenantID string, agentID, bindingID uuid.UUID, requestID, aggregateID, prompt string, callbackURL *string, models ...*domain.ModelRef) (domain.Request, bool, error) {
	return s.AdmitRequestWithBinding(ctx, tenantID, agentID, bindingID, requestID, aggregateID, prompt, callbackURL, domain.RunBudgetOverride{}, models...)
}

func (s *Store) AdmitRequestWithBinding(ctx context.Context, tenantID string, agentID, bindingID uuid.UUID, requestID, aggregateID, prompt string, callbackURL *string, override domain.RunBudgetOverride, models ...*domain.ModelRef) (domain.Request, bool, error) {
	model := firstRequestModel(models)
	if aggregateID == "" {
		aggregateID = "default"
	}
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return domain.Request{}, false, err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	q := s.queries.WithTx(tx)
	agent, err := q.GetAgentForKeyShare(ctx, db.GetAgentForKeyShareParams{TenantID: tenantID, ID: agentID})
	if err != nil {
		return domain.Request{}, false, err
	}
	hash := domain.HashPrompt(prompt)
	replay, err := requestReplayTx(ctx, q, tenantID, agentID, requestID, hash, aggregateID, override, model)
	if err != nil {
		return domain.Request{}, false, err
	}
	if replay != nil {
		return *replay, false, tx.Commit(ctx)
	}
	callbackEndpointID, err := resolveCallbackEndpointTx(ctx, q, tenantID, agentID, callbackURL)
	if err != nil {
		return domain.Request{}, false, err
	}
	if !agent.Enabled {
		return domain.Request{}, false, ErrAgentDisabled
	}
	bindingRow, err := q.GetBinding(ctx, bindingID)
	if err != nil {
		return domain.Request{}, false, err
	}
	binding := bindingFromDB(bindingRow)
	if binding.ID != bindingID || binding.TenantID != tenantID || binding.AgentID != agentID {
		return domain.Request{}, false, errors.New("binding does not belong to this agent")
	}
	if binding.AggregateID == "" || binding.AggregateID != aggregateID {
		return domain.Request{}, false, errors.New("binding does not match aggregate")
	}
	// Keep aggregate -> tenant-quota lock ordering. The activity write below
	// must not wait on an aggregate lifecycle transaction while this request
	// holds the tenant advisory lock.
	aggregate, err := q.GetAggregateBindingForUpdate(ctx, db.GetAggregateBindingForUpdateParams{
		TenantID: tenantID, AgentID: agentID, AggregateID: aggregateID,
	})
	if err != nil {
		return domain.Request{}, false, err
	}
	if !aggregate.ActiveBindingID.Valid || aggregate.ActiveBindingID.UUID != binding.ID {
		return domain.Request{}, false, errors.New("aggregate binding is not active for this request")
	}
	revisionID, budget, err := resolveRequestRunBudget(ctx, tx, tenantID, agentID, override)
	if err != nil {
		return domain.Request{}, false, err
	}
	replay, rejection, err := admitTenantRequestTx(ctx, tx, q, tenantID, agentID, requestID, hash, aggregateID, override, model, s.quotaDefaults)
	if err != nil {
		return domain.Request{}, false, err
	}
	if replay != nil {
		return *replay, false, tx.Commit(ctx)
	}
	if rejection != nil {
		return domain.Request{}, false, rejection
	}
	if aggregate.State == "emergency_stopping" || aggregate.State == "emergency_failed" {
		return domain.Request{}, false, domain.ErrAggregateStateChanged
	}
	id := uuid.New()
	dbNow, err := q.SelectDBClock(ctx)
	if err != nil {
		return domain.Request{}, false, fmt.Errorf("read DB clock for request: %w", err)
	}
	rows, err := q.InsertRequest(ctx, db.InsertRequestParams{
		ID: id, TenantID: tenantID, HarnessID: binding.HarnessID,
		RequestID: requestID, AggregateID: aggregateID, Prompt: prompt, PromptHash: hash,
		AgentID: agentID, BindingID: binding.ID,
		BudgetTokens:       pgtype.Int8{Int64: s.subagentLimits.MaxTokens, Valid: true},
		BudgetDeadlineAt:   pgtype.Timestamptz{Time: dbNow.Add(s.subagentLimits.MaxDuration), Valid: true},
		CallbackEndpointID: callbackEndpointID,
		Model:              encodeRequestModel(model),
	})
	if err != nil {
		if isCallbackEndpointForeignKeyViolation(err) {
			return domain.Request{}, false, ErrCallbackEndpointNotRegistered
		}
		return domain.Request{}, false, fmt.Errorf("insert request: %w", err)
	}
	created := rows == 1
	if created {
		if err := pinRequestConfigTx(ctx, tx, id); err != nil {
			return domain.Request{}, false, err
		}
		if err := pinRequestToolCallTx(ctx, tx, q, id, tenantID, agentID); err != nil {
			return domain.Request{}, false, err
		}
		if err := insertRequestRunBudget(ctx, tx, id, revisionID, budget, override); err != nil {
			return domain.Request{}, false, err
		}
		payload, err := json.Marshal(domain.QueuedEvent{
			RequestDBID: id, TenantID: tenantID, HarnessID: binding.HarnessID,
			RequestID: requestID, Prompt: prompt, PromptHash: hash,
		})
		if err != nil {
			return domain.Request{}, false, err
		}
		if err := q.InsertOutbox(ctx, db.InsertOutboxParams{
			AggregateID: id, EventType: domain.RequestQueuedEvent, Payload: payload,
		}); err != nil {
			return domain.Request{}, false, fmt.Errorf("insert outbox: %w", err)
		}
		updated, err := q.TouchAggregateBindingForBinding(ctx, db.TouchAggregateBindingForBindingParams{
			TenantID: tenantID, AgentID: agentID, AggregateID: aggregateID, ActiveBindingID: binding.ID,
		})
		if err != nil {
			return domain.Request{}, false, err
		}
		if updated != 1 {
			return domain.Request{}, false, errors.New("aggregate binding is not active for this request")
		}
	}
	row, err := q.GetRequestByNaturalKey(ctx, db.GetRequestByNaturalKeyParams{
		TenantID: tenantID, AgentID: agentID, RequestID: requestID,
	})
	if err != nil {
		return domain.Request{}, false, err
	}
	request := requestWithCallback(row.VelaAgentRequest, row.CallbackUrl)
	if request.PromptHash != hash || request.AggregateID != aggregateID || !override.MatchesDigest(row.RunBudgetOverrideDigest.String) ||
		!sameRequestModel(row.VelaAgentRequest.Model, model) {
		return domain.Request{}, false, ErrPayloadConflict
	}
	if err := tx.Commit(ctx); err != nil {
		return domain.Request{}, false, err
	}
	return request, created, nil
}

func requestReplayTx(ctx context.Context, q *db.Queries, tenantID string, agentID uuid.UUID,
	requestID, promptHash, aggregateID string, override domain.RunBudgetOverride, model *domain.ModelRef) (*domain.Request, error) {
	existing, err := q.GetRequestByNaturalKey(ctx, db.GetRequestByNaturalKeyParams{
		TenantID: tenantID, AgentID: agentID, RequestID: requestID,
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if existing.VelaAgentRequest.PromptHash != promptHash || existing.VelaAgentRequest.AggregateID != aggregateID ||
		!override.MatchesDigest(existing.RunBudgetOverrideDigest.String) ||
		!sameRequestModel(existing.VelaAgentRequest.Model, model) {
		return nil, ErrPayloadConflict
	}
	request := requestWithCallback(existing.VelaAgentRequest, existing.CallbackUrl)
	return &request, nil
}

func (s *Store) GetRequestByNaturalKey(ctx context.Context, tenantID string, agentID uuid.UUID, requestID string) (domain.Request, error) {
	row, err := s.queries.GetRequestByNaturalKey(ctx, db.GetRequestByNaturalKeyParams{
		TenantID: tenantID, AgentID: agentID, RequestID: requestID,
	})
	if err != nil {
		return domain.Request{}, err
	}
	request := requestWithCallback(row.VelaAgentRequest, row.CallbackUrl)
	request.RunBudgetOverrideDigest = row.RunBudgetOverrideDigest.String
	return request, nil
}

// LookupRequestForReplay returns the existing natural-key request without
// distinguishing a missing row as an error.
func (s *Store) LookupRequestForReplay(ctx context.Context, tenantID string, agentID uuid.UUID, requestID string) (domain.Request, bool, error) {
	request, err := s.GetRequestByNaturalKey(ctx, tenantID, agentID, requestID)
	if errors.Is(err, pgx.ErrNoRows) {
		return domain.Request{}, false, nil
	}
	if err != nil {
		return domain.Request{}, false, err
	}
	return request, true, nil
}

func (s *Store) GetRequest(ctx context.Context, tenantID string, id uuid.UUID) (domain.Request, error) {
	row, err := s.queries.GetRequestForTenant(ctx, db.GetRequestForTenantParams{TenantID: tenantID, ID: id})
	if err != nil {
		return domain.Request{}, err
	}
	return requestWithHarvest(row.VelaAgentRequest, row.CallbackUrl), nil
}

func (s *Store) ListRequests(ctx context.Context, tenantID string, filter domain.RequestFilter, limit int) ([]domain.Request, error) {
	params := db.ListRequestsParams{TenantID: tenantID, LimitCount: int32(limit)}
	if filter.AgentID != nil {
		params.AgentID = uuid.NullUUID{UUID: *filter.AgentID, Valid: true}
	}
	if filter.Status != nil {
		params.Status = pgtype.Text{String: *filter.Status, Valid: true}
	}
	if filter.AggregateID != nil {
		params.AggregateID = pgtype.Text{String: *filter.AggregateID, Valid: true}
	}
	if filter.CursorTime != nil {
		params.CursorCreatedAt = pgtype.Timestamptz{Time: *filter.CursorTime, Valid: true}
	}
	if filter.CursorID != nil {
		params.CursorID = uuid.NullUUID{UUID: *filter.CursorID, Valid: true}
	}
	if filter.ParentRequestID != nil {
		rows, err := s.queries.ListChildRequests(ctx, db.ListChildRequestsParams{
			TenantID: params.TenantID, ParentRequestID: *filter.ParentRequestID,
			AgentID: params.AgentID, Status: params.Status, AggregateID: params.AggregateID,
			CursorCreatedAt: params.CursorCreatedAt, CursorID: params.CursorID, LimitCount: params.LimitCount,
		})
		if err != nil {
			return nil, fmt.Errorf("list child requests: %w", err)
		}
		requests := make([]domain.Request, 0, len(rows))
		for _, row := range rows {
			request := requestWithCallback(row.VelaAgentRequest, row.CallbackUrl)
			request.ObservedTokens = row.VelaAgentRequest.QuotaChargedTokens
			requests = append(requests, request)
		}
		return requests, nil
	}
	rows, err := s.queries.ListRequests(ctx, params)
	if err != nil {
		return nil, err
	}
	requests := make([]domain.Request, 0, len(rows))
	for _, row := range rows {
		requests = append(requests, requestWithCallback(row.VelaAgentRequest, row.CallbackUrl))
	}
	return requests, nil
}

func (s *Store) GetRequestByID(ctx context.Context, id uuid.UUID) (domain.Request, error) {
	row, err := s.queries.GetRequestByID(ctx, id)
	if err != nil {
		return domain.Request{}, err
	}
	return requestWithHarvest(row.VelaAgentRequest, row.CallbackUrl), nil
}

func (s *Store) ListStaleQueuedDispatches(ctx context.Context, staleAfter time.Duration, after domain.DispatchRecoveryCandidate, limit int32) ([]domain.DispatchRecoveryCandidate, error) {
	afterTime := pgtype.Timestamptz{Time: after.LastEnqueuedAt, Valid: true}
	if after.LastEnqueuedAt.IsZero() {
		afterTime.InfinityModifier = pgtype.NegativeInfinity
	}
	rows, err := s.queries.ListStaleQueuedDispatches(ctx, db.ListStaleQueuedDispatchesParams{
		StaleAfter:     pgtype.Interval{Microseconds: staleAfter.Microseconds(), Valid: true},
		QueuedEvent:    domain.RequestQueuedEvent,
		AfterTime:      afterTime,
		AfterID:        after.RequestPK,
		BatchLimit:     limit,
		SweepStartedAt: pgtype.Timestamptz{Time: after.SweepStartedAt, Valid: !after.SweepStartedAt.IsZero()},
	})
	if err != nil {
		return nil, fmt.Errorf("list stale queued dispatches: %w", err)
	}
	candidates := make([]domain.DispatchRecoveryCandidate, 0, len(rows))
	for _, row := range rows {
		candidates = append(candidates, domain.DispatchRecoveryCandidate{
			RequestPK: row.RequestPk, OutboxID: row.OutboxID, StreamEntryID: row.StreamEntryID.String,
			LastEnqueuedAt: row.LastEnqueuedAt.Time, SweepStartedAt: row.SweepStartedAt.Time,
		})
	}
	return candidates, nil
}

func (s *Store) ReenqueueLostQueued(ctx context.Context, staleAfter time.Duration, outboxIDs []int64) (int64, error) {
	count, err := s.queries.ReenqueueLostQueued(ctx, db.ReenqueueLostQueuedParams{
		StaleAfter:    pgtype.Interval{Microseconds: staleAfter.Microseconds(), Valid: true},
		QueuedEvent:   domain.RequestQueuedEvent,
		LostOutboxIds: outboxIDs,
	})
	if err != nil {
		return 0, fmt.Errorf("re-enqueue lost queued requests: %w", err)
	}
	return count, nil
}

func (s *Store) PublishOutboxBatch(ctx context.Context, limit int, publish func(context.Context, domain.OutboxEvent) (string, error)) (int, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return 0, err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	q := s.queries.WithTx(tx)
	rows, err := q.ClaimOutbox(ctx, int32(limit))
	if err != nil {
		return 0, err
	}
	for _, row := range rows {
		event := domain.OutboxEvent{
			ID: row.ID, AggregateID: row.AggregateID,
			EventType: row.EventType, Payload: row.Payload,
		}
		entryID, err := publish(ctx, event)
		if err != nil {
			if deferErr := q.DeferOutbox(ctx, row.ID); deferErr != nil {
				return 0, errors.Join(err, deferErr)
			}
			if commitErr := tx.Commit(ctx); commitErr != nil {
				return 0, errors.Join(err, commitErr)
			}
			return 0, err
		}
		if err := q.MarkOutboxPublished(ctx, db.MarkOutboxPublishedParams{ID: row.ID, EntryID: entryID}); err != nil {
			return 0, err
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return 0, err
	}
	return len(rows), nil
}

func (s *Store) MarkAdmitted(ctx context.Context, id uuid.UUID, submissionID int64) error {
	if !s.toolAudit {
		return markAdmitted(ctx, s.queries, id, submissionID)
	}
	return pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		if err := markAdmitted(ctx, s.queries.WithTx(tx), id, submissionID); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, `INSERT INTO vela.tool_audit_collection (request_id, binding_id, submission_id)
			SELECT id, binding_id, actor_submission_id FROM vela.agent_requests WHERE id = $1
			ON CONFLICT (request_id) DO NOTHING`, id)
		return err
	})
}

func markAdmitted(ctx context.Context, queries *db.Queries, id uuid.UUID, submissionID int64) error {
	rows, err := queries.MarkAdmitted(ctx, db.MarkAdmittedParams{
		ID: id, ActorSubmissionID: pgtype.Int8{Int64: submissionID, Valid: true},
	})
	if err != nil {
		return err
	}
	if rows != 1 {
		return fmt.Errorf("request %s cannot accept submission %d", id, submissionID)
	}
	return nil
}

func (s *Store) RecordSyncCancelAccepted(ctx context.Context, id, bindingID uuid.UUID, submissionID int64) error {
	if err := s.queries.RecordSyncCancelAccepted(ctx, db.RecordSyncCancelAcceptedParams{
		ID: id, BindingID: bindingID, ActorSubmissionID: pgtype.Int8{Int64: submissionID, Valid: true},
	}); err != nil {
		return fmt.Errorf("record synchronous cancel confirmation for request %s: %w", id, err)
	}
	return nil
}

func (s *Store) MarkDispatchError(ctx context.Context, id uuid.UUID, message string) error {
	return s.queries.MarkDispatchError(ctx, db.MarkDispatchErrorParams{
		ID: id, LastError: pgtype.Text{String: message, Valid: true},
	})
}

func (s *Store) GetDispatchState(ctx context.Context, id uuid.UUID) (int, *time.Time, error) {
	row, err := s.queries.GetRequestDispatchState(ctx, id)
	if err != nil {
		return 0, nil, err
	}
	var next *time.Time
	if row.DispatchNextAttemptAt.Valid {
		value := row.DispatchNextAttemptAt.Time
		next = &value
	}
	return int(row.DispatchAttempts), next, nil
}

func (s *Store) RecordDispatchFailure(ctx context.Context, request domain.Request, message string, nextAttemptAt time.Time) (int, error) {
	attempts, err := s.queries.RecordDispatchFailure(ctx, db.RecordDispatchFailureParams{
		ID: request.ID, DispatchNextAttemptAt: pgtype.Timestamptz{Time: nextAttemptAt, Valid: true},
		LastError:         pgtype.Text{String: message, Valid: true},
		PreviousAttempts:  int32(request.DispatchAttempts),
		PreviousAttemptAt: optionalTimestamp(request.DispatchNextAttemptAt),
	})
	return int(attempts), err
}

func (s *Store) DeferDispatch(ctx context.Context, request domain.Request, nextAttemptAt time.Time) (bool, error) {
	rows, err := s.queries.DeferDispatch(ctx, db.DeferDispatchParams{
		ID: request.ID, DispatchNextAttemptAt: pgtype.Timestamptz{Time: nextAttemptAt, Valid: true},
		PreviousAttempts:  int32(request.DispatchAttempts),
		PreviousAttemptAt: optionalTimestamp(request.DispatchNextAttemptAt),
	})
	if err != nil {
		return false, fmt.Errorf("defer dispatch %s: %w", request.ID, err)
	}
	return rows == 1, nil
}

func optionalTimestamp(value *time.Time) pgtype.Timestamptz {
	if value == nil {
		return pgtype.Timestamptz{}
	}
	return pgtype.Timestamptz{Time: *value, Valid: true}
}

func (s *Store) MarkQueuedFailed(ctx context.Context, id uuid.UUID, message string) error {
	return s.SettleRequest(ctx, domain.SettleRequestInput{
		ID: id, Status: "failed", LastError: message,
	})
}

func (s *Store) ListAdmitted(ctx context.Context, after uuid.UUID, limit int) ([]domain.Request, error) {
	rows, err := s.queries.ListAdmitted(ctx, db.ListAdmittedParams{AfterID: after, BatchLimit: int32(limit)})
	if err != nil {
		return nil, err
	}
	requests := make([]domain.Request, 0, len(rows))
	for _, row := range rows {
		request := requestFromDB(row.VelaAgentRequest)
		if row.IssuedAt.Valid {
			request.IssuedAt = row.IssuedAt.Time
		}
		requests = append(requests, request)
	}
	return requests, nil
}

func (s *Store) MarkCompleted(ctx context.Context, id uuid.UUID, result json.RawMessage) error {
	return s.SettleRequest(ctx, domain.SettleRequestInput{ID: id, Status: "completed", Result: result})
}

func (s *Store) MarkFailed(ctx context.Context, id uuid.UUID, result json.RawMessage, message string) error {
	return s.SettleRequest(ctx, domain.SettleRequestInput{
		ID: id, Status: "failed", Result: result, LastError: message,
	})
}

func requestFromDB(row db.VelaAgentRequest) domain.Request {
	request := domain.Request{
		ID: row.ID, TenantID: row.TenantID, HarnessID: row.HarnessID,
		AgentID: row.AgentID, BindingID: row.BindingID,
		RequestID: row.RequestID, AggregateID: row.AggregateID,
		Prompt: row.Prompt, PromptHash: row.PromptHash,
		Model:  decodeRequestModel(row.Model),
		Status: row.Status, Result: row.Result,
		Origin: row.Origin,
	}
	if row.ParentRequestID.Valid {
		value := row.ParentRequestID.UUID
		request.ParentRequestID = &value
	}
	if row.ActorSubmissionID.Valid {
		value := row.ActorSubmissionID.Int64
		request.ActorSubmissionID = &value
	}
	if row.LastError.Valid {
		value := row.LastError.String
		request.LastError = &value
	}
	if row.CreatedAt.Valid {
		request.CreatedAt = row.CreatedAt.Time
	}
	if row.UpdatedAt.Valid {
		request.UpdatedAt = row.UpdatedAt.Time
	}
	request.DispatchAttempts = int(row.DispatchAttempts)
	if row.DispatchNextAttemptAt.Valid {
		value := row.DispatchNextAttemptAt.Time
		request.DispatchNextAttemptAt = &value
	}
	if row.CancelRequestedAt.Valid {
		value := row.CancelRequestedAt.Time
		request.CancelRequestedAt = &value
	}
	if row.CancelReason.Valid {
		value := row.CancelReason.String
		request.CancelReason = &value
	}
	request.CancelAttempts = int(row.CancelAttempts)
	if row.CancelNextAttemptAt.Valid {
		value := row.CancelNextAttemptAt.Time
		request.CancelNextAttemptAt = &value
	}
	request.CancelClaimGen = row.CancelClaimGen
	if row.CancelAcceptedAt.Valid {
		value := row.CancelAcceptedAt.Time
		request.CancelAcceptedAt = &value
	}
	if row.RuntimeState.Valid {
		request.RuntimeState = row.RuntimeState.String
	}
	if row.BudgetTokens.Valid {
		value := row.BudgetTokens.Int64
		request.BudgetTokens = &value
	}
	if row.BudgetDeadlineAt.Valid {
		value := row.BudgetDeadlineAt.Time
		request.BudgetDeadlineAt = &value
	}
	if len(row.Artifacts) > 0 {
		request.Artifacts = append(json.RawMessage(nil), row.Artifacts...)
	}
	if row.CallbackEndpointID.Valid {
		value := row.CallbackEndpointID.UUID
		request.CallbackEndpointID = &value
	}
	return request
}

func requestWithCallback(row db.VelaAgentRequest, callbackURL pgtype.Text) domain.Request {
	request := requestFromDB(row)
	if callbackURL.Valid {
		value := callbackURL.String
		request.CallbackURL = &value
	}
	return request
}

func requestWithHarvest(row db.VelaAgentRequest, callbackURL pgtype.Text) domain.Request {
	request := requestWithCallback(row, callbackURL)
	if len(row.Harvest) > 0 {
		request.Harvest = append(json.RawMessage(nil), row.Harvest...)
	}
	return request
}
