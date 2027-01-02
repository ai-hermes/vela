package api

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/actor"
	"github.com/ai-hermes/vela/control-plane/internal/artifacts"
	"github.com/ai-hermes/vela/control-plane/internal/ateapi"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/ai-hermes/vela/control-plane/internal/metrics"
	"github.com/ai-hermes/vela/control-plane/internal/policy"
	"github.com/ai-hermes/vela/control-plane/internal/provision"
	"github.com/ai-hermes/vela/control-plane/internal/skills"
	"github.com/ai-hermes/vela/control-plane/internal/store"
	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

type RequestStore interface {
	CreateRequest(context.Context, string, uuid.UUID, string, string, string, ...*domain.ModelRef) (domain.Request, bool, error)
	CreateRequestWithBinding(context.Context, string, uuid.UUID, uuid.UUID, string, string, string, ...*domain.ModelRef) (domain.Request, bool, error)
	GetRequest(context.Context, string, uuid.UUID) (domain.Request, error)
	RecordSyncCancelAccepted(ctx context.Context, id, bindingID uuid.UUID, submissionID int64) error
	GetRequestByNaturalKey(context.Context, string, uuid.UUID, string) (domain.Request, error)
	GetRequestHarvestState(context.Context, uuid.UUID) (string, error)
	GetRequestToolSnapshot(context.Context, uuid.UUID) (domain.ToolSnapshot, bool, error)
	ListRequestToolCalls(context.Context, uuid.UUID, int64, int, int) ([]actor.ToolCallRecord, error)
	ListRequests(context.Context, string, domain.RequestFilter, int) ([]domain.Request, error)
	Authenticate(context.Context, string) (string, error)
	GetAgent(context.Context, string, uuid.UUID) (domain.Agent, error)
	ListAgents(context.Context, string) ([]domain.Agent, error)
	GetAgentBinding(context.Context, string, uuid.UUID) (domain.Binding, error)
	CreateTenant(context.Context, string) error
	ListTenants(context.Context) ([]domain.Tenant, error)
	GetTenant(context.Context, string) (domain.Tenant, error)
	IssueKey(context.Context, string) (domain.APIKey, error)
	ListAPIKeys(context.Context, string) ([]domain.APIKeySummary, error)
	RevokeKey(context.Context, string, uuid.UUID) error
	RegisterAgent(context.Context, string, domain.Registration, domain.Binding) (domain.RegisteredAgent, error)
	SetAgentEnabled(context.Context, string, uuid.UUID, bool) (domain.Agent, error)
	ListAggregateBindings(context.Context, string, uuid.UUID) ([]domain.AggregateBinding, error)
	GetAggregateBindingView(context.Context, string, uuid.UUID, string) (domain.AggregateBinding, error)
	LookupActorBinding(context.Context, string, string, string) (domain.ActorBindingLookup, error)
}

type Provisioner interface {
	EnsureAggregateBinding(context.Context, string, uuid.UUID, string) (uuid.UUID, error)
	RetireAggregate(context.Context, string, uuid.UUID, string) (domain.AggregateBinding, error)
	ResetAggregate(context.Context, string, uuid.UUID, string) (domain.AggregateBinding, error)
	SuspendAggregate(context.Context, string, uuid.UUID, string) error
	ResumeAggregate(context.Context, string, uuid.UUID, string) error
}

type tenantQuotaPrecheckStore interface {
	PrecheckTenantQuota(context.Context, string) (*store.TenantQuotaExceeded, error)
}

type runBudgetRequestStore interface {
	ValidateRunBudgetOverride(context.Context, string, uuid.UUID, domain.RunBudgetOverride) error
	AdmitRequest(context.Context, string, uuid.UUID, string, string, string, *string, domain.RunBudgetOverride, ...*domain.ModelRef) (domain.Request, bool, error)
	AdmitRequestWithBinding(context.Context, string, uuid.UUID, uuid.UUID, string, string, string, *string, domain.RunBudgetOverride, ...*domain.ModelRef) (domain.Request, bool, error)
}

type Prober interface {
	Probe(context.Context, domain.Registration) (domain.Binding, error)
}
type HealthStore interface {
	Ping(context.Context) error
}

// RequestNotifier wakes a subscriber when the stored request may have changed.
// The signal is advisory and coalesced; callers re-read the request.
type RequestNotifier interface {
	SubscribeRequest(uuid.UUID) (<-chan struct{}, func())
}

type API struct {
	Store  RequestStore
	Health HealthStore
	// Sessions backs browser cookie authentication. When nil the Store is
	// used if it implements SessionStore; otherwise cookie endpoints report
	// unavailable while bearer authentication keeps working.
	Sessions            SessionStore
	SessionTTL          time.Duration
	SessionCookieSecure string
	// Notifier is optional; when nil the Store is used if it implements
	// RequestNotifier. Otherwise SSE falls back to EventPollInterval polling.
	Notifier         RequestNotifier
	AdminToken       string
	Prober           Prober
	Provisioner      Provisioner
	ProvisionTimeout time.Duration
	// Skills materializes digest-pinned OCI skills during revision activation.
	Skills                *skills.Materializer
	ConfigBundles         *ConfigBundleActivation
	Resolver              actor.RequestResolver
	Logger                *slog.Logger
	EventPollInterval     time.Duration
	HeartbeatInterval     time.Duration
	InputImmediateTimeout time.Duration
	// PolicyKeyRing encrypts/decrypts policy hook signing secrets with
	// versioned keys. It is required for policy hook admin/callback APIs.
	PolicyKeyRing *policy.KeyRing
	// PolicyAllowlist explicitly permits private/internal hosts for outbound
	// policy webhooks; all other hosts reject private/loopback/link-local IPs
	// at dial time.
	PolicyAllowlist []string
	// PolicyHTTPClient overrides the HTTP client used to call policy hooks
	// (primarily for tests).
	PolicyHTTPClient *http.Client
	// CallbackAllowlist explicitly permits private/internal hosts for
	// outbound request callbacks; all other hosts reject forbidden IP ranges
	// at dial time.
	CallbackAllowlist []string
	// CallbackHTTPClient overrides the HTTP client used for callback /test
	// (primarily for tests).
	CallbackHTTPClient *http.Client
	// Metrics overrides the process-wide Prometheus registry in tests. When
	// nil the default registry is used.
	Metrics *metrics.Metrics
	// MetricsDisabled makes GET /metrics return 404 when configured off.
	MetricsDisabled bool
	// RateLimitRPS enables per-identity token buckets when > 0 (0 disables).
	// RateLimitBurst defaults to max(1, RateLimitRPS*2) when <= 0.
	// RateLimiter, when set, overrides both fields (primarily for tests).
	RateLimitRPS   int
	RateLimitBurst int
	RateLimiter    *RateLimiter
	// AuthRateLimitRPS/AuthRateLimitBurst limit the credential endpoints
	// (/auth/tenant/login, /auth/admin/login, /auth/logout) per client IP.
	// AuthRateLimitRPS=0 disables. AuthRateLimiter, when set, overrides both
	// fields (primarily for tests).
	AuthRateLimitRPS   int
	AuthRateLimitBurst int
	AuthRateLimiter    *RateLimiter
	// AuthSessionRateLimitRPS/AuthSessionRateLimitBurst limit GET
	// /auth/session per client IP in a bucket separate from the login bucket.
	// AuthSessionRateLimitRPS=0 disables. AuthSessionRateLimiter, when set,
	// overrides both fields (primarily for tests).
	AuthSessionRateLimitRPS   int
	AuthSessionRateLimitBurst int
	AuthSessionRateLimiter    *RateLimiter
	// TrustedProxies lists reverse-proxy IPs/CIDRs whose Forwarded-For
	// headers are honored for client IP extraction. Empty (nil) trusts no
	// proxy, so X-Forwarded-For cannot spoof the rate-limit bucket key.
	TrustedProxies []string
	// Artifacts backs presigned artifact upload/download and metadata APIs.
	// When nil all /v1/artifacts endpoints fail closed with 503.
	Artifacts *artifacts.Service

	AuditEventsEnabled bool
}

func (a API) Router() http.Handler { return a.engine() }

func (a API) engine() *gin.Engine {
	gin.SetMode(gin.ReleaseMode)
	router := gin.New()
	// gin.New() trusts every proxy by default, so c.ClientIP() would return a
	// caller-supplied X-Forwarded-For. Pin it to the configured list: nil means
	// no proxy is trusted and the direct peer (RemoteAddr) is used.
	_ = router.SetTrustedProxies(a.TrustedProxies)
	router.HandleMethodNotAllowed = true
	router.Use(gin.Recovery())
	router.Use(a.hardening())
	router.Use(a.metrics().GinMiddleware())
	router.Use(func(c *gin.Context) {
		// Presigned artifact uploads are bounded by the artifact service's
		// configured max object size instead of the small JSON body limit.
		if c.FullPath() == "/v1/artifacts/upload/:token" {
			c.Next()
			return
		}
		limit := int64(70 << 10)
		if c.FullPath() == "/v1/requests/:id/input" {
			limit = 320 << 10
		}
		c.Request.Body = http.MaxBytesReader(c.Writer, c.Request.Body, limit)
		c.Next()
	})
	router.GET("/healthz", func(c *gin.Context) { c.JSON(http.StatusOK, gin.H{"status": "ok"}) })
	router.GET("/readyz", a.ready)
	router.GET("/metrics", a.serveMetrics)
	router.GET("/openapi.yaml", serveOpenAPI)
	limiter := a.buildRateLimiter()
	authLimiter := a.buildAuthRateLimiter()
	sessionLimiter := a.buildAuthSessionRateLimiter()
	auth := router.Group("/auth")
	// Credential guessing shares the login bucket.
	auth.POST("/tenant/login", a.rateLimitAuth(authLimiter), a.tenantLogin)
	auth.POST("/admin/login", a.rateLimitAuth(authLimiter), a.adminLogin)
	auth.POST("/logout", a.rateLimitAuth(authLimiter), a.logout)
	// Session reads are high-volume (one per BFF request) and share the BFF
	// egress IP, so they get their own, larger bucket and never consume the
	// login bucket.
	auth.GET("/session", a.rateLimitAuthSession(sessionLimiter), a.sessionStatus)
	v1 := router.Group("/v1", a.authorize, a.rateLimitTenant(limiter))
	v1.POST("/agents/:agentId/requests", a.create)
	v1.GET("/agents", a.listAgents)
	v1.GET("/agents/:agentId", a.getAgent)
	v1.GET("/agents/:agentId/models", a.getAgentModels)
	v1.GET("/agents/:agentId/config-revisions/active", a.getActiveTenantConfigRevision)
	v1.GET("/agents/:agentId/requests", a.listAgentRequests)
	v1.GET("/requests", a.listRequests)
	v1.GET("/requests/:id", a.get)
	v1.GET("/requests/:id/tools", a.getRequestTools)
	v1.GET("/requests/:id/capabilities", a.getRequestCapabilities)
	v1.POST("/requests/:id/cancel", a.cancelRequest)
	v1.POST("/requests/:id/input", a.inputRequest)
	v1.POST("/events", a.postEvent)
	v1.GET("/requests/:id/events", a.events)
	v1.POST("/artifacts", a.createArtifact)
	v1.GET("/artifacts", a.listArtifacts)
	v1.GET("/artifacts/:id", a.getArtifact)
	v1.DELETE("/artifacts/:id", a.deleteArtifact)
	v1.GET("/artifacts/:id/download-url", a.downloadArtifactURL)
	v1.GET("/callback-endpoints", a.listTenantCallbackEndpoints)
	v1.GET("/callback-deliveries", a.listTenantCallbackDeliveries)
	v1.POST("/callback-deliveries/:id/redrive", a.redriveTenantCallbackDelivery)
	v1.GET("/quota", a.getTenantQuota)
	v1.GET("/audit-events", a.listAuditEvents)
	// Presigned URLs are authenticated by their HMAC token, not by tenant
	// bearer/cookie credentials or CSRF; keep them outside the /v1 auth group.
	router.PUT("/v1/artifacts/upload/:token", a.uploadArtifact)
	router.GET("/v1/artifacts/download/:token", a.downloadArtifact)
	router.HEAD("/v1/artifacts/download/:token", a.downloadArtifact)
	admin := router.Group("/admin/v1", a.authorizeAdmin, a.rateLimitAdmin(limiter))
	a.registerEmergencyRoutes(admin)
	a.registerEmergencyRoutes(router.Group("/admin", a.authorizeAdmin, a.rateLimitAdmin(limiter)))
	admin.GET("/run-budget/pricing", a.getRunBudgetPricing)
	admin.POST("/run-budget/pricing", a.publishRunBudgetPricing)
	admin.GET("/actor-bindings/lookup", a.lookupActorBinding)
	admin.POST("/tenants", a.createTenant)
	admin.GET("/tenants", a.listTenants)
	admin.POST("/tenants/:tenantId/api-keys", a.issueKey)
	admin.GET("/tenants/:tenantId/api-keys", a.listAPIKeys)
	admin.DELETE("/tenants/:tenantId/api-keys/:keyId", a.revokeKey)
	admin.GET("/tenants/:tenantId/quota", a.getAdminQuota)
	admin.PUT("/tenants/:tenantId/quota", a.putAdminQuota)
	admin.POST("/tenants/:tenantId/agents", a.registerAgent)
	admin.GET("/tenants/:tenantId/agents", a.listRegisteredAgents)
	admin.PATCH("/tenants/:tenantId/agents/:agentId", a.setAgentEnabled)
	admin.POST("/tenants/:tenantId/agents/:agentId/config-revisions", a.createConfigRevision)
	admin.GET("/tenants/:tenantId/agents/:agentId/config-revisions", a.listConfigRevisions)
	admin.GET("/tenants/:tenantId/agents/:agentId/config-revisions/active", a.getActiveAdminConfigRevision)
	admin.GET("/tenants/:tenantId/agents/:agentId/config-revisions/:revisionId", a.getConfigRevision)
	admin.GET("/tenants/:tenantId/agents/:agentId/config-revisions/:revisionId/aliases", a.listConfigRevisionAliases)
	admin.POST("/tenants/:tenantId/agents/:agentId/config-revisions/:revisionId/activate", a.activateConfigRevision)
	admin.POST("/tenants/:tenantId/agents/:agentId/config-revisions/:revisionId/reject", a.rejectConfigRevision)
	admin.POST("/tenants/:tenantId/agents/:agentId/config-revisions/:revisionId/archive", a.archiveConfigRevision)
	admin.POST("/tenants/:tenantId/agents/:agentId/config-revisions/:revisionId/restore", a.restoreConfigRevision)
	admin.GET("/tenants/:tenantId/agents/:agentId/aggregate-bindings", a.listAggregateBindings)
	admin.POST("/tenants/:tenantId/agents/:agentId/aggregate-bindings/:aggregateId/retire", a.retireAggregateBinding)
	admin.POST("/tenants/:tenantId/agents/:agentId/aggregate-bindings/:aggregateId/reset", a.resetAggregateBinding)
	admin.POST("/tenants/:tenantId/agents/:agentId/aggregate-bindings/:aggregateId/emergency-recovery", a.emergencyRecovery)
	admin.POST("/tenants/:tenantId/agents/:agentId/aggregate-bindings/:aggregateId/suspend", a.suspendAggregateBinding)
	admin.POST("/tenants/:tenantId/agents/:agentId/aggregate-bindings/:aggregateId/resume", a.resumeAggregateBinding)
	admin.POST("/tenants/:tenantId/policy-hooks", a.createPolicyHook)
	admin.GET("/tenants/:tenantId/policy-hooks", a.listPolicyHooks)
	admin.GET("/tenants/:tenantId/policy-hooks/:hookId", a.getPolicyHook)
	admin.PATCH("/tenants/:tenantId/policy-hooks/:hookId", a.updatePolicyHook)
	admin.DELETE("/tenants/:tenantId/policy-hooks/:hookId", a.deletePolicyHook)
	admin.POST("/tenants/:tenantId/policy-hooks/:hookId/test", a.testPolicyHook)
	admin.POST("/tenants/:tenantId/callback-endpoints", a.createCallbackEndpoint)
	admin.GET("/tenants/:tenantId/callback-endpoints", a.listCallbackEndpoints)
	admin.GET("/tenants/:tenantId/callback-endpoints/:id", a.getCallbackEndpoint)
	admin.PATCH("/tenants/:tenantId/callback-endpoints/:id", a.updateCallbackEndpoint)
	admin.DELETE("/tenants/:tenantId/callback-endpoints/:id", a.deleteCallbackEndpoint)
	admin.POST("/tenants/:tenantId/callback-endpoints/:id/test", a.testCallbackEndpoint)
	admin.GET("/tenants/:tenantId/callback-deliveries", a.listAdminCallbackDeliveries)
	admin.POST("/tenants/:tenantId/callback-deliveries/:id/redrive", a.redriveAdminCallbackDelivery)
	router.POST("/v1/policy-decisions/:id", a.resolvePolicyDecision)
	router.NoRoute(notFound)
	router.NoMethod(methodNotAllowed)
	return router
}

func (a API) ready(c *gin.Context) {
	if a.Health == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "health store is not configured"})
		return
	}
	ctx, cancel := context.WithTimeout(c.Request.Context(), time.Second)
	defer cancel()
	if err := a.Health.Ping(ctx); err != nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "database is unavailable"})
		return
	}
	c.JSON(http.StatusOK, gin.H{"status": "ready"})
}

func (a API) authorize(c *gin.Context) {
	if c.GetHeader("Authorization") != "" {
		token := bearer(c)
		if a.AdminToken != "" && constantEqual(token, a.AdminToken) {
			a.auditDenied(c, http.StatusUnauthorized)
			c.AbortWithStatusJSON(http.StatusUnauthorized, gin.H{"error": "tenant key required"})
			return
		}
		if credentials, ok := a.Store.(interface {
			AuthenticateCredential(context.Context, string) (domain.TenantCredential, error)
		}); ok {
			credential, err := credentials.AuthenticateCredential(c.Request.Context(), token)
			if errors.Is(err, pgx.ErrNoRows) {
				a.auditDenied(c, http.StatusUnauthorized)
				c.AbortWithStatusJSON(http.StatusUnauthorized, gin.H{"error": "unauthorized"})
				return
			}
			if err != nil {
				c.AbortWithStatusJSON(http.StatusServiceUnavailable, gin.H{"error": "authentication unavailable"})
				return
			}
			if credential.APIKeyID != uuid.Nil {
				c.Set(ctxResolvedBy, credential.APIKeyID.String())
			}
			c.Set(ctxAuthMode, authModeBearer)
			c.Set("tenant", credential.TenantID)
			c.Next()
			return
		}
		tenant, err := a.Store.Authenticate(c.Request.Context(), token)
		if errors.Is(err, pgx.ErrNoRows) {
			a.auditDenied(c, http.StatusUnauthorized)
			c.AbortWithStatusJSON(http.StatusUnauthorized, gin.H{"error": "unauthorized"})
			return
		}
		if err != nil {
			c.AbortWithStatusJSON(http.StatusServiceUnavailable, gin.H{"error": "authentication unavailable"})
			return
		}
		c.Set(ctxAuthMode, authModeBearer)
		c.Set("tenant", tenant)
		c.Next()
		return
	}
	token, err := c.Cookie(tenantSessionCookie)
	if err != nil || token == "" {
		c.AbortWithStatusJSON(http.StatusUnauthorized, gin.H{"error": "unauthorized"})
		return
	}
	sessions := a.sessionStore()
	if sessions == nil {
		a.clearSessionCookie(c, tenantSessionCookie)
		c.AbortWithStatusJSON(http.StatusUnauthorized, gin.H{"error": "unauthorized"})
		return
	}
	session, err := sessions.GetTenantSession(c.Request.Context(), token)
	if errors.Is(err, pgx.ErrNoRows) {
		a.clearSessionCookie(c, tenantSessionCookie)
		a.auditDenied(c, http.StatusUnauthorized)
		c.AbortWithStatusJSON(http.StatusUnauthorized, gin.H{"error": "unauthorized"})
		return
	}
	if err != nil {
		c.AbortWithStatusJSON(http.StatusServiceUnavailable, gin.H{"error": "authentication unavailable"})
		return
	}
	if session.TenantID == "" {
		a.clearSessionCookie(c, tenantSessionCookie)
		c.AbortWithStatusJSON(http.StatusUnauthorized, gin.H{"error": "unauthorized"})
		return
	}
	if isWriteMethod(c.Request.Method) && !validCSRF(c, session) {
		a.logAudit(c, auditEventCSRFRejected, "denied", session.TenantID, "method", c.Request.Method)
		c.AbortWithStatusJSON(http.StatusForbidden, gin.H{"error": "invalid csrf token"})
		return
	}
	c.Set(ctxAuthMode, authModeCookie)
	c.Set(ctxSessionToken, token)
	c.Set(ctxResolvedBy, session.ID.String())
	c.Set("tenant", session.TenantID)
	c.Next()
}

var aggregateIDPattern = regexp.MustCompile(`^[a-z0-9]([-a-z0-9]{0,61}[a-z0-9])?$`)

func parseAggregateID(input *string) (string, bool) {
	if input == nil {
		return "default", true
	}
	if !aggregateIDPattern.MatchString(*input) {
		return "", false
	}
	return *input, true
}

func (a API) create(c *gin.Context) {
	var input struct {
		RequestID   string  `json:"requestId"`
		AggregateID *string `json:"aggregateId"`
		Prompt      string  `json:"prompt"`
		CallbackURL *string `json:"callbackUrl"`

		RunBudget json.RawMessage `json:"runBudget"`
		Model     json.RawMessage `json:"model"`
	}
	if err := decode(c, &input); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid JSON"})
		return
	}
	aggregateID, ok := parseAggregateID(input.AggregateID)
	if !ok {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid aggregateId"})
		return
	}
	input.RequestID = strings.TrimSpace(input.RequestID)
	input.Prompt = strings.TrimSpace(input.Prompt)
	if input.RequestID == "" {
		input.RequestID = uuid.NewString()
	}
	if len(input.RequestID) > 200 || input.Prompt == "" || len(input.Prompt) > 64<<10 {
		c.JSON(http.StatusBadRequest, gin.H{"error": "requestId must be at most 200 characters and prompt is required"})
		return
	}
	agentID, ok := pathUUID(c, "agentId")
	if !ok {
		return
	}
	agent, err := a.Store.GetAgent(c.Request.Context(), tenant(c), agentID)
	if !writeRegistryError(c, err) {
		return
	}
	explicitModel, invalidModel := parseRequestModelInput(input.Model)
	if invalidModel {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid model"})
		return
	}
	params, err := a.activeModelParams(c.Request.Context(), tenant(c), agentID)
	if err != nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "models are unavailable"})
		return
	}
	override, err := domain.ParseRunBudgetOverride(input.RunBudget)
	if !writeRegistryError(c, err) {
		return
	}
	budgetStore, _ := a.Store.(runBudgetRequestStore)
	if !override.Empty() && budgetStore == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "run budget overrides are unavailable"})
		return
	}
	if agent.IsolationPolicy == "dedicated" {
		a.createDedicated(c, agent, input.RequestID, aggregateID, input.Prompt, input.CallbackURL, override, budgetStore, explicitModel, params)
		return
	}
	if a.writeSharedReplay(c, agent.ID, input.RequestID, aggregateID, domain.HashPrompt(input.Prompt), override, explicitModel, params) {
		return
	}
	if explicitModel != nil && !params.Contains(*explicitModel) {
		c.JSON(http.StatusBadRequest, gin.H{"error": "model not allowed"})
		return
	}
	var binding *domain.Binding
	if explicitModel != nil || params.DefaultModel != nil {
		if candidate, bindErr := a.Store.GetAgentBinding(c.Request.Context(), tenant(c), agentID); bindErr == nil {
			binding = &candidate
		}
	}
	effectiveModel, reject := a.effectiveRequestModel(c.Request.Context(), binding, explicitModel, params)
	if reject != "" {
		c.JSON(http.StatusBadRequest, gin.H{"error": reject})
		return
	}
	var request domain.Request
	var created bool
	if !override.Empty() {
		request, created, err = budgetStore.AdmitRequest(
			c.Request.Context(), tenant(c), agentID, input.RequestID, aggregateID, input.Prompt, input.CallbackURL, override, effectiveModel)
	} else if input.CallbackURL != nil {
		callbackStore, ok := a.Store.(callbackRequestStore)
		if !ok {
			c.JSON(http.StatusServiceUnavailable, gin.H{"error": "callback endpoints are unavailable"})
			return
		}
		request, created, err = callbackStore.CreateRequestWithCallbackEndpoint(
			c.Request.Context(), tenant(c), agentID, input.RequestID, aggregateID, input.Prompt, input.CallbackURL, effectiveModel)
	} else {
		request, created, err = a.Store.CreateRequest(c.Request.Context(), tenant(c), agentID, input.RequestID, aggregateID, input.Prompt, effectiveModel)
	}
	if errors.Is(err, store.ErrCallbackEndpointNotRegistered) {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	if errors.Is(err, store.ErrPayloadConflict) {
		c.JSON(http.StatusConflict, gin.H{"error": err.Error()})
		return
	}
	if !writeRegistryError(c, err) {
		return
	}
	if err != nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "request could not be persisted"})
		return
	}
	if created {
		a.metrics().RequestsSubmitted.WithLabelValues("shared").Inc()
	}
	c.JSON(http.StatusAccepted, gin.H{"request": presentRequest(request, false), "created": created})
}

func replayModelMatches(existing *domain.ModelRef, explicit *domain.ModelRef, params domain.ModelParams) bool {
	if explicit != nil {
		return domain.ModelRefEqual(existing, explicit)
	}
	if existing == nil {
		return true
	}
	return params.DefaultModel != nil && domain.ModelRefEqual(existing, params.DefaultModel)
}

func (a API) respondReplay(c *gin.Context, existing domain.Request, aggregateID, hash string, override domain.RunBudgetOverride, explicitModel *domain.ModelRef, params domain.ModelParams) bool {
	if existing.PromptHash != hash || existing.AggregateID != aggregateID ||
		!override.MatchesDigest(existing.RunBudgetOverrideDigest) ||
		!replayModelMatches(existing.Model, explicitModel, params) {
		c.JSON(http.StatusConflict, gin.H{"error": store.ErrPayloadConflict.Error()})
		return true
	}
	c.JSON(http.StatusAccepted, gin.H{"request": presentRequest(existing, false), "created": false})
	return true
}

func (a API) writeSharedReplay(c *gin.Context, agentID uuid.UUID, requestID, aggregateID, hash string, override domain.RunBudgetOverride, explicitModel *domain.ModelRef, params domain.ModelParams) bool {
	lookup, ok := a.Store.(replayLookupStore)
	if !ok {
		return false
	}
	existing, found, err := lookup.LookupRequestForReplay(c.Request.Context(), tenant(c), agentID, requestID)
	if err != nil {
		if !writeRegistryError(c, err) {
			return true
		}
		return true
	}
	if !found {
		return false
	}
	return a.respondReplay(c, existing, aggregateID, hash, override, explicitModel, params)
}

func (a API) writeDedicatedReplay(c *gin.Context, agentID uuid.UUID, requestID, aggregateID, hash string, override domain.RunBudgetOverride, explicitModel *domain.ModelRef, params domain.ModelParams) bool {
	existing, err := a.Store.GetRequestByNaturalKey(c.Request.Context(), tenant(c), agentID, requestID)
	if errors.Is(err, pgx.ErrNoRows) {
		return false
	}
	if !writeRegistryError(c, err) {
		return true
	}
	return a.respondReplay(c, existing, aggregateID, hash, override, explicitModel, params)
}

func (a API) createDedicated(c *gin.Context, agent domain.Agent, requestID, aggregateID, prompt string, callbackURL *string, override domain.RunBudgetOverride, budgetStore runBudgetRequestStore, explicitModel *domain.ModelRef, params domain.ModelParams) {
	ctx := c.Request.Context()
	hash := domain.HashPrompt(prompt)
	if a.writeDedicatedReplay(c, agent.ID, requestID, aggregateID, hash, override, explicitModel, params) {
		return
	}
	if explicitModel != nil && !params.Contains(*explicitModel) {
		c.JSON(http.StatusBadRequest, gin.H{"error": "model not allowed"})
		return
	}
	if callbackURL != nil {
		callbackStore, ok := a.Store.(callbackRequestStore)
		if !ok {
			c.JSON(http.StatusServiceUnavailable, gin.H{"error": "callback endpoints are unavailable"})
			return
		}
		if _, err := callbackStore.ResolveCallbackEndpointForRequest(ctx, tenant(c), agent.ID, *callbackURL); err != nil {
			if errors.Is(err, store.ErrCallbackEndpointNotRegistered) {
				c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
				return
			}
			c.JSON(http.StatusServiceUnavailable, gin.H{"error": "request could not be persisted"})
			return
		}
	}
	if !agent.Enabled {
		writeRegistryError(c, store.ErrAgentDisabled)
		return
	}
	if !override.Empty() {
		if err := budgetStore.ValidateRunBudgetOverride(ctx, tenant(c), agent.ID, override); err != nil {
			if !a.writeDedicatedReplay(c, agent.ID, requestID, aggregateID, hash, override, explicitModel, params) {
				writeRegistryError(c, err)
			}
			return
		}
	}
	if emergency, ok := a.Store.(interface {
		CheckEmergencyAdmission(context.Context, string) error
	}); ok {
		if err := emergency.CheckEmergencyAdmission(ctx, tenant(c)); err != nil {
			var suspended *store.AdmissionSuspended
			if !errors.As(err, &suspended) || !a.writeDedicatedReplay(c, agent.ID, requestID, aggregateID, hash, override, explicitModel, params) {
				writeRegistryError(c, err)
			}
			return
		}
	}
	if a.Provisioner == nil {
		c.Header("Retry-After", "5")
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "dedicated actor provisioning is unavailable"})
		return
	}
	if quotaStore, ok := a.Store.(tenantQuotaPrecheckStore); ok {
		rejection, err := quotaStore.PrecheckTenantQuota(ctx, tenant(c))
		if !writeRegistryError(c, err) {
			return
		}
		if rejection != nil {
			if a.writeDedicatedReplay(c, agent.ID, requestID, aggregateID, hash, override, explicitModel, params) {
				return
			}
			a.metrics().TenantQuotaRejections.WithLabelValues(rejection.Quota, "tenant").Inc()
			writeRegistryError(c, rejection)
			return
		}
	}
	timeout := a.ProvisionTimeout
	if timeout <= 0 {
		timeout = 60 * time.Second
	}
	provisionCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	bindingID, err := a.Provisioner.EnsureAggregateBinding(provisionCtx, tenant(c), agent.ID, aggregateID)
	if err != nil {
		reason := "provisioning_failed"
		switch {
		case errors.Is(err, provision.ErrQuota):
			reason = "quota_exceeded"
		case errors.Is(err, ateapi.ErrCapacity):
			reason = "capacity_exhausted"
		}
		a.logger().Warn("dedicated actor provisioning unavailable",
			"tenant_id", tenant(c), "agent_id", agent.ID, "aggregate_id", aggregateID,
			"reason", reason, "error", err)
		c.Header("Retry-After", "5")
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "dedicated actor provisioning is unavailable"})
		return
	}
	var effectiveModel *domain.ModelRef
	if explicitModel != nil || params.DefaultModel != nil {
		var binding *domain.Binding
		if candidate, ok := a.bindingByID(ctx, bindingID); ok {
			binding = &candidate
		}
		var reject string
		effectiveModel, reject = a.effectiveRequestModel(ctx, binding, explicitModel, params)
		if reject != "" {
			c.JSON(http.StatusBadRequest, gin.H{"error": reject})
			return
		}
	}
	var request domain.Request
	var created bool
	if !override.Empty() {
		request, created, err = budgetStore.AdmitRequestWithBinding(
			ctx, tenant(c), agent.ID, bindingID, requestID, aggregateID, prompt, callbackURL, override, effectiveModel)
	} else if callbackURL != nil {
		callbackStore, ok := a.Store.(callbackRequestStore)
		if !ok {
			c.JSON(http.StatusServiceUnavailable, gin.H{"error": "callback endpoints are unavailable"})
			return
		}
		request, created, err = callbackStore.CreateRequestWithBindingWithCallbackEndpoint(
			ctx, tenant(c), agent.ID, bindingID, requestID, aggregateID, prompt, callbackURL, effectiveModel)
	} else {
		request, created, err = a.Store.CreateRequestWithBinding(ctx, tenant(c), agent.ID, bindingID, requestID, aggregateID, prompt, effectiveModel)
	}
	if errors.Is(err, store.ErrCallbackEndpointNotRegistered) {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	if errors.Is(err, store.ErrPayloadConflict) {
		c.JSON(http.StatusConflict, gin.H{"error": err.Error()})
		return
	}
	if !writeRegistryError(c, err) {
		return
	}
	if err != nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "request could not be persisted"})
		return
	}
	if created {
		a.metrics().RequestsSubmitted.WithLabelValues("dedicated").Inc()
	}
	c.JSON(http.StatusAccepted, gin.H{"request": presentRequest(request, false), "created": created})
}

func (a API) get(c *gin.Context) {
	id, ok := requestUUID(c)
	if !ok {
		return
	}
	request, err := a.Store.GetRequest(c.Request.Context(), tenant(c), id)
	if !writeRequestError(c, err) {
		return
	}
	if err := a.attachWaitView(c.Request.Context(), &request); err != nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "request could not be loaded"})
		return
	}
	if err := a.attachRollbackNotices(c.Request.Context(), &request); err != nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "request could not be loaded"})
		return
	}
	response := presentRequestOptions(request, true, true)
	if a.Artifacts != nil {
		imported, err := a.Artifacts.ListRequestArtifacts(c.Request.Context(), request.TenantID, request.ID)
		if err != nil {
			c.JSON(http.StatusServiceUnavailable, gin.H{"error": "request could not be loaded"})
			return
		}
		imported = domain.OrderProducedArtifacts(request.Result, imported)
		response.ProducedArtifacts = make([]artifactView, 0, len(imported))
		for _, artifact := range imported {
			response.ProducedArtifacts = append(response.ProducedArtifacts, artifactViewFor(artifact))
		}
	}
	c.JSON(http.StatusOK, gin.H{"request": response})
}

func (a API) events(c *gin.Context) {
	active := a.metrics().SSEConnectionsActive
	active.Inc()
	defer active.Dec()
	id, ok := requestUUID(c)
	if !ok {
		return
	}
	notifier := a.Notifier
	if notifier == nil {
		notifier, _ = a.Store.(RequestNotifier)
	}
	var notifications <-chan struct{}
	if notifier != nil {
		// Subscribe before the initial read so updates between the read and
		// entering the loop are not missed.
		channel, unsubscribe := notifier.SubscribeRequest(id)
		notifications = channel
		defer unsubscribe()
	}
	request, err := a.Store.GetRequest(c.Request.Context(), tenant(c), id)
	if !writeRequestError(c, err) {
		return
	}
	if err := a.attachWaitView(c.Request.Context(), &request); err != nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "request could not be loaded"})
		return
	}
	if err := a.attachRollbackNotices(c.Request.Context(), &request); err != nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "request could not be loaded"})
		return
	}
	response := presentRequestOptions(request, false, true)
	if terminal(request.Status) {
		if err := a.attachProducedArtifacts(c.Request.Context(), request, &response); err != nil {
			c.JSON(http.StatusServiceUnavailable, gin.H{"error": "request could not be loaded"})
			return
		}
	}
	flusher, ok := c.Writer.(http.Flusher)
	if !ok {
		c.JSON(http.StatusInternalServerError, gin.H{"error": "streaming is unavailable"})
		return
	}
	c.Header("Content-Type", "text/event-stream")
	c.Header("Cache-Control", "no-cache, no-transform")
	c.Header("Connection", "keep-alive")
	c.Header("X-Accel-Buffering", "no")
	// Flush headers immediately so a Last-Event-ID reconnect whose version
	// already matches still receives a live stream (no initial request frame).
	flusher.Flush()

	poll := a.EventPollInterval
	if poll <= 0 {
		poll = 5 * time.Second
	}
	heartbeat := a.HeartbeatInterval
	if heartbeat <= 0 {
		heartbeat = 15 * time.Second
	}
	stream := &sseStream{writer: c.Writer, flusher: flusher}
	relay := newProgressRelay(c.Request.Context(), a.Resolver, stream)
	defer relay.stop()

	version := requestVersion(request)
	if version != c.GetHeader("Last-Event-ID") {
		if err := stream.writeRequest(version, response); err != nil {
			return
		}
	}
	if terminal(request.Status) {
		return
	}
	relay.start(request)

	reauthorize := func() bool {
		if c.GetString(ctxAuthMode) == authModeCookie {
			sessions := a.sessionStore()
			token := c.GetString(ctxSessionToken)
			if sessions == nil || token == "" {
				return false
			}
			session, err := sessions.GetTenantSession(c.Request.Context(), token)
			return err == nil && session.TenantID == tenant(c)
		}
		currentTenant, err := a.Store.Authenticate(c.Request.Context(), bearer(c))
		return err == nil && currentTenant == tenant(c)
	}
	// refresh re-authenticates, reloads the request, and emits a frame when
	// its version changed. It returns true when the stream should end.
	refresh := func() bool {
		if !reauthorize() {
			return true
		}
		next, err := a.Store.GetRequest(c.Request.Context(), tenant(c), id)
		if err != nil {
			return true
		}
		nextVersion := requestVersion(next)
		if nextVersion == version {
			return false
		}
		if err := a.attachWaitView(c.Request.Context(), &next); err != nil {
			// A temporary wait-view query failure must not close the stream;
			// retry on the next tick with the previous version preserved.
			if a.Logger != nil {
				a.Logger.Warn("refresh SSE wait view", "request_id", id, "error", err)
			}
			return false
		}
		if err := a.attachRollbackNotices(c.Request.Context(), &next); err != nil {
			// Retry on the next tick with the previous version preserved.
			if a.Logger != nil {
				a.Logger.Warn("refresh SSE rollback notices", "request_id", id, "error", err)
			}
			return false
		}
		nextResponse := presentRequestOptions(next, false, true)
		if terminal(next.Status) {
			if err := a.attachProducedArtifacts(c.Request.Context(), next, &nextResponse); err != nil {
				// Retry the terminal frame on the next tick; never emit an
				// incomplete terminal snapshot.
				if a.Logger != nil {
					a.Logger.Warn("refresh SSE produced artifacts", "request_id", id, "error", err)
				}
				return false
			}
			// Stop progress before publishing the terminal frame so no
			// progress snapshot can follow it, then close the stream.
			relay.stop()
			if err := stream.writeRequest(nextVersion, nextResponse); err != nil {
				return true
			}
			return true
		}
		if err := stream.writeRequest(nextVersion, nextResponse); err != nil {
			return true
		}
		version = nextVersion
		relay.start(next)
		return false
	}

	pollTicker := time.NewTicker(poll)
	heartbeatTicker := time.NewTicker(heartbeat)
	defer pollTicker.Stop()
	defer heartbeatTicker.Stop()
	for {
		select {
		case <-c.Request.Context().Done():
			return
		case <-heartbeatTicker.C:
			if !reauthorize() {
				return
			}
			if err := stream.keepalive(); err != nil {
				return
			}
		case <-notifications:
			if refresh() {
				return
			}
		case <-pollTicker.C:
			if refresh() {
				return
			}
		}
	}
}

func tenant(c *gin.Context) string { return c.GetString("tenant") }
func bearer(c *gin.Context) string {
	header := c.GetHeader("Authorization")
	if !strings.HasPrefix(header, "Bearer ") {
		return ""
	}
	return strings.TrimPrefix(header, "Bearer ")
}
func constantEqual(a, b string) bool {
	return len(a) == len(b) && subtle.ConstantTimeCompare([]byte(a), []byte(b)) == 1
}
func decode(c *gin.Context, value any) error {
	decoder := json.NewDecoder(c.Request.Body)
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(value); err != nil {
		return err
	}
	if err := decoder.Decode(new(any)); err != io.EOF {
		return errors.New("expected one JSON value")
	}
	return nil
}
func pathUUID(c *gin.Context, name string) (uuid.UUID, bool) {
	id, err := uuid.Parse(c.Param(name))
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid identifier"})
		return uuid.Nil, false
	}
	return id, true
}
func (a API) authorizeAdmin(c *gin.Context) {
	if c.GetHeader("Authorization") != "" {
		if a.AdminToken == "" || !constantEqual(bearer(c), a.AdminToken) {
			a.auditDenied(c, http.StatusUnauthorized)
			c.AbortWithStatusJSON(http.StatusUnauthorized, gin.H{"error": "unauthorized"})
			return
		}
		c.Set(ctxAuthMode, authModeBearer)
		c.Set(ctxPrincipal, adminTokenPrincipal(a.AdminToken))
		c.Header("Cache-Control", "no-store")
		c.Next()
		return
	}
	token, err := c.Cookie(adminSessionCookie)
	if err != nil || token == "" {
		c.AbortWithStatusJSON(http.StatusUnauthorized, gin.H{"error": "unauthorized"})
		return
	}
	sessions := a.sessionStore()
	if sessions == nil || a.AdminToken == "" {
		a.clearSessionCookie(c, adminSessionCookie)
		c.AbortWithStatusJSON(http.StatusUnauthorized, gin.H{"error": "unauthorized"})
		return
	}
	session, err := sessions.GetAdminSession(c.Request.Context(), token, hashCredential(a.AdminToken))
	if errors.Is(err, pgx.ErrNoRows) {
		a.clearSessionCookie(c, adminSessionCookie)
		c.AbortWithStatusJSON(http.StatusUnauthorized, gin.H{"error": "unauthorized"})
		return
	}
	if err != nil {
		c.AbortWithStatusJSON(http.StatusServiceUnavailable, gin.H{"error": "authentication unavailable"})
		return
	}
	if isWriteMethod(c.Request.Method) && !validCSRF(c, session) {
		a.logAudit(c, auditEventCSRFRejected, "denied", "", "method", c.Request.Method)
		c.AbortWithStatusJSON(http.StatusForbidden, gin.H{"error": "invalid csrf token"})
		return
	}
	c.Set(ctxAuthMode, authModeCookie)
	if session.ID != uuid.Nil {
		c.Set(ctxResolvedBy, session.ID.String())
	}
	// Derive cookie principals from the underlying admin credential hash so
	// bearer and cookie requests authenticated by the same admin token (or by a
	// different credential supported in the future) share one principal.
	if session.CredentialHash != "" {
		c.Set(ctxPrincipal, adminCredentialPrincipal(session.CredentialHash))
	}
	c.Header("Cache-Control", "no-store")
	c.Next()
}
func adminCredentialPrincipal(credentialHash string) string {
	if len(credentialHash) < 16 {
		return ""
	}
	return "admin-token:" + credentialHash[:16]
}
func adminTokenPrincipal(token string) string {
	return adminCredentialPrincipal(hashCredential(token))
}
func adminPrincipal(c *gin.Context) string {
	return c.GetString(ctxPrincipal)
}
func writeRegistryError(c *gin.Context, err error) bool {
	var suspended *store.AdmissionSuspended
	var quotaErr *store.TenantQuotaExceeded
	switch {
	case err == nil:
		return true
	case errors.As(err, &suspended):
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": suspended.Error(), "scope": suspended.Scope})
		return false
	case errors.As(err, &quotaErr):
		c.Header("Retry-After", strconv.FormatInt(quotaErr.RetryAfter, 10))
		c.JSON(http.StatusTooManyRequests, gin.H{"error": "quota exceeded", "quota": quotaErr.Quota})
		return false
	case errors.Is(err, pgx.ErrNoRows):
		c.JSON(http.StatusNotFound, gin.H{"error": "resource not found"})
	case errors.Is(err, actor.ErrHarnessConflict):
		c.JSON(http.StatusConflict, gin.H{"error": actor.ErrHarnessConflict.Error()})
	case errors.Is(err, actor.ErrInvalidHarnessAdapter):
		c.JSON(http.StatusBadRequest, gin.H{"error": actor.ErrInvalidHarnessAdapter.Error()})
	case errors.Is(err, domain.ErrInvalidRunBudget):
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
	case errors.Is(err, store.ErrConflict), errors.Is(err, store.ErrAgentDisabled):
		c.JSON(http.StatusConflict, gin.H{"error": err.Error()})
	case errors.Is(err, store.ErrInvalid), errors.Is(err, actor.ErrRoute):
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid registry input"})
	default:
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "operation unavailable"})
	}
	return false
}

func requestUUID(c *gin.Context) (uuid.UUID, bool) {
	id, err := uuid.Parse(c.Param("id"))
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid request id"})
		return uuid.Nil, false
	}
	return id, true
}

func writeRequestError(c *gin.Context, err error) bool {
	if errors.Is(err, pgx.ErrNoRows) {
		c.JSON(http.StatusNotFound, gin.H{"error": "request not found"})
		return false
	}
	if err != nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "request could not be loaded"})
		return false
	}
	return true
}

func requestVersion(request domain.Request) string {
	return fmt.Sprintf("%d-%s", request.UpdatedAt.UnixNano(), request.Status)
}

func terminal(status string) bool {
	return status == "completed" || status == "failed"
}
