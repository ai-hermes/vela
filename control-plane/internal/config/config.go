package config

import (
	"fmt"
	"net"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/artifacts"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/ai-hermes/vela/control-plane/internal/policy"
	"github.com/ai-hermes/vela/control-plane/internal/toolsnapshot"
)

type Config struct {
	Mode                    string
	ListenAddr              string
	AdminToken              string
	PolicySecretKey         string
	PolicySecretKeyPrevious string
	PolicySecretKeyVersion  int
	PolicyAllowlist         []string
	// Request callbacks (batch 5.2a/5.2b).
	CallbackAllowlist              []string
	CallbackPerEndpointConcurrency int

	// CredentialEnvExemptionsFile is the operator-maintained approved legacy
	// CredentialEnv list with expiry (P7c). Empty denies all legacy use.
	CredentialEnvExemptionsFile string

	ProfilesFile        string
	BootstrapFile       string
	DatabaseURL         string
	RedisAddr           string
	RedisPassword       string
	RedisDB             int
	Stream              string
	ConsumerGroup       string
	ConsumerName        string
	PollInterval        time.Duration
	ReconcileInterval   time.Duration
	PendingMinIdle      time.Duration
	ActorRequestTimeout time.Duration
	DispatchMaxAttempts int
	DispatchRetryBase   time.Duration
	DispatchRetryMax    time.Duration
	// Request harvest (request-harvest.md §2.4).
	HarvestTimeout     time.Duration
	HarvestConcurrency int
	// Tool-call snapshot limits (request-harvest.md §3.3).
	ToolSnapshotMaxRecords int
	ToolSnapshotMaxBytes   int64
	// Projected Pod identity credential bundle presented to the Substrate
	// router, and the Service DNS trust bundle that signs its serving
	// certificate. Both rotate; the client re-reads them per handshake.
	ActorClientCert string
	ActorServerCA   string
	// Dedicated actor provisioning against ate-api.
	AteAPIAddr        string
	AteAPIServerName  string
	ProvisionTimeout  time.Duration
	ProvisionLease    time.Duration
	ProvisionWaitPoll time.Duration
	// Dedicated actor phase 2/3 lifecycle controls.
	IdleSuspendAfter       time.Duration
	AggregateDeleteAfter   time.Duration
	MaxAggregatesPerAgent  int
	FailedRetryMaxAttempts int
	FailedRetryBase        time.Duration
	FailedRetryMax         time.Duration
	SuspendPrepareTimeout  time.Duration
	// Wait delivery, timeout scanner, and canceler loops.
	WaitDeliveryInterval        time.Duration
	WaitDeliveryBatch           int
	WaitDeliveryLease           time.Duration
	WaitDeliveryMaxAttempts     int
	WaitDeliveryRetryBase       time.Duration
	WaitDeliveryRetryMax        time.Duration
	WaitTimeoutInterval         time.Duration
	WaitTimeoutBatch            int
	CancelInterval              time.Duration
	CancelBatch                 int
	CancelLease                 time.Duration
	CancelMaxAttempts           int
	CancelRetryBase             time.Duration
	CancelRetryMax              time.Duration
	EmergencyStopGrace          time.Duration
	EmergencyStopMaxFailures    int
	EmergencyStopFailureTimeout time.Duration
	// Subagent call-tree limits (waits design §5.2 / v2 §4.5).
	SubagentMaxDepth    int
	SubagentMaxFanout   int
	SubagentMaxCalls    int
	SubagentMaxDuration time.Duration
	SubagentMaxTokens   int64
	// Tenant quota defaults (docs/tenant-quotas.md §3). Zero disables the
	// dimension; per-tenant overrides are stored in vela.tenant_quotas.
	TenantQuotaMaxConcurrent int
	TenantQuotaRPM           int
	TenantQuotaDailyTokens   int64
	// Console browser sessions.
	SessionTTL                 time.Duration
	SessionCookieSecure        string
	AuditEventsEnabled         bool
	ToolAuditCollectionEnabled bool
	// MetricsEnabled toggles GET /metrics on the HTTP API.
	MetricsEnabled bool
	// MetricsListenAddr, when non-empty, exposes /metrics on a dedicated
	// listener for every control-plane process (including worker-only modes).
	// The API listener then answers 404 for /metrics so there is a single
	// metrics surface.
	MetricsListenAddr string
	// Per-identity API rate limiting. RateLimitRPS=0 disables limiting;
	// RateLimitBurst=0 defaults to max(1, RateLimitRPS*2).
	RateLimitRPS   int
	RateLimitBurst int
	// Per-client-IP rate limiting for /auth/tenant/login, /auth/admin/login,
	// and /auth/logout (credential guessing protection). AuthRateLimitRPS=0
	// disables; a non-positive burst defaults to max(1, AuthRateLimitRPS*2).
	AuthRateLimitRPS   int
	AuthRateLimitBurst int
	// GET /auth/session is resolved server-side by the Studio BFF for every
	// browser, so it shares the Studio egress IP and must not consume the
	// login bucket. AuthSessionRateLimitRPS=0 disables; a non-positive burst
	// defaults to max(1, AuthSessionRateLimitRPS*2).
	AuthSessionRateLimitRPS   int
	AuthSessionRateLimitBurst int
	// TrustedProxies lists reverse-proxy IPs/CIDRs whose Forwarded-For
	// headers are honored when deriving the client IP. Empty (nil) trusts no
	// proxy, so the direct peer (RemoteAddr) is always used and spoofed
	// X-Forwarded-For values are ignored.
	TrustedProxies []string
	// ActorResponseMaxBytes bounds JSON response bodies read from the Actor
	// /submissions/:id endpoint; reading past it fails instead of truncating.
	ActorResponseMaxBytes int64
	// DatabaseMaxConns is the pgx pool size per control-plane process.
	DatabaseMaxConns int
	// SkillCacheDir is the root directory for read-only materialized OCI skills.
	SkillCacheDir string
	// SkillRegistryAllowlist restricts OCI registry/token/redirect hosts.
	SkillRegistryAllowlist []string
	// SkillCredentialsFile/SkillCredentials hold registry credentialRefs. The
	// inline JSON value is treated as a secret and is never logged.
	SkillCredentialsFile string
	SkillCredentials     string
	// CONTROL_CONFIG_BUNDLE_REGISTRY is a host[:port] or origin using the skill
	// registry allowlist. CONTROL_CONFIG_BUNDLE_REPOSITORY_PREFIX defaults to vela.
	ConfigBundleRegistry, ConfigBundleRepositoryPrefix string
	// CONTROL_CONFIG_BUNDLE_CREDENTIALS_FILE or CONTROL_CONFIG_BUNDLE_CREDENTIALS
	// supplies a skills-format credential map with a dedicated "write" entry.
	ConfigBundleCredentialsFile, ConfigBundleCredentials string
	ConfigBundleActivationEnabled                        bool
	ConfigBundleActivationTimeout                        time.Duration
	ConfigTemplateRecheckInterval                        time.Duration
	ConfigBundleApprovedSkills                           []string
	// CONTROL_CONFIG_BUNDLE_SKILL_LICENSE_ENFORCEMENT_ENABLED enables the B.2
	// skill redistribution policy. It defaults off until operators finish the B3
	// legacy ready-layer inventory and backfill (operations-runbook §8).
	// CONTROL_CONFIG_BUNDLE_TRUSTED_SKILL_REPOSITORIES
	// lists exact parsed registry/repository names trusted for annotated skills.
	ConfigBundleSkillLicenseEnforcementEnabled bool
	ConfigBundleTrustedSkillRepositories       []string
	// Presigned artifacts (v2 batch 5.3). Signing key is optional; when absent
	// artifact endpoints fail closed with 503 while the API still starts.
	ArtifactSigningKey                string
	ArtifactSigningKeyPrevious        string
	ArtifactSigningKeyVersion         int
	ArtifactSigningKeyPreviousVersion int
	ArtifactKeys                      *artifacts.KeyRing
	ArtifactDir                       string
	ArtifactMaxBytes                  int64
	ArtifactURLTTL                    time.Duration
	AgentArtifactTTL                  time.Duration
}

func Load() (Config, error) {
	cfg := Config{
		Mode:                       env("CONTROL_MODE", "all"),
		ListenAddr:                 env("CONTROL_LISTEN_ADDR", "127.0.0.1:8080"),
		AdminToken:                 os.Getenv("CONTROL_ADMIN_TOKEN"),
		PolicySecretKey:            os.Getenv("CONTROL_POLICY_SECRET_KEY"),
		PolicySecretKeyPrevious:    os.Getenv("CONTROL_POLICY_SECRET_KEY_PREVIOUS"),
		ProfilesFile:               os.Getenv("CONTROL_ACTOR_PROFILES_FILE"),
		BootstrapFile:              os.Getenv("CONTROL_BOOTSTRAP_FILE"),
		DatabaseURL:                env("CONTROL_DATABASE_URL", "postgresql://vela:local-vela-only@127.0.0.1:55440/vela"),
		RedisAddr:                  env("CONTROL_REDIS_ADDR", "127.0.0.1:56379"),
		RedisPassword:              os.Getenv("CONTROL_REDIS_PASSWORD"),
		Stream:                     env("CONTROL_REDIS_STREAM", "vela:requests"),
		ConsumerGroup:              env("CONTROL_REDIS_GROUP", "vela-dispatchers"),
		ConsumerName:               env("CONTROL_REDIS_CONSUMER", hostname()),
		PollInterval:               duration("CONTROL_POLL_INTERVAL", 500*time.Millisecond),
		ReconcileInterval:          duration("CONTROL_RECONCILE_INTERVAL", time.Second),
		PendingMinIdle:             duration("CONTROL_PENDING_MIN_IDLE", 15*time.Second),
		ActorRequestTimeout:        duration("CONTROL_ACTOR_TIMEOUT", 12*time.Second),
		HarvestTimeout:             duration("CONTROL_HARVEST_TIMEOUT", 120*time.Second),
		DispatchMaxAttempts:        5,
		DispatchRetryBase:          duration("CONTROL_DISPATCH_RETRY_BASE", 2*time.Second),
		DispatchRetryMax:           duration("CONTROL_DISPATCH_RETRY_MAX", time.Minute),
		ActorClientCert:            env("CONTROL_ACTOR_CLIENT_CERT", "/run/podidentity.podcert.ate.dev/credential-bundle.pem"),
		ActorServerCA:              env("CONTROL_ACTOR_SERVER_CA", "/run/servicedns.podcert.ate.dev/trust-bundle.pem"),
		AteAPIAddr:                 env("CONTROL_ATE_API_ADDR", "api.ate-system.svc:443"),
		AteAPIServerName:           env("CONTROL_ATE_API_SERVER_NAME", "api.ate-system.svc"),
		ProvisionTimeout:           duration("CONTROL_PROVISION_TIMEOUT", 60*time.Second),
		ProvisionLease:             duration("CONTROL_PROVISION_LEASE", 90*time.Second),
		ProvisionWaitPoll:          duration("CONTROL_PROVISION_WAIT_POLL", 250*time.Millisecond),
		FailedRetryBase:            duration("CONTROL_FAILED_RETRY_BASE", 30*time.Second),
		FailedRetryMax:             duration("CONTROL_FAILED_RETRY_MAX", 10*time.Minute),
		SuspendPrepareTimeout:      duration("CONTROL_SUSPEND_PREPARE_TIMEOUT", 5*time.Second),
		WaitDeliveryInterval:       duration("CONTROL_WAIT_DELIVERY_INTERVAL", time.Second),
		WaitDeliveryLease:          duration("CONTROL_WAIT_DELIVERY_LEASE", 30*time.Second),
		WaitDeliveryRetryBase:      duration("CONTROL_WAIT_DELIVERY_RETRY_BASE", 2*time.Second),
		WaitDeliveryRetryMax:       duration("CONTROL_WAIT_DELIVERY_RETRY_MAX", time.Minute),
		WaitTimeoutInterval:        duration("CONTROL_WAIT_TIMEOUT_INTERVAL", time.Second),
		CancelInterval:             duration("CONTROL_CANCEL_INTERVAL", time.Second),
		CancelLease:                duration("CONTROL_CANCEL_LEASE", 30*time.Second),
		CancelRetryBase:            duration("CONTROL_CANCEL_RETRY_BASE", 5*time.Second),
		CancelRetryMax:             duration("CONTROL_CANCEL_RETRY_MAX", time.Minute),
		MetricsListenAddr:          os.Getenv("CONTROL_METRICS_LISTEN_ADDR"),
		SkillCacheDir:              env("CONTROL_SKILL_CACHE_DIR", "/var/lib/vela/skills"),
		SkillCredentialsFile:       os.Getenv("CONTROL_SKILL_CREDENTIALS_FILE"),
		SkillCredentials:           os.Getenv("CONTROL_SKILL_CREDENTIALS"),
		ArtifactSigningKey:         os.Getenv("CONTROL_ARTIFACT_SIGNING_KEY"),
		ArtifactSigningKeyPrevious: os.Getenv("CONTROL_ARTIFACT_SIGNING_KEY_PREVIOUS"),
		ArtifactDir:                env("CONTROL_ARTIFACT_DIR", "/var/lib/vela/artifacts"),
	}
	cfg.SkillRegistryAllowlist = splitList(os.Getenv("CONTROL_SKILL_REGISTRY_ALLOWLIST"))
	cfg.CredentialEnvExemptionsFile = os.Getenv("CONTROL_CREDENTIAL_ENV_EXEMPTIONS_FILE")
	cfg.ConfigBundleRegistry = os.Getenv("CONTROL_CONFIG_BUNDLE_REGISTRY")
	cfg.ConfigBundleRepositoryPrefix = env("CONTROL_CONFIG_BUNDLE_REPOSITORY_PREFIX", "vela")
	cfg.ConfigBundleCredentialsFile = os.Getenv("CONTROL_CONFIG_BUNDLE_CREDENTIALS_FILE")
	cfg.ConfigBundleCredentials = os.Getenv("CONTROL_CONFIG_BUNDLE_CREDENTIALS")
	cfg.ConfigBundleApprovedSkills = splitList(os.Getenv("CONTROL_CONFIG_BUNDLE_APPROVED_SKILLS"))
	cfg.ConfigBundleTrustedSkillRepositories = splitList(os.Getenv("CONTROL_CONFIG_BUNDLE_TRUSTED_SKILL_REPOSITORIES"))
	cfg.PolicyAllowlist = splitList(os.Getenv("CONTROL_POLICY_ALLOWLIST"))
	cfg.CallbackAllowlist = splitList(os.Getenv("CONTROL_CALLBACK_ALLOWLIST"))
	var err error
	cfg.ConfigBundleActivationEnabled, err = boolEnv("CONTROL_CONFIG_BUNDLE_ACTIVATION_ENABLED", false)
	if err != nil {
		return Config{}, err
	}
	cfg.ConfigBundleActivationTimeout, err = positiveDuration("CONTROL_CONFIG_BUNDLE_ACTIVATION_TIMEOUT", 5*time.Minute)
	if err != nil {
		return Config{}, err
	}
	cfg.ConfigBundleSkillLicenseEnforcementEnabled, err = boolEnv("CONTROL_CONFIG_BUNDLE_SKILL_LICENSE_ENFORCEMENT_ENABLED", false)
	if err != nil {
		return Config{}, err
	}
	cfg.ConfigTemplateRecheckInterval, err = positiveDuration("CONTROL_CONFIG_TEMPLATE_RECHECK_INTERVAL", time.Minute)
	if err != nil {
		return Config{}, err
	}
	cfg.CallbackPerEndpointConcurrency, err = positiveInt("CONTROL_CALLBACK_PER_ENDPOINT_CONCURRENCY", 4)
	if err != nil {
		return Config{}, err
	}
	cfg.MetricsEnabled, err = boolEnv("CONTROL_METRICS_ENABLED", true)
	if err != nil {
		return Config{}, err
	}
	cfg.AuditEventsEnabled, err = boolEnv("CONTROL_AUDIT_EVENTS_ENABLED", false)
	if err != nil {
		return Config{}, err
	}
	cfg.ToolAuditCollectionEnabled, err = boolEnv("CONTROL_TOOL_AUDIT_COLLECTION_ENABLED", cfg.AuditEventsEnabled)
	if err != nil {
		return Config{}, err
	}
	cfg.IdleSuspendAfter, err = durationAllowZero("CONTROL_IDLE_SUSPEND_AFTER", 10*time.Minute)
	if err != nil {
		return Config{}, err
	}
	cfg.AggregateDeleteAfter, err = durationAllowZero("CONTROL_AGGREGATE_DELETE_AFTER", 0)
	if err != nil {
		return Config{}, err
	}
	cfg.MaxAggregatesPerAgent, err = nonNegativeInt("CONTROL_DEDICATED_MAX_AGGREGATES_PER_AGENT", 20)
	if err != nil {
		return Config{}, err
	}
	cfg.FailedRetryMaxAttempts, err = nonNegativeInt("CONTROL_FAILED_RETRY_MAX_ATTEMPTS", 5)
	if err != nil {
		return Config{}, err
	}
	cfg.SessionTTL, err = positiveDuration("CONTROL_SESSION_TTL", 12*time.Hour)
	if err != nil {
		return Config{}, err
	}
	cfg.SessionCookieSecure, err = cookieSecureMode("CONTROL_SESSION_COOKIE_SECURE", "auto")
	if err != nil {
		return Config{}, err
	}
	cfg.ActorResponseMaxBytes, err = positiveInt64("CONTROL_ACTOR_RESPONSE_MAX_BYTES", 8<<20)
	if err != nil {
		return Config{}, err
	}
	cfg.DatabaseMaxConns, err = positiveInt("CONTROL_DB_MAX_CONNS", 16)
	if err != nil {
		return Config{}, err
	}
	cfg.HarvestConcurrency, err = positiveInt("CONTROL_HARVEST_CONCURRENCY", 8)
	if err != nil {
		return Config{}, err
	}
	cfg.ToolSnapshotMaxRecords, err = positiveInt("CONTROL_TOOL_SNAPSHOT_MAX_RECORDS", toolsnapshot.DefaultMaxRecords)
	if err != nil {
		return Config{}, err
	}
	cfg.ToolSnapshotMaxBytes, err = positiveInt64("CONTROL_TOOL_SNAPSHOT_MAX_BYTES", toolsnapshot.DefaultMaxBytes)
	if err != nil {
		return Config{}, err
	}
	cfg.ArtifactMaxBytes, err = positiveInt64("CONTROL_ARTIFACT_MAX_BYTES", artifacts.DefaultMaxBytes)
	if err != nil {
		return Config{}, err
	}
	cfg.ArtifactURLTTL, err = positiveDuration("CONTROL_ARTIFACT_URL_TTL", artifacts.DefaultURLTTL)
	if err != nil {
		return Config{}, err
	}
	cfg.AgentArtifactTTL, err = durationAllowZero("CONTROL_AGENT_ARTIFACT_TTL", artifacts.DefaultAgentArtifactTTL)
	if err != nil {
		return Config{}, err
	}
	cfg.WaitDeliveryBatch, err = positiveInt("CONTROL_WAIT_DELIVERY_BATCH", 20)
	if err != nil {
		return Config{}, err
	}
	cfg.WaitDeliveryMaxAttempts, err = positiveInt("CONTROL_WAIT_DELIVERY_MAX_ATTEMPTS", 5)
	if err != nil {
		return Config{}, err
	}
	cfg.WaitTimeoutBatch, err = positiveInt("CONTROL_WAIT_TIMEOUT_BATCH", 50)
	if err != nil {
		return Config{}, err
	}
	cfg.CancelBatch, err = positiveInt("CONTROL_CANCEL_BATCH", 20)
	if err != nil {
		return Config{}, err
	}
	cfg.EmergencyStopGrace, err = durationAllowZero("CONTROL_EMERGENCY_STOP_GRACE", 30*time.Second)
	if err != nil {
		return Config{}, err
	}
	cfg.EmergencyStopMaxFailures, err = positiveInt("CONTROL_EMERGENCY_STOP_MAX_FAILURES", 5)
	if err != nil {
		return Config{}, err
	}
	cfg.EmergencyStopFailureTimeout, err = positiveDuration("CONTROL_EMERGENCY_STOP_FAILURE_TIMEOUT", 10*time.Minute)
	if err != nil {
		return Config{}, err
	}
	cfg.CancelMaxAttempts, err = positiveInt("CONTROL_CANCEL_MAX_ATTEMPTS", 5)
	if err != nil {
		return Config{}, err
	}
	cfg.AuthRateLimitRPS, err = nonNegativeInt("CONTROL_AUTH_RATE_LIMIT_RPS", 5)
	if err != nil {
		return Config{}, err
	}
	cfg.AuthRateLimitBurst, err = nonNegativeInt("CONTROL_AUTH_RATE_LIMIT_BURST", 10)
	if err != nil {
		return Config{}, err
	}
	if cfg.AuthRateLimitRPS > 0 && cfg.AuthRateLimitBurst == 0 {
		cfg.AuthRateLimitBurst = cfg.AuthRateLimitRPS * 2
		if cfg.AuthRateLimitBurst < 1 {
			cfg.AuthRateLimitBurst = 1
		}
	}
	cfg.AuthSessionRateLimitRPS, err = nonNegativeInt("CONTROL_AUTH_SESSION_RATE_LIMIT_RPS", 50)
	if err != nil {
		return Config{}, err
	}
	cfg.AuthSessionRateLimitBurst, err = nonNegativeInt("CONTROL_AUTH_SESSION_RATE_LIMIT_BURST", 100)
	if err != nil {
		return Config{}, err
	}
	if cfg.AuthSessionRateLimitRPS > 0 && cfg.AuthSessionRateLimitBurst == 0 {
		cfg.AuthSessionRateLimitBurst = cfg.AuthSessionRateLimitRPS * 2
		if cfg.AuthSessionRateLimitBurst < 1 {
			cfg.AuthSessionRateLimitBurst = 1
		}
	}
	cfg.TrustedProxies, err = trustedProxyList("CONTROL_TRUSTED_PROXIES")
	if err != nil {
		return Config{}, err
	}
	cfg.RateLimitRPS, err = nonNegativeInt("CONTROL_RATE_LIMIT_RPS", 0)
	if err != nil {
		return Config{}, err
	}
	cfg.RateLimitBurst, err = nonNegativeInt("CONTROL_RATE_LIMIT_BURST", 0)
	if err != nil {
		return Config{}, err
	}
	if cfg.RateLimitRPS > 0 && cfg.RateLimitBurst == 0 {
		cfg.RateLimitBurst = cfg.RateLimitRPS * 2
		if cfg.RateLimitBurst < 1 {
			cfg.RateLimitBurst = 1
		}
	}
	cfg.RedisDB, err = strconv.Atoi(env("CONTROL_REDIS_DB", "0"))
	if err != nil {
		return Config{}, fmt.Errorf("CONTROL_REDIS_DB: %w", err)
	}
	cfg.DispatchMaxAttempts, err = strconv.Atoi(env("CONTROL_DISPATCH_MAX_ATTEMPTS", "5"))
	if err != nil || cfg.DispatchMaxAttempts < 1 {
		return Config{}, fmt.Errorf("CONTROL_DISPATCH_MAX_ATTEMPTS must be a positive integer")
	}
	if cfg.DispatchRetryMax < cfg.DispatchRetryBase {
		cfg.DispatchRetryMax = cfg.DispatchRetryBase
	}
	if cfg.FailedRetryMax < cfg.FailedRetryBase {
		cfg.FailedRetryMax = cfg.FailedRetryBase
	}
	if cfg.WaitDeliveryRetryMax < cfg.WaitDeliveryRetryBase {
		cfg.WaitDeliveryRetryMax = cfg.WaitDeliveryRetryBase
	}
	if cfg.CancelRetryMax < cfg.CancelRetryBase {
		cfg.CancelRetryMax = cfg.CancelRetryBase
	}
	switch cfg.Mode {
	case "all", "api", "relay", "dispatcher", "reconciler", "migrate":
	default:
		return Config{}, fmt.Errorf("unsupported CONTROL_MODE %q", cfg.Mode)
	}
	if (cfg.Mode == "all" || cfg.Mode == "api") && len(cfg.AdminToken) < 32 {
		return Config{}, fmt.Errorf("CONTROL_ADMIN_TOKEN must contain at least 32 characters")
	}
	if cfg.Mode == "all" || cfg.Mode == "api" || cfg.Mode == "reconciler" {
		versionRaw := strings.TrimSpace(os.Getenv("CONTROL_POLICY_SECRET_KEY_VERSION"))
		currentKey := strings.TrimSpace(cfg.PolicySecretKey)
		previousKey := strings.TrimSpace(cfg.PolicySecretKeyPrevious)
		if currentKey == "" {
			// Policy Hook secret encryption is optional so existing deployments
			// upgrade without a new mandatory env var. Hook creation fails with
			// 503 and existing hooks fail closed at runtime when unconfigured.
			if previousKey != "" {
				return Config{}, fmt.Errorf("CONTROL_POLICY_SECRET_KEY_PREVIOUS requires CONTROL_POLICY_SECRET_KEY")
			}
			if versionRaw != "" {
				return Config{}, fmt.Errorf("CONTROL_POLICY_SECRET_KEY_VERSION requires CONTROL_POLICY_SECRET_KEY")
			}
			cfg.PolicySecretKeyVersion = 0
		} else {
			cfg.PolicySecretKeyVersion = 1
			if versionRaw != "" {
				parsed, err := strconv.Atoi(versionRaw)
				if err != nil || parsed <= 0 {
					return Config{}, fmt.Errorf("CONTROL_POLICY_SECRET_KEY_VERSION must be a positive integer")
				}
				cfg.PolicySecretKeyVersion = parsed
			} else if previousKey != "" {
				cfg.PolicySecretKeyVersion = 2
			}
			if _, err := policy.ParseKeyRing(currentKey, previousKey, cfg.PolicySecretKeyVersion); err != nil {
				return Config{}, fmt.Errorf("CONTROL_POLICY_SECRET_KEY: %w", err)
			}
		}
		artifactVersionRaw := strings.TrimSpace(os.Getenv("CONTROL_ARTIFACT_SIGNING_KEY_VERSION"))
		artifactPreviousVersionRaw := strings.TrimSpace(os.Getenv("CONTROL_ARTIFACT_SIGNING_KEY_PREVIOUS_VERSION"))
		artifactCurrent := strings.TrimSpace(cfg.ArtifactSigningKey)
		artifactPrevious := strings.TrimSpace(cfg.ArtifactSigningKeyPrevious)
		if artifactCurrent == "" {
			if artifactPrevious != "" {
				return Config{}, fmt.Errorf("CONTROL_ARTIFACT_SIGNING_KEY_PREVIOUS requires CONTROL_ARTIFACT_SIGNING_KEY")
			}
			if artifactPreviousVersionRaw != "" {
				return Config{}, fmt.Errorf("CONTROL_ARTIFACT_SIGNING_KEY_PREVIOUS_VERSION requires CONTROL_ARTIFACT_SIGNING_KEY_PREVIOUS")
			}
			if artifactVersionRaw != "" {
				return Config{}, fmt.Errorf("CONTROL_ARTIFACT_SIGNING_KEY_VERSION requires CONTROL_ARTIFACT_SIGNING_KEY")
			}
			cfg.ArtifactSigningKeyVersion = 0
			cfg.ArtifactSigningKeyPreviousVersion = 0
		} else {
			cfg.ArtifactSigningKeyVersion = 1
			if artifactVersionRaw != "" {
				parsed, err := strconv.Atoi(artifactVersionRaw)
				if err != nil || parsed <= 0 {
					return Config{}, fmt.Errorf("CONTROL_ARTIFACT_SIGNING_KEY_VERSION must be a positive integer")
				}
				cfg.ArtifactSigningKeyVersion = parsed
			} else if artifactPrevious != "" {
				cfg.ArtifactSigningKeyVersion = 2
			}
			if artifactPreviousVersionRaw != "" {
				if artifactPrevious == "" {
					return Config{}, fmt.Errorf("CONTROL_ARTIFACT_SIGNING_KEY_PREVIOUS_VERSION requires CONTROL_ARTIFACT_SIGNING_KEY_PREVIOUS")
				}
				parsed, err := strconv.Atoi(artifactPreviousVersionRaw)
				if err != nil || parsed <= 0 {
					return Config{}, fmt.Errorf("CONTROL_ARTIFACT_SIGNING_KEY_PREVIOUS_VERSION must be a positive integer")
				}
				cfg.ArtifactSigningKeyPreviousVersion = parsed
			} else if artifactPrevious != "" && cfg.ArtifactSigningKeyVersion >= 2 {
				cfg.ArtifactSigningKeyPreviousVersion = cfg.ArtifactSigningKeyVersion - 1
			}
			keyRing, err := artifacts.ParseKeyRingWithVersions(
				artifactCurrent, artifactPrevious, cfg.ArtifactSigningKeyVersion, cfg.ArtifactSigningKeyPreviousVersion)
			if err != nil {
				return Config{}, fmt.Errorf("CONTROL_ARTIFACT_SIGNING_KEY: %w", err)
			}
			cfg.ArtifactKeys = keyRing
		}
	}
	subagentDefaults := domain.DefaultSubagentLimits()
	if cfg.SubagentMaxDepth, err = positiveInt("CONTROL_SUBAGENT_MAX_DEPTH", subagentDefaults.MaxDepth); err != nil {
		return Config{}, err
	}
	if cfg.SubagentMaxFanout, err = positiveInt("CONTROL_SUBAGENT_MAX_FANOUT", subagentDefaults.MaxFanout); err != nil {
		return Config{}, err
	}
	if cfg.SubagentMaxCalls, err = positiveInt("CONTROL_SUBAGENT_MAX_CALLS", subagentDefaults.MaxCalls); err != nil {
		return Config{}, err
	}
	if cfg.SubagentMaxDuration, err = positiveDuration("CONTROL_SUBAGENT_MAX_DURATION", subagentDefaults.MaxDuration); err != nil {
		return Config{}, err
	}
	if cfg.SubagentMaxTokens, err = positiveInt64("CONTROL_SUBAGENT_MAX_TOKENS", subagentDefaults.MaxTokens); err != nil {
		return Config{}, err
	}
	if cfg.TenantQuotaMaxConcurrent, err = nonNegativeInt("CONTROL_TENANT_QUOTA_MAX_CONCURRENT", domain.DefaultTenantQuotaMaxConcurrent); err != nil {
		return Config{}, err
	}
	if cfg.TenantQuotaRPM, err = nonNegativeInt("CONTROL_TENANT_QUOTA_RPM", domain.DefaultTenantQuotaRPM); err != nil {
		return Config{}, err
	}
	if cfg.TenantQuotaDailyTokens, err = nonNegativeInt64("CONTROL_TENANT_QUOTA_DAILY_TOKENS", domain.DefaultTenantQuotaDailyTokens); err != nil {
		return Config{}, err
	}
	if cfg.ProfilesFile == "" && (cfg.Mode == "all" || cfg.Mode == "api" || cfg.Mode == "dispatcher" || cfg.Mode == "reconciler" || cfg.BootstrapFile != "") {
		return Config{}, fmt.Errorf("CONTROL_ACTOR_PROFILES_FILE is required")
	}
	if strings.Contains(cfg.DatabaseURL, "sslmode=disable") && os.Getenv("CONTROL_ALLOW_INSECURE_PG") != "1" {
		return Config{}, fmt.Errorf("insecure PostgreSQL requires CONTROL_ALLOW_INSECURE_PG=1")
	}
	return cfg, nil
}

func splitList(raw string) []string {
	if strings.TrimSpace(raw) == "" {
		return nil
	}
	parts := strings.Split(raw, ",")
	values := make([]string, 0, len(parts))
	for _, part := range parts {
		part = strings.TrimSpace(part)
		if part != "" {
			values = append(values, part)
		}
	}
	if len(values) == 0 {
		return nil
	}
	return values
}

func env(name, fallback string) string {
	if value := os.Getenv(name); value != "" {
		return value
	}
	return fallback
}

func duration(name string, fallback time.Duration) time.Duration {
	value := os.Getenv(name)
	if value == "" {
		return fallback
	}
	parsed, err := time.ParseDuration(value)
	if err != nil || parsed <= 0 {
		return fallback
	}
	return parsed
}

func durationAllowZero(name string, fallback time.Duration) (time.Duration, error) {
	value := os.Getenv(name)
	if value == "" {
		return fallback, nil
	}
	parsed, err := time.ParseDuration(value)
	if err != nil || parsed < 0 {
		return 0, fmt.Errorf("%s must be a non-negative duration", name)
	}
	return parsed, nil
}

func positiveDuration(name string, fallback time.Duration) (time.Duration, error) {
	value := os.Getenv(name)
	if value == "" {
		return fallback, nil
	}
	parsed, err := time.ParseDuration(value)
	if err != nil || parsed <= 0 {
		return 0, fmt.Errorf("%s must be a positive duration", name)
	}
	return parsed, nil
}

func cookieSecureMode(name, fallback string) (string, error) {
	value := strings.ToLower(strings.TrimSpace(os.Getenv(name)))
	if value == "" {
		return fallback, nil
	}
	switch value {
	case "auto", "true", "false":
		return value, nil
	default:
		return "", fmt.Errorf("%s must be one of auto, true, false", name)
	}
}

func boolEnv(name string, fallback bool) (bool, error) {
	value := os.Getenv(name)
	if value == "" {
		return fallback, nil
	}
	parsed, err := strconv.ParseBool(value)
	if err != nil {
		return false, fmt.Errorf("%s must be a boolean", name)
	}
	return parsed, nil
}

// trustedProxyList parses a comma-separated list of IP addresses or CIDRs.
// An empty value (including whitespace/empty entries) yields nil, which
// means no proxy is trusted.
func trustedProxyList(name string) ([]string, error) {
	value := os.Getenv(name)
	if strings.TrimSpace(value) == "" {
		return nil, nil
	}
	entries := strings.Split(value, ",")
	proxies := make([]string, 0, len(entries))
	for _, entry := range entries {
		entry = strings.TrimSpace(entry)
		if entry == "" {
			continue
		}
		var valid bool
		if strings.Contains(entry, "/") {
			_, _, err := net.ParseCIDR(entry)
			valid = err == nil
		} else {
			valid = net.ParseIP(entry) != nil
		}
		if !valid {
			return nil, fmt.Errorf("%s must be a list of IP addresses or CIDRs (invalid entry %q)", name, entry)
		}
		proxies = append(proxies, entry)
	}
	if len(proxies) == 0 {
		return nil, nil
	}
	return proxies, nil
}

func nonNegativeInt(name string, fallback int) (int, error) {
	value := os.Getenv(name)
	if value == "" {
		return fallback, nil
	}
	parsed, err := strconv.Atoi(value)
	if err != nil || parsed < 0 {
		return 0, fmt.Errorf("%s must be a non-negative integer", name)
	}
	return parsed, nil
}

func positiveInt(name string, fallback int) (int, error) {
	value := os.Getenv(name)
	if value == "" {
		return fallback, nil
	}
	parsed, err := strconv.Atoi(value)
	if err != nil || parsed <= 0 {
		return 0, fmt.Errorf("%s must be a positive integer", name)
	}
	return parsed, nil
}

func positiveInt64(name string, fallback int64) (int64, error) {
	value := os.Getenv(name)
	if value == "" {
		return fallback, nil
	}
	parsed, err := strconv.ParseInt(value, 10, 64)
	if err != nil || parsed <= 0 {
		return 0, fmt.Errorf("%s must be a positive integer", name)
	}
	return parsed, nil
}

func nonNegativeInt64(name string, fallback int64) (int64, error) {
	value := os.Getenv(name)
	if value == "" {
		return fallback, nil
	}
	parsed, err := strconv.ParseInt(value, 10, 64)
	if err != nil || parsed < 0 {
		return 0, fmt.Errorf("%s must be a non-negative integer", name)
	}
	return parsed, nil
}

// SubagentLimits returns the validated subagent call-tree limits for
// injection into the store/worker paths (no transaction-time env reads).
func (c Config) SubagentLimits() domain.SubagentLimits {
	return domain.SubagentLimits{
		MaxDepth:    c.SubagentMaxDepth,
		MaxFanout:   c.SubagentMaxFanout,
		MaxCalls:    c.SubagentMaxCalls,
		MaxDuration: c.SubagentMaxDuration,
		MaxTokens:   c.SubagentMaxTokens,
	}
}

// TenantQuotaLimits returns the validated global tenant-quota defaults for
// injection into the store (no transaction-time env reads).
func (c Config) TenantQuotaLimits() domain.TenantQuotaLimits {
	return domain.TenantQuotaLimits{
		MaxConcurrent: c.TenantQuotaMaxConcurrent,
		RPM:           c.TenantQuotaRPM,
		DailyTokens:   c.TenantQuotaDailyTokens,
	}
}

// APIMetricsDisabled reports whether the API listener must answer 404 for
// GET /metrics. Metrics are served on the API listener only when no dedicated
// metrics listener is configured; CONTROL_METRICS_ENABLED=false always
// disables metrics.
func (c Config) APIMetricsDisabled() bool {
	return !c.MetricsEnabled || c.MetricsListenAddr != ""
}

func hostname() string {
	name, err := os.Hostname()
	if err != nil || name == "" {
		return "dispatcher"
	}
	return name
}
