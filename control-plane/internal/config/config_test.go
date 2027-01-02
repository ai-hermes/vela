package config

import (
	"encoding/base64"
	"slices"
	"strings"
	"testing"
	"time"
)

func testPolicySecretKey(fill byte) string {
	raw := make([]byte, 32)
	for i := range raw {
		raw[i] = fill
	}
	return base64.StdEncoding.EncodeToString(raw)
}

func loadDefaults(t *testing.T) Config {
	t.Helper()
	t.Setenv("CONTROL_MODE", "api")
	t.Setenv("CONTROL_ADMIN_TOKEN", strings.Repeat("a", 32))
	t.Setenv("CONTROL_POLICY_SECRET_KEY", testPolicySecretKey(1))
	t.Setenv("CONTROL_ACTOR_PROFILES_FILE", "/tmp/profiles.json")
	cfg, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	return cfg
}

func TestDedicatedPhase2ConfigDefaults(t *testing.T) {
	cfg := loadDefaults(t)
	if cfg.IdleSuspendAfter != 10*time.Minute {
		t.Fatalf("IdleSuspendAfter = %v", cfg.IdleSuspendAfter)
	}
	if cfg.MaxAggregatesPerAgent != 20 {
		t.Fatalf("MaxAggregatesPerAgent = %d", cfg.MaxAggregatesPerAgent)
	}
	if cfg.FailedRetryMaxAttempts != 5 {
		t.Fatalf("FailedRetryMaxAttempts = %d", cfg.FailedRetryMaxAttempts)
	}
	if cfg.FailedRetryBase != 30*time.Second || cfg.FailedRetryMax != 10*time.Minute {
		t.Fatalf("retry = %v/%v", cfg.FailedRetryBase, cfg.FailedRetryMax)
	}
	if cfg.SuspendPrepareTimeout != 5*time.Second {
		t.Fatalf("SuspendPrepareTimeout = %v", cfg.SuspendPrepareTimeout)
	}
}

func TestConfigTemplateRecheckInterval(t *testing.T) {
	const key = "CONTROL_CONFIG_TEMPLATE_RECHECK_INTERVAL"
	t.Setenv(key, "")
	cfg := loadDefaults(t)
	if cfg.ConfigTemplateRecheckInterval != time.Minute {
		t.Fatalf("default recheck interval = %v, want 1m", cfg.ConfigTemplateRecheckInterval)
	}
	t.Setenv(key, "15s")
	cfg = loadDefaults(t)
	if cfg.ConfigTemplateRecheckInterval != 15*time.Second {
		t.Fatalf("configured recheck interval = %v, want 15s", cfg.ConfigTemplateRecheckInterval)
	}
	t.Setenv(key, "0s")
	if _, err := Load(); err == nil || !strings.Contains(err.Error(), key) {
		t.Fatalf("non-positive interval: %v", err)
	}
}

func TestSessionConfigDefaultsAndOverrides(t *testing.T) {
	cfg := loadDefaults(t)
	if cfg.SessionTTL != 12*time.Hour {
		t.Fatalf("SessionTTL = %v, want 12h", cfg.SessionTTL)
	}
	if cfg.SessionCookieSecure != "auto" {
		t.Fatalf("SessionCookieSecure = %q, want auto", cfg.SessionCookieSecure)
	}
	t.Setenv("CONTROL_SESSION_TTL", "2h")
	t.Setenv("CONTROL_SESSION_COOKIE_SECURE", "TRUE")
	cfg = loadDefaults(t)
	if cfg.SessionTTL != 2*time.Hour || cfg.SessionCookieSecure != "true" {
		t.Fatalf("session overrides = %v / %q", cfg.SessionTTL, cfg.SessionCookieSecure)
	}
	t.Setenv("CONTROL_SESSION_TTL", "0s")
	if _, err := Load(); err == nil {
		t.Fatal("non-positive session TTL accepted")
	}
	t.Setenv("CONTROL_SESSION_TTL", "12h")
	t.Setenv("CONTROL_SESSION_COOKIE_SECURE", "sometimes")
	if _, err := Load(); err == nil {
		t.Fatal("invalid cookie secure mode accepted")
	}
}

func TestDedicatedPhase2ConfigZeroDisables(t *testing.T) {
	t.Setenv("CONTROL_IDLE_SUSPEND_AFTER", "0")
	t.Setenv("CONTROL_DEDICATED_MAX_AGGREGATES_PER_AGENT", "0")
	t.Setenv("CONTROL_FAILED_RETRY_MAX_ATTEMPTS", "0")
	cfg := loadDefaults(t)
	if cfg.IdleSuspendAfter != 0 || cfg.MaxAggregatesPerAgent != 0 || cfg.FailedRetryMaxAttempts != 0 {
		t.Fatalf("zero config not honored: idle=%v max=%d retry=%d",
			cfg.IdleSuspendAfter, cfg.MaxAggregatesPerAgent, cfg.FailedRetryMaxAttempts)
	}
	t.Setenv("CONTROL_IDLE_SUSPEND_AFTER", "0s")
	cfg = loadDefaults(t)
	if cfg.IdleSuspendAfter != 0 {
		t.Fatalf("0s IdleSuspendAfter = %v", cfg.IdleSuspendAfter)
	}
}

func TestDedicatedPhase2ConfigOverridesAndValidation(t *testing.T) {
	t.Setenv("CONTROL_IDLE_SUSPEND_AFTER", "2m")
	t.Setenv("CONTROL_DEDICATED_MAX_AGGREGATES_PER_AGENT", "3")
	t.Setenv("CONTROL_FAILED_RETRY_MAX_ATTEMPTS", "7")
	t.Setenv("CONTROL_FAILED_RETRY_BASE", "5s")
	t.Setenv("CONTROL_FAILED_RETRY_MAX", "2s")
	t.Setenv("CONTROL_SUSPEND_PREPARE_TIMEOUT", "9s")
	cfg := loadDefaults(t)
	if cfg.IdleSuspendAfter != 2*time.Minute || cfg.MaxAggregatesPerAgent != 3 ||
		cfg.FailedRetryMaxAttempts != 7 || cfg.SuspendPrepareTimeout != 9*time.Second {
		t.Fatalf("override config = %+v", cfg)
	}
	if cfg.FailedRetryMax != 5*time.Second {
		t.Fatalf("FailedRetryMax = %v, want clamped to base", cfg.FailedRetryMax)
	}
	t.Setenv("CONTROL_IDLE_SUSPEND_AFTER", "-1s")
	if _, err := Load(); err == nil {
		t.Fatal("negative idle suspend duration accepted")
	}
	t.Setenv("CONTROL_IDLE_SUSPEND_AFTER", "0")
	t.Setenv("CONTROL_DEDICATED_MAX_AGGREGATES_PER_AGENT", "-1")
	if _, err := Load(); err == nil {
		t.Fatal("negative aggregate quota accepted")
	}
}

func TestAggregateDeleteAfterConfig(t *testing.T) {
	cfg := loadDefaults(t)
	if cfg.AggregateDeleteAfter != 0 {
		t.Fatalf("AggregateDeleteAfter default = %v, want 0 (disabled)", cfg.AggregateDeleteAfter)
	}
	t.Setenv("CONTROL_AGGREGATE_DELETE_AFTER", "1h")
	cfg = loadDefaults(t)
	if cfg.AggregateDeleteAfter != time.Hour {
		t.Fatalf("AggregateDeleteAfter override = %v, want 1h", cfg.AggregateDeleteAfter)
	}
	t.Setenv("CONTROL_AGGREGATE_DELETE_AFTER", "0s")
	cfg = loadDefaults(t)
	if cfg.AggregateDeleteAfter != 0 {
		t.Fatalf("AggregateDeleteAfter 0s = %v, want 0", cfg.AggregateDeleteAfter)
	}
	t.Setenv("CONTROL_AGGREGATE_DELETE_AFTER", "-1s")
	if _, err := Load(); err == nil {
		t.Fatal("negative aggregate delete duration accepted")
	}
}

func TestRateLimitConfigDefaultsOverridesAndValidation(t *testing.T) {
	cfg := loadDefaults(t)
	if cfg.RateLimitRPS != 0 || cfg.RateLimitBurst != 0 {
		t.Fatalf("rate limit defaults = %d/%d, want 0/0", cfg.RateLimitRPS, cfg.RateLimitBurst)
	}
	t.Setenv("CONTROL_RATE_LIMIT_RPS", "50")
	t.Setenv("CONTROL_RATE_LIMIT_BURST", "100")
	cfg = loadDefaults(t)
	if cfg.RateLimitRPS != 50 || cfg.RateLimitBurst != 100 {
		t.Fatalf("rate limit overrides = %d/%d", cfg.RateLimitRPS, cfg.RateLimitBurst)
	}
	t.Setenv("CONTROL_RATE_LIMIT_RPS", "10")
	t.Setenv("CONTROL_RATE_LIMIT_BURST", "0")
	cfg = loadDefaults(t)
	if cfg.RateLimitBurst != 20 {
		t.Fatalf("default burst = %d, want max(1, rps*2)=20", cfg.RateLimitBurst)
	}
	t.Setenv("CONTROL_RATE_LIMIT_RPS", "0")
	t.Setenv("CONTROL_RATE_LIMIT_BURST", "5")
	cfg = loadDefaults(t)
	if cfg.RateLimitRPS != 0 {
		t.Fatalf("rps 0 should disable limiting")
	}
	for _, invalid := range []string{"-1", "abc", "1.5"} {
		t.Setenv("CONTROL_RATE_LIMIT_RPS", invalid)
		t.Setenv("CONTROL_RATE_LIMIT_BURST", "10")
		if _, err := Load(); err == nil {
			t.Fatalf("invalid RPS %q accepted", invalid)
		}
	}
	t.Setenv("CONTROL_RATE_LIMIT_RPS", "10")
	for _, invalid := range []string{"-1", "abc"} {
		t.Setenv("CONTROL_RATE_LIMIT_BURST", invalid)
		if _, err := Load(); err == nil {
			t.Fatalf("invalid BURST %q accepted", invalid)
		}
	}
}

func TestAuthRateLimitConfigDefaultsOverridesAndValidation(t *testing.T) {
	cfg := loadDefaults(t)
	if cfg.AuthRateLimitRPS != 5 || cfg.AuthRateLimitBurst != 10 {
		t.Fatalf("auth rate limit defaults = %d/%d, want 5/10", cfg.AuthRateLimitRPS, cfg.AuthRateLimitBurst)
	}
	t.Setenv("CONTROL_AUTH_RATE_LIMIT_RPS", "20")
	t.Setenv("CONTROL_AUTH_RATE_LIMIT_BURST", "30")
	cfg = loadDefaults(t)
	if cfg.AuthRateLimitRPS != 20 || cfg.AuthRateLimitBurst != 30 {
		t.Fatalf("auth rate limit overrides = %d/%d", cfg.AuthRateLimitRPS, cfg.AuthRateLimitBurst)
	}
	t.Setenv("CONTROL_AUTH_RATE_LIMIT_RPS", "4")
	t.Setenv("CONTROL_AUTH_RATE_LIMIT_BURST", "0")
	cfg = loadDefaults(t)
	if cfg.AuthRateLimitBurst != 8 {
		t.Fatalf("auth default burst = %d, want max(1, rps*2)=8", cfg.AuthRateLimitBurst)
	}
	t.Setenv("CONTROL_AUTH_RATE_LIMIT_RPS", "0")
	t.Setenv("CONTROL_AUTH_RATE_LIMIT_BURST", "10")
	cfg = loadDefaults(t)
	if cfg.AuthRateLimitRPS != 0 {
		t.Fatal("auth rps 0 should disable limiting")
	}
	for _, invalid := range []string{"-1", "abc", "1.5"} {
		t.Setenv("CONTROL_AUTH_RATE_LIMIT_RPS", invalid)
		t.Setenv("CONTROL_AUTH_RATE_LIMIT_BURST", "10")
		if _, err := Load(); err == nil {
			t.Fatalf("invalid auth RPS %q accepted", invalid)
		}
	}
	t.Setenv("CONTROL_AUTH_RATE_LIMIT_RPS", "5")
	for _, invalid := range []string{"-1", "abc"} {
		t.Setenv("CONTROL_AUTH_RATE_LIMIT_BURST", invalid)
		if _, err := Load(); err == nil {
			t.Fatalf("invalid auth BURST %q accepted", invalid)
		}
	}
}

func TestAuthSessionRateLimitConfigDefaultsOverridesAndValidation(t *testing.T) {
	cfg := loadDefaults(t)
	if cfg.AuthSessionRateLimitRPS != 50 || cfg.AuthSessionRateLimitBurst != 100 {
		t.Fatalf("auth session rate limit defaults = %d/%d, want 50/100", cfg.AuthSessionRateLimitRPS, cfg.AuthSessionRateLimitBurst)
	}
	t.Setenv("CONTROL_AUTH_SESSION_RATE_LIMIT_RPS", "20")
	t.Setenv("CONTROL_AUTH_SESSION_RATE_LIMIT_BURST", "30")
	cfg = loadDefaults(t)
	if cfg.AuthSessionRateLimitRPS != 20 || cfg.AuthSessionRateLimitBurst != 30 {
		t.Fatalf("auth session rate limit overrides = %d/%d", cfg.AuthSessionRateLimitRPS, cfg.AuthSessionRateLimitBurst)
	}
	t.Setenv("CONTROL_AUTH_SESSION_RATE_LIMIT_RPS", "4")
	t.Setenv("CONTROL_AUTH_SESSION_RATE_LIMIT_BURST", "0")
	cfg = loadDefaults(t)
	if cfg.AuthSessionRateLimitBurst != 8 {
		t.Fatalf("auth session default burst = %d, want max(1, rps*2)=8", cfg.AuthSessionRateLimitBurst)
	}
	t.Setenv("CONTROL_AUTH_SESSION_RATE_LIMIT_RPS", "0")
	t.Setenv("CONTROL_AUTH_SESSION_RATE_LIMIT_BURST", "10")
	cfg = loadDefaults(t)
	if cfg.AuthSessionRateLimitRPS != 0 {
		t.Fatal("auth session rps 0 should disable limiting")
	}
	t.Setenv("CONTROL_AUTH_SESSION_RATE_LIMIT_RPS", "5")
	for _, invalid := range []string{"-1", "abc", "1.5"} {
		t.Setenv("CONTROL_AUTH_SESSION_RATE_LIMIT_RPS", invalid)
		t.Setenv("CONTROL_AUTH_SESSION_RATE_LIMIT_BURST", "10")
		if _, err := Load(); err == nil {
			t.Fatalf("invalid auth session RPS %q accepted", invalid)
		}
	}
	t.Setenv("CONTROL_AUTH_SESSION_RATE_LIMIT_RPS", "5")
	for _, invalid := range []string{"-1", "abc"} {
		t.Setenv("CONTROL_AUTH_SESSION_RATE_LIMIT_BURST", invalid)
		if _, err := Load(); err == nil {
			t.Fatalf("invalid auth session BURST %q accepted", invalid)
		}
	}
}

func TestTrustedProxiesConfig(t *testing.T) {
	cfg := loadDefaults(t)
	if cfg.TrustedProxies != nil {
		t.Fatalf("TrustedProxies default = %#v, want nil", cfg.TrustedProxies)
	}
	t.Setenv("CONTROL_TRUSTED_PROXIES", "10.0.0.0/8, 203.0.113.10 ,2001:db8::/32")
	cfg = loadDefaults(t)
	if len(cfg.TrustedProxies) != 3 || cfg.TrustedProxies[0] != "10.0.0.0/8" ||
		cfg.TrustedProxies[1] != "203.0.113.10" || cfg.TrustedProxies[2] != "2001:db8::/32" {
		t.Fatalf("TrustedProxies = %#v", cfg.TrustedProxies)
	}
	t.Setenv("CONTROL_TRUSTED_PROXIES", "10.0.0.1")
	cfg = loadDefaults(t)
	if len(cfg.TrustedProxies) != 1 || cfg.TrustedProxies[0] != "10.0.0.1" {
		t.Fatalf("single trusted proxy = %#v", cfg.TrustedProxies)
	}
	// Whitespace or all-empty entries mean no proxy is trusted.
	t.Setenv("CONTROL_TRUSTED_PROXIES", "  ,  ")
	cfg = loadDefaults(t)
	if cfg.TrustedProxies != nil {
		t.Fatalf("empty TrustedProxies = %#v, want nil", cfg.TrustedProxies)
	}
	for _, invalid := range []string{"not-an-ip", "10.0.0.0/33", "10.0.0.0/nope", "1.2.3.4, bad"} {
		t.Setenv("CONTROL_TRUSTED_PROXIES", invalid)
		if _, err := Load(); err == nil {
			t.Fatalf("invalid CONTROL_TRUSTED_PROXIES %q accepted", invalid)
		}
	}
}

func TestActorResponseMaxBytesConfig(t *testing.T) {
	cfg := loadDefaults(t)
	if cfg.ActorResponseMaxBytes != 8<<20 {
		t.Fatalf("ActorResponseMaxBytes default = %d, want 8MiB", cfg.ActorResponseMaxBytes)
	}
	t.Setenv("CONTROL_ACTOR_RESPONSE_MAX_BYTES", "1048576")
	cfg = loadDefaults(t)
	if cfg.ActorResponseMaxBytes != 1<<20 {
		t.Fatalf("ActorResponseMaxBytes override = %d", cfg.ActorResponseMaxBytes)
	}
	for _, invalid := range []string{"0", "-1", "abc"} {
		t.Setenv("CONTROL_ACTOR_RESPONSE_MAX_BYTES", invalid)
		if _, err := Load(); err == nil {
			t.Fatalf("invalid CONTROL_ACTOR_RESPONSE_MAX_BYTES %q accepted", invalid)
		}
	}
}

func TestDatabaseMaxConnsConfig(t *testing.T) {
	cfg := loadDefaults(t)
	if cfg.DatabaseMaxConns != 16 {
		t.Fatalf("DatabaseMaxConns default = %d, want 16", cfg.DatabaseMaxConns)
	}
	t.Setenv("CONTROL_DB_MAX_CONNS", "32")
	cfg = loadDefaults(t)
	if cfg.DatabaseMaxConns != 32 {
		t.Fatalf("DatabaseMaxConns override = %d", cfg.DatabaseMaxConns)
	}
	for _, invalid := range []string{"0", "-1", "abc"} {
		t.Setenv("CONTROL_DB_MAX_CONNS", invalid)
		if _, err := Load(); err == nil {
			t.Fatalf("invalid CONTROL_DB_MAX_CONNS %q accepted", invalid)
		}
	}
}

func TestWaitWorkerConfigDefaultsAndOverrides(t *testing.T) {
	cfg := loadDefaults(t)
	if cfg.WaitDeliveryInterval != time.Second || cfg.WaitDeliveryBatch != 20 ||
		cfg.WaitDeliveryLease != 30*time.Second || cfg.WaitDeliveryMaxAttempts != 5 ||
		cfg.WaitDeliveryRetryBase != 2*time.Second || cfg.WaitDeliveryRetryMax != time.Minute ||
		cfg.WaitTimeoutInterval != time.Second || cfg.WaitTimeoutBatch != 50 ||
		cfg.CancelInterval != time.Second || cfg.CancelBatch != 20 ||
		cfg.CancelLease != 30*time.Second || cfg.CancelMaxAttempts != 5 ||
		cfg.CancelRetryBase != 5*time.Second || cfg.CancelRetryMax != time.Minute {
		t.Fatalf("wait worker defaults = %+v", cfg)
	}
	t.Setenv("CONTROL_WAIT_DELIVERY_INTERVAL", "50ms")
	t.Setenv("CONTROL_WAIT_DELIVERY_BATCH", "3")
	t.Setenv("CONTROL_WAIT_DELIVERY_LEASE", "5s")
	t.Setenv("CONTROL_WAIT_DELIVERY_MAX_ATTEMPTS", "7")
	t.Setenv("CONTROL_WAIT_DELIVERY_RETRY_BASE", "9s")
	t.Setenv("CONTROL_WAIT_DELIVERY_RETRY_MAX", "2s")
	t.Setenv("CONTROL_WAIT_TIMEOUT_INTERVAL", "20ms")
	t.Setenv("CONTROL_WAIT_TIMEOUT_BATCH", "4")
	t.Setenv("CONTROL_CANCEL_INTERVAL", "30ms")
	t.Setenv("CONTROL_CANCEL_BATCH", "6")
	t.Setenv("CONTROL_CANCEL_LEASE", "7s")
	t.Setenv("CONTROL_CANCEL_MAX_ATTEMPTS", "2")
	t.Setenv("CONTROL_CANCEL_RETRY_BASE", "11s")
	t.Setenv("CONTROL_CANCEL_RETRY_MAX", "1s")
	cfg = loadDefaults(t)
	if cfg.WaitDeliveryInterval != 50*time.Millisecond || cfg.WaitDeliveryBatch != 3 ||
		cfg.WaitDeliveryLease != 5*time.Second || cfg.WaitDeliveryMaxAttempts != 7 ||
		cfg.WaitTimeoutInterval != 20*time.Millisecond || cfg.WaitTimeoutBatch != 4 ||
		cfg.CancelInterval != 30*time.Millisecond || cfg.CancelBatch != 6 ||
		cfg.CancelLease != 7*time.Second || cfg.CancelMaxAttempts != 2 {
		t.Fatalf("wait worker overrides = %+v", cfg)
	}
	if cfg.WaitDeliveryRetryMax != 9*time.Second || cfg.CancelRetryMax != 11*time.Second {
		t.Fatalf("retry max clamp = %v / %v", cfg.WaitDeliveryRetryMax, cfg.CancelRetryMax)
	}
	for _, invalid := range []string{"0", "-1", "abc"} {
		t.Setenv("CONTROL_WAIT_DELIVERY_BATCH", invalid)
		if _, err := Load(); err == nil {
			t.Fatalf("invalid wait delivery batch %q accepted", invalid)
		}
	}
	t.Setenv("CONTROL_WAIT_DELIVERY_BATCH", "20")
	t.Setenv("CONTROL_CANCEL_MAX_ATTEMPTS", "0")
	if _, err := Load(); err == nil {
		t.Fatal("zero cancel max attempts accepted")
	}
}

func TestEmergencyStopConfigDefaultsOverridesAndValidation(t *testing.T) {
	cfg := loadDefaults(t)
	if cfg.EmergencyStopGrace != 30*time.Second ||
		cfg.EmergencyStopMaxFailures != 5 ||
		cfg.EmergencyStopFailureTimeout != 10*time.Minute {
		t.Fatalf("emergency stop defaults = grace %v, failures %d, timeout %v",
			cfg.EmergencyStopGrace, cfg.EmergencyStopMaxFailures, cfg.EmergencyStopFailureTimeout)
	}

	t.Setenv("CONTROL_EMERGENCY_STOP_MAX_FAILURES", "7")
	t.Setenv("CONTROL_EMERGENCY_STOP_FAILURE_TIMEOUT", "3m")
	cfg = loadDefaults(t)
	if cfg.EmergencyStopMaxFailures != 7 || cfg.EmergencyStopFailureTimeout != 3*time.Minute {
		t.Fatalf("emergency stop overrides = failures %d, timeout %v",
			cfg.EmergencyStopMaxFailures, cfg.EmergencyStopFailureTimeout)
	}

	for _, invalid := range []struct {
		name  string
		value string
	}{
		{"CONTROL_EMERGENCY_STOP_MAX_FAILURES", "0"},
		{"CONTROL_EMERGENCY_STOP_MAX_FAILURES", "-1"},
		{"CONTROL_EMERGENCY_STOP_MAX_FAILURES", "many"},
		{"CONTROL_EMERGENCY_STOP_FAILURE_TIMEOUT", "0s"},
		{"CONTROL_EMERGENCY_STOP_FAILURE_TIMEOUT", "-1s"},
		{"CONTROL_EMERGENCY_STOP_FAILURE_TIMEOUT", "soon"},
	} {
		t.Run(invalid.name+"="+invalid.value, func(t *testing.T) {
			t.Setenv("CONTROL_MODE", "api")
			t.Setenv("CONTROL_EMERGENCY_STOP_MAX_FAILURES", "5")
			t.Setenv("CONTROL_EMERGENCY_STOP_FAILURE_TIMEOUT", "10m")
			t.Setenv(invalid.name, invalid.value)
			if _, err := Load(); err == nil {
				t.Fatalf("invalid %s=%q accepted in api mode", invalid.name, invalid.value)
			}
		})
	}
}

func TestSkillRegistryAllowlistAndCredentialsConfig(t *testing.T) {
	t.Setenv("CONTROL_SKILL_REGISTRY_ALLOWLIST", "registry.example.com, http://127.0.0.1:5000 ,")
	t.Setenv("CONTROL_SKILL_CREDENTIALS_FILE", "/tmp/credentials.json")
	t.Setenv("CONTROL_SKILL_CREDENTIALS", `{"reg":{"token":"secret"}}`)
	cfg := loadDefaults(t)
	if len(cfg.SkillRegistryAllowlist) != 2 ||
		cfg.SkillRegistryAllowlist[0] != "registry.example.com" ||
		cfg.SkillRegistryAllowlist[1] != "http://127.0.0.1:5000" {
		t.Fatalf("allowlist = %#v", cfg.SkillRegistryAllowlist)
	}
	if cfg.SkillCredentialsFile != "/tmp/credentials.json" || cfg.SkillCredentials == "" {
		t.Fatalf("credentials config = %q / %q", cfg.SkillCredentialsFile, cfg.SkillCredentials)
	}
}

func TestPolicySecretKeyAndAllowlistConfig(t *testing.T) {
	t.Setenv("CONTROL_MODE", "api")
	t.Setenv("CONTROL_ADMIN_TOKEN", strings.Repeat("a", 32))
	t.Setenv("CONTROL_ACTOR_PROFILES_FILE", "/tmp/profiles.json")
	t.Setenv("CONTROL_POLICY_SECRET_KEY", "")
	cfg, err := Load()
	if err != nil {
		t.Fatalf("unconfigured policy key must not block startup: %v", err)
	}
	if cfg.PolicySecretKeyVersion != 0 {
		t.Fatalf("unconfigured policy key version = %d, want 0", cfg.PolicySecretKeyVersion)
	}
	// Previous/version without the current key is invalid configuration.
	t.Setenv("CONTROL_POLICY_SECRET_KEY_PREVIOUS", testPolicySecretKey(1))
	if _, err := Load(); err == nil {
		t.Fatal("previous key without current key accepted")
	}
	t.Setenv("CONTROL_POLICY_SECRET_KEY_PREVIOUS", "")
	t.Setenv("CONTROL_POLICY_SECRET_KEY_VERSION", "2")
	if _, err := Load(); err == nil {
		t.Fatal("key version without current key accepted")
	}
	t.Setenv("CONTROL_POLICY_SECRET_KEY_VERSION", "")
	for _, invalid := range []string{"short", strings.Repeat("z", 64), base64.StdEncoding.EncodeToString(make([]byte, 31))} {
		t.Setenv("CONTROL_POLICY_SECRET_KEY", invalid)
		if _, err := Load(); err == nil {
			t.Fatalf("invalid CONTROL_POLICY_SECRET_KEY %q accepted", invalid)
		}
	}
	// Hex 32-byte key and previous rotation key.
	t.Setenv("CONTROL_POLICY_SECRET_KEY", strings.Repeat("ab", 32))
	t.Setenv("CONTROL_POLICY_SECRET_KEY_PREVIOUS", testPolicySecretKey(1))
	t.Setenv("CONTROL_POLICY_ALLOWLIST", "internal.example.com, 10.0.0.5:8443")
	cfg, err = Load()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.PolicySecretKeyVersion != 2 {
		t.Fatalf("default rotation version = %d, want 2", cfg.PolicySecretKeyVersion)
	}
	if len(cfg.PolicyAllowlist) != 2 || cfg.PolicyAllowlist[0] != "internal.example.com" || cfg.PolicyAllowlist[1] != "10.0.0.5:8443" {
		t.Fatalf("allowlist = %#v", cfg.PolicyAllowlist)
	}
	t.Setenv("CONTROL_POLICY_SECRET_KEY_VERSION", "3")
	cfg, err = Load()
	if err != nil || cfg.PolicySecretKeyVersion != 3 {
		t.Fatalf("explicit version cfg=%+v err=%v", cfg, err)
	}
	t.Setenv("CONTROL_POLICY_SECRET_KEY_VERSION", "1")
	if _, err := Load(); err == nil {
		t.Fatal("previous key with version 1 accepted")
	}
	t.Setenv("CONTROL_POLICY_SECRET_KEY_VERSION", "nope")
	if _, err := Load(); err == nil {
		t.Fatal("invalid version accepted")
	}
	// migrate mode does not require the API encryption key.
	t.Setenv("CONTROL_MODE", "migrate")
	t.Setenv("CONTROL_POLICY_SECRET_KEY", "")
	t.Setenv("CONTROL_POLICY_SECRET_KEY_PREVIOUS", "")
	t.Setenv("CONTROL_POLICY_SECRET_KEY_VERSION", "")
	t.Setenv("CONTROL_DATABASE_URL", "postgresql://u:p@localhost/vela?sslmode=disable")
	t.Setenv("CONTROL_ALLOW_INSECURE_PG", "1")
	if _, err := Load(); err != nil {
		t.Fatalf("migrate mode should not require policy key: %v", err)
	}
}

func TestSubagentConfigDefaultsOverridesAndValidation(t *testing.T) {
	for _, name := range []string{
		"CONTROL_SUBAGENT_MAX_DEPTH", "CONTROL_SUBAGENT_MAX_FANOUT",
		"CONTROL_SUBAGENT_MAX_CALLS", "CONTROL_SUBAGENT_MAX_DURATION",
		"CONTROL_SUBAGENT_MAX_TOKENS",
	} {
		t.Setenv(name, "")
	}
	cfg := loadDefaults(t)
	if cfg.SubagentMaxDepth != 5 || cfg.SubagentMaxFanout != 8 ||
		cfg.SubagentMaxCalls != 32 || cfg.SubagentMaxDuration != time.Hour ||
		cfg.SubagentMaxTokens != 1_000_000 {
		t.Fatalf("subagent defaults = %d/%d/%d/%v/%d",
			cfg.SubagentMaxDepth, cfg.SubagentMaxFanout, cfg.SubagentMaxCalls,
			cfg.SubagentMaxDuration, cfg.SubagentMaxTokens)
	}
	if limits := cfg.SubagentLimits(); limits.MaxDepth != 5 || limits.MaxTokens != 1_000_000 {
		t.Fatalf("SubagentLimits = %+v", limits)
	}
	t.Setenv("CONTROL_SUBAGENT_MAX_DEPTH", "2")
	t.Setenv("CONTROL_SUBAGENT_MAX_FANOUT", "3")
	t.Setenv("CONTROL_SUBAGENT_MAX_CALLS", "7")
	t.Setenv("CONTROL_SUBAGENT_MAX_DURATION", "30s")
	t.Setenv("CONTROL_SUBAGENT_MAX_TOKENS", "12345")
	cfg = loadDefaults(t)
	if cfg.SubagentMaxDepth != 2 || cfg.SubagentMaxFanout != 3 ||
		cfg.SubagentMaxCalls != 7 || cfg.SubagentMaxDuration != 30*time.Second ||
		cfg.SubagentMaxTokens != 12345 {
		t.Fatalf("subagent overrides = %d/%d/%d/%v/%d",
			cfg.SubagentMaxDepth, cfg.SubagentMaxFanout, cfg.SubagentMaxCalls,
			cfg.SubagentMaxDuration, cfg.SubagentMaxTokens)
	}
	for _, env := range []struct {
		name  string
		value string
	}{
		{"CONTROL_SUBAGENT_MAX_DEPTH", "0"},
		{"CONTROL_SUBAGENT_MAX_FANOUT", "-1"},
		{"CONTROL_SUBAGENT_MAX_CALLS", "x"},
		{"CONTROL_SUBAGENT_MAX_DURATION", "0s"},
		{"CONTROL_SUBAGENT_MAX_TOKENS", "0"},
		{"CONTROL_SUBAGENT_MAX_TOKENS", "-1"},
		{"CONTROL_SUBAGENT_MAX_TOKENS", "abc"},
	} {
		t.Run(env.name+"="+env.value, func(t *testing.T) {
			t.Setenv("CONTROL_SUBAGENT_MAX_DEPTH", "2")
			t.Setenv("CONTROL_SUBAGENT_MAX_FANOUT", "3")
			t.Setenv("CONTROL_SUBAGENT_MAX_CALLS", "7")
			t.Setenv("CONTROL_SUBAGENT_MAX_DURATION", "30s")
			t.Setenv("CONTROL_SUBAGENT_MAX_TOKENS", "12345")
			t.Setenv(env.name, env.value)
			if _, err := Load(); err == nil {
				t.Fatalf("invalid %s=%q accepted", env.name, env.value)
			}
		})
	}
}

func TestTenantQuotaConfigDefaultsOverridesAndValidation(t *testing.T) {
	for _, name := range []string{
		"CONTROL_TENANT_QUOTA_MAX_CONCURRENT", "CONTROL_TENANT_QUOTA_RPM",
		"CONTROL_TENANT_QUOTA_DAILY_TOKENS",
	} {
		t.Setenv(name, "")
	}
	cfg := loadDefaults(t)
	if cfg.TenantQuotaMaxConcurrent != 16 || cfg.TenantQuotaRPM != 60 ||
		cfg.TenantQuotaDailyTokens != 10_000_000 {
		t.Fatalf("tenant quota defaults = %d/%d/%d",
			cfg.TenantQuotaMaxConcurrent, cfg.TenantQuotaRPM, cfg.TenantQuotaDailyTokens)
	}
	if limits := cfg.TenantQuotaLimits(); limits.MaxConcurrent != 16 || limits.RPM != 60 || limits.DailyTokens != 10_000_000 {
		t.Fatalf("TenantQuotaLimits = %+v", limits)
	}
	t.Setenv("CONTROL_TENANT_QUOTA_MAX_CONCURRENT", "0")
	t.Setenv("CONTROL_TENANT_QUOTA_RPM", "7")
	t.Setenv("CONTROL_TENANT_QUOTA_DAILY_TOKENS", "123456789")
	cfg = loadDefaults(t)
	if cfg.TenantQuotaMaxConcurrent != 0 || cfg.TenantQuotaRPM != 7 ||
		cfg.TenantQuotaDailyTokens != 123456789 {
		t.Fatalf("tenant quota overrides = %d/%d/%d",
			cfg.TenantQuotaMaxConcurrent, cfg.TenantQuotaRPM, cfg.TenantQuotaDailyTokens)
	}
	for _, invalid := range []struct {
		name  string
		value string
	}{
		{"CONTROL_TENANT_QUOTA_MAX_CONCURRENT", "-1"},
		{"CONTROL_TENANT_QUOTA_MAX_CONCURRENT", "1.5"},
		{"CONTROL_TENANT_QUOTA_MAX_CONCURRENT", "x"},
		{"CONTROL_TENANT_QUOTA_RPM", "-1"},
		{"CONTROL_TENANT_QUOTA_RPM", "x"},
		{"CONTROL_TENANT_QUOTA_DAILY_TOKENS", "-1"},
		{"CONTROL_TENANT_QUOTA_DAILY_TOKENS", "x"},
	} {
		t.Setenv(invalid.name, invalid.value)
		if _, err := Load(); err == nil {
			t.Fatalf("%s=%q accepted", invalid.name, invalid.value)
		}
		t.Setenv(invalid.name, "")
	}
}

func TestCallbackConfigAllowlist(t *testing.T) {
	t.Setenv("CONTROL_CALLBACK_ALLOWLIST", "")
	cfg := loadDefaults(t)
	if cfg.CallbackAllowlist != nil {
		t.Fatalf("callback defaults = %#v", cfg.CallbackAllowlist)
	}
	t.Setenv("CONTROL_CALLBACK_ALLOWLIST", "internal.example.com, 10.0.0.5:8443")
	cfg = loadDefaults(t)
	if len(cfg.CallbackAllowlist) != 2 || cfg.CallbackAllowlist[0] != "internal.example.com" ||
		cfg.CallbackAllowlist[1] != "10.0.0.5:8443" {
		t.Fatalf("callback overrides = %#v", cfg.CallbackAllowlist)
	}
}

func TestCallbackPerEndpointConcurrencyConfig(t *testing.T) {
	t.Setenv("CONTROL_CALLBACK_PER_ENDPOINT_CONCURRENCY", "")
	cfg := loadDefaults(t)
	if cfg.CallbackPerEndpointConcurrency != 4 {
		t.Fatalf("callback concurrency default = %d, want 4", cfg.CallbackPerEndpointConcurrency)
	}
	t.Setenv("CONTROL_CALLBACK_PER_ENDPOINT_CONCURRENCY", "7")
	cfg = loadDefaults(t)
	if cfg.CallbackPerEndpointConcurrency != 7 {
		t.Fatalf("callback concurrency override = %d, want 7", cfg.CallbackPerEndpointConcurrency)
	}
	for _, invalid := range []string{"0", "-1", "abc"} {
		t.Setenv("CONTROL_CALLBACK_PER_ENDPOINT_CONCURRENCY", invalid)
		if _, err := Load(); err == nil {
			t.Fatalf("invalid CONTROL_CALLBACK_PER_ENDPOINT_CONCURRENCY=%q accepted", invalid)
		}
	}
}

func TestConfigBundleSkillLicenseConfig(t *testing.T) {
	cfg := loadDefaults(t)
	if cfg.ConfigBundleSkillLicenseEnforcementEnabled || len(cfg.ConfigBundleTrustedSkillRepositories) != 0 {
		t.Fatalf("license policy defaults = %t/%v, want disabled/empty", cfg.ConfigBundleSkillLicenseEnforcementEnabled, cfg.ConfigBundleTrustedSkillRepositories)
	}
	t.Setenv("CONTROL_CONFIG_BUNDLE_SKILL_LICENSE_ENFORCEMENT_ENABLED", "true")
	t.Setenv("CONTROL_CONFIG_BUNDLE_TRUSTED_SKILL_REPOSITORIES", "registry.test/skills/a, registry.test/skills/b")
	cfg = loadDefaults(t)
	if !cfg.ConfigBundleSkillLicenseEnforcementEnabled ||
		!slices.Equal(cfg.ConfigBundleTrustedSkillRepositories, []string{"registry.test/skills/a", "registry.test/skills/b"}) {
		t.Fatalf("license overrides = %t/%v", cfg.ConfigBundleSkillLicenseEnforcementEnabled, cfg.ConfigBundleTrustedSkillRepositories)
	}
	t.Setenv("CONTROL_CONFIG_BUNDLE_SKILL_LICENSE_ENFORCEMENT_ENABLED", "maybe")
	if _, err := Load(); err == nil || !strings.Contains(err.Error(), "CONTROL_CONFIG_BUNDLE_SKILL_LICENSE_ENFORCEMENT_ENABLED") {
		t.Fatalf("invalid license switch error = %v", err)
	}
}
