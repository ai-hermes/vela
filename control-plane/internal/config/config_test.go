package config

import (
	"strings"
	"testing"
	"time"
)

func loadDefaults(t *testing.T) Config {
	t.Helper()
	t.Setenv("CONTROL_MODE", "api")
	t.Setenv("CONTROL_ADMIN_TOKEN", strings.Repeat("a", 32))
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
