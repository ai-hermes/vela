package config

import (
	"encoding/base64"
	"testing"
	"time"
)

func envMap(m map[string]string) func(string) string {
	return func(k string) string { return m[k] }
}

func baseCfg(t *testing.T) map[string]string {
	t.Helper()
	key := make([]byte, 32)
	for i := range key {
		key[i] = byte(i + 1)
	}
	return map[string]string{
		"OBO_ISSUER":              "https://idp.ate-system.svc",
		"OBO_CONTROL_PLANE_URL":   "https://control-plane.vault.svc",
		"OBO_CONTROL_PLANE_TOKEN": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
		"OBO_ADMIN_TOKEN":         "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
		"OBO_SECRET_KEY":          base64.StdEncoding.EncodeToString(key),
	}
}

func TestLoadValidDefaults(t *testing.T) {
	cfg, err := load(envMap(baseCfg(t)))
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	if cfg.HTTPAddr != ":8080" {
		t.Errorf("HTTPAddr = %q", cfg.HTTPAddr)
	}
	if cfg.ExpectedAudience != "vela-obo" {
		t.Errorf("ExpectedAudience = %q", cfg.ExpectedAudience)
	}
	if len(cfg.AtespaceAllowlist) != 1 || cfg.AtespaceAllowlist[0] != "vela-runtime" {
		t.Errorf("AtespaceAllowlist = %v", cfg.AtespaceAllowlist)
	}
	if cfg.UpstreamTimeout != 5*time.Second || cfg.LookupCacheTTL != 60*time.Second {
		t.Errorf("timeouts = %v/%v", cfg.UpstreamTimeout, cfg.LookupCacheTTL)
	}
	if cfg.RateLimitPerSecond != 10 || cfg.RateLimitBurst != 10 {
		t.Errorf("rate = %v/%v", cfg.RateLimitPerSecond, cfg.RateLimitBurst)
	}
	if cfg.SecretKeyVersion != 1 {
		t.Errorf("SecretKeyVersion = %d", cfg.SecretKeyVersion)
	}
	if cfg.AutoMigrate != true {
		t.Errorf("AutoMigrate = %v", cfg.AutoMigrate)
	}
}

func TestLoadLoopbackControlPlaneAllowed(t *testing.T) {
	m := baseCfg(t)
	m["OBO_CONTROL_PLANE_URL"] = "http://127.0.0.1:8080"
	if _, err := load(envMap(m)); err != nil {
		t.Fatalf("loopback control plane rejected: %v", err)
	}
}

func TestLoadPreviousKeyVersionDefaulting(t *testing.T) {
	key := make([]byte, 32)
	m := baseCfg(t)
	m["OBO_SECRET_KEY_PREVIOUS"] = base64.StdEncoding.EncodeToString(key)
	cfg, err := load(envMap(m))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.SecretKeyVersion != 2 {
		t.Fatalf("SecretKeyVersion = %d, want 2 (defaulted when previous set)", cfg.SecretKeyVersion)
	}

	// Explicit version < 2 with a previous key is rejected.
	m["OBO_SECRET_KEY_VERSION"] = "1"
	if _, err := load(envMap(m)); err == nil {
		t.Fatal("version 1 with previous key accepted, want error")
	}
}

func TestLoadRejectsBadValues(t *testing.T) {
	cases := []struct {
		name   string
		mutate func(m map[string]string)
	}{
		{"http issuer", func(m map[string]string) { m["OBO_ISSUER"] = "http://idp.ate-system.svc" }},
		{"empty control plane", func(m map[string]string) { delete(m, "OBO_CONTROL_PLANE_URL") }},
		{"non-loopback http control plane", func(m map[string]string) { m["OBO_CONTROL_PLANE_URL"] = "http://cp.example.com" }},
		{"short control plane token", func(m map[string]string) { m["OBO_CONTROL_PLANE_TOKEN"] = "short" }},
		{"short admin token", func(m map[string]string) { m["OBO_ADMIN_TOKEN"] = "short" }},
		{"bad secret key", func(m map[string]string) { m["OBO_SECRET_KEY"] = "!!!" }},
		{"bad secret version", func(m map[string]string) { m["OBO_SECRET_KEY_VERSION"] = "0" }},
		{"timeout too high", func(m map[string]string) { m["OBO_UPSTREAM_TIMEOUT"] = "2h" }},
		{"lookup ttl too high", func(m map[string]string) { m["OBO_LOOKUP_CACHE_TTL"] = "1h" }},
		{"negative rate", func(m map[string]string) { m["OBO_RATE_LIMIT_PER_SECOND"] = "-1" }},
		{"zero burst", func(m map[string]string) { m["OBO_RATE_LIMIT_BURST"] = "0" }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			m := baseCfg(t)
			tc.mutate(m)
			if _, err := load(envMap(m)); err == nil {
				t.Fatalf("load(%s) = nil, want error", tc.name)
			}
		})
	}
}
