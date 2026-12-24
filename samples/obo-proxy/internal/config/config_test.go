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
		"OBO_DATABASE_URL":        "postgres://obo:secret@postgres:5432/obo?sslmode=require",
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
	if cfg.AllowMemoryStore {
		t.Errorf("AllowMemoryStore = true by default")
	}
	if cfg.TLSCertFile != "" || cfg.TLSKeyFile != "" {
		t.Errorf("TLS files unexpectedly set: %q/%q", cfg.TLSCertFile, cfg.TLSKeyFile)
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

func TestLoadMemoryStoreRequiresExplicitOptIn(t *testing.T) {
	m := baseCfg(t)
	delete(m, "OBO_DATABASE_URL")
	if _, err := load(envMap(m)); err == nil {
		t.Fatal("missing OBO_DATABASE_URL accepted without OBO_ALLOW_MEMORY_STORE")
	}
	m["OBO_ALLOW_MEMORY_STORE"] = "true"
	cfg, err := load(envMap(m))
	if err != nil {
		t.Fatalf("explicit memory mode rejected: %v", err)
	}
	if !cfg.AllowMemoryStore || cfg.DatabaseURL != "" {
		t.Fatalf("cfg = %+v", cfg)
	}
	// Memory mode may start without a key ring (provider writes fail closed).
	delete(m, "OBO_SECRET_KEY")
	if _, err := load(envMap(m)); err != nil {
		t.Fatalf("memory mode without secret key rejected: %v", err)
	}
}

func TestLoadDatabaseRequiresSecretKey(t *testing.T) {
	m := baseCfg(t)
	delete(m, "OBO_SECRET_KEY")
	if _, err := load(envMap(m)); err == nil {
		t.Fatal("database mode without OBO_SECRET_KEY accepted, want error")
	}
}

func TestLoadTLSFilesPairAndCAFiles(t *testing.T) {
	m := baseCfg(t)
	m["OBO_TLS_CERT_FILE"] = "/etc/obo-proxy/tls/tls.crt"
	if _, err := load(envMap(m)); err == nil {
		t.Fatal("cert without key accepted")
	}
	delete(m, "OBO_TLS_CERT_FILE")
	m["OBO_TLS_KEY_FILE"] = "/etc/obo-proxy/tls/tls.key"
	if _, err := load(envMap(m)); err == nil {
		t.Fatal("key without cert accepted")
	}
	m["OBO_TLS_CERT_FILE"] = "/etc/obo-proxy/tls/tls.crt"
	m["OBO_ISSUER_CA_FILE"] = "/etc/obo-proxy/ca/issuer-ca.crt"
	m["OBO_CONTROL_PLANE_CA_FILE"] = "/etc/obo-proxy/ca/control-plane-ca.crt"
	cfg, err := load(envMap(m))
	if err != nil {
		t.Fatalf("load TLS/CA config: %v", err)
	}
	if cfg.TLSCertFile != m["OBO_TLS_CERT_FILE"] || cfg.TLSKeyFile != m["OBO_TLS_KEY_FILE"] {
		t.Fatalf("TLS files = %q/%q", cfg.TLSCertFile, cfg.TLSKeyFile)
	}
	if cfg.IssuerCAFile != m["OBO_ISSUER_CA_FILE"] || cfg.ControlPlaneCAFile != m["OBO_CONTROL_PLANE_CA_FILE"] {
		t.Fatalf("CA files = %q/%q", cfg.IssuerCAFile, cfg.ControlPlaneCAFile)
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
