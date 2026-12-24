package config

import (
	"strings"
	"testing"
	"time"
)

const (
	testCPToken    = "control-plane-admin-token-012345678901234567890123"
	testAdminToken = "sample-admin-token-0123456789012345678901234567"
	testVelaToken  = "vela-control-plane-admin-token-0123456789012345678"
)

func setValidEnv(t *testing.T) {
	t.Helper()
	vals := map[string]string{
		"MEMORY_LISTEN_ADDR":               ":8080",
		"MEMORY_OIDC_ISSUER":               "https://idp.ate-system.svc",
		"MEMORY_OIDC_AUDIENCE":             "vela-memory",
		"MEMORY_ALLOWED_ATESPACES":         "vela-runtime",
		"MEMORY_CONTROL_PLANE_URL":         "http://control-plane:8080",
		"MEMORY_CONTROL_PLANE_ADMIN_TOKEN": testCPToken,
		"MEMORY_ADMIN_TOKEN":               testAdminToken,
		"MEMORY_STORE_DRIVER":              "memory",
		"MEMORY_DATABASE_URL":              "",
		"MEMORY_PG_AUTO_MIGRATE":           "true",
		"MEMORY_BINDING_CACHE_TTL":         "30s",
		"MEMORY_JWKS_REFRESH_INTERVAL":     "5m",
		"MEMORY_JWKS_MIN_REFRESH_INTERVAL": "5s",
		"MEMORY_CONTROL_PLANE_TIMEOUT":     "5s",
		"MEMORY_MAX_BODY_BYTES":            "1048576",
		"MEMORY_QUOTA_MAX_ENTRIES":         "10000",
		"MEMORY_QUOTA_MAX_BYTES":           "67108864",
		"MEMORY_RATE_LIMIT_RPS":            "50",
		"MEMORY_RATE_LIMIT_BURST":          "100",
		"MEMORY_SWEEP_INTERVAL":            "5m",
		"MEMORY_LOG_LEVEL":                 "info",
		"CONTROL_ADMIN_TOKEN":              testVelaToken,
	}
	for k, v := range vals {
		t.Setenv(k, v)
	}
}

func TestLoadValidDefaults(t *testing.T) {
	setValidEnv(t)
	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.ListenAddr != ":8080" || cfg.OIDCAudience != "vela-memory" || cfg.StoreDriver != DriverMemory {
		t.Fatalf("unexpected config: %+v", cfg)
	}
	if len(cfg.AllowedAtespaces) != 1 || cfg.AllowedAtespaces[0] != "vela-runtime" {
		t.Fatalf("unexpected atespaces: %v", cfg.AllowedAtespaces)
	}
	if cfg.BindingCacheTTL != 30*time.Second || cfg.ControlPlaneTimeout != 5*time.Second {
		t.Fatalf("unexpected timeouts: %+v", cfg)
	}
	if cfg.QuotaMaxEntries != 10000 || cfg.QuotaMaxBytes != 64<<20 {
		t.Fatalf("unexpected quotas: %+v", cfg)
	}
	if cfg.RateLimitRPS != 50 || cfg.RateLimitBurst != 100 {
		t.Fatalf("unexpected rate limit: %+v", cfg)
	}
}

func TestConfigValidationFailures(t *testing.T) {
	cases := []struct {
		name string
		env  map[string]string
		want string
	}{
		{"short admin token", map[string]string{"MEMORY_ADMIN_TOKEN": "short"}, "MEMORY_ADMIN_TOKEN"},
		{"short control plane token", map[string]string{"MEMORY_CONTROL_PLANE_ADMIN_TOKEN": "short"}, "MEMORY_CONTROL_PLANE_ADMIN_TOKEN"},
		{"admin token reused for control plane", map[string]string{"MEMORY_ADMIN_TOKEN": testCPToken}, "must be separate"},
		{"admin token reuses vela token", map[string]string{"MEMORY_ADMIN_TOKEN": testVelaToken}, "must not reuse"},
		{"missing atespaces", map[string]string{"MEMORY_ALLOWED_ATESPACES": ""}, "MEMORY_ALLOWED_ATESPACES"},
		{"bad issuer url", map[string]string{"MEMORY_OIDC_ISSUER": "not-a-url"}, "MEMORY_OIDC_ISSUER"},
		{"bad control plane url", map[string]string{"MEMORY_CONTROL_PLANE_URL": "ftp://x"}, "MEMORY_CONTROL_PLANE_URL"},
		{"cache ttl too long", map[string]string{"MEMORY_BINDING_CACHE_TTL": "61s"}, "MEMORY_BINDING_CACHE_TTL"},
		{"cache ttl zero", map[string]string{"MEMORY_BINDING_CACHE_TTL": "0s"}, "MEMORY_BINDING_CACHE_TTL"},
		{"cp timeout too long", map[string]string{"MEMORY_CONTROL_PLANE_TIMEOUT": "61s"}, "MEMORY_CONTROL_PLANE_TIMEOUT"},
		{"bad driver", map[string]string{"MEMORY_STORE_DRIVER": "sqlite"}, "MEMORY_STORE_DRIVER"},
		{"postgres without dsn", map[string]string{"MEMORY_STORE_DRIVER": "postgres"}, "MEMORY_DATABASE_URL"},
		{"zero quota", map[string]string{"MEMORY_QUOTA_MAX_ENTRIES": "0"}, "MEMORY_QUOTA_MAX_ENTRIES"},
		{"body limit too large", map[string]string{"MEMORY_MAX_BODY_BYTES": "999999999"}, "MEMORY_MAX_BODY_BYTES"},
		{"negative rps", map[string]string{"MEMORY_RATE_LIMIT_RPS": "-1"}, "MEMORY_RATE_LIMIT_RPS"},
		{"tls cert without key", map[string]string{"MEMORY_TLS_CERT": "/tls/tls.crt"}, "MEMORY_TLS_CERT and MEMORY_TLS_KEY"},
		{"tls key without cert", map[string]string{"MEMORY_TLS_KEY": "/tls/tls.key"}, "MEMORY_TLS_CERT and MEMORY_TLS_KEY"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			setValidEnv(t)
			for k, v := range tc.env {
				t.Setenv(k, v)
			}
			_, err := Load()
			if err == nil {
				t.Fatal("expected error")
			}
			if !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("error %q does not contain %q", err.Error(), tc.want)
			}
		})
	}
}

func TestLoadWithTLS(t *testing.T) {
	setValidEnv(t)
	t.Setenv("MEMORY_TLS_CERT", "/tls/tls.crt")
	t.Setenv("MEMORY_TLS_KEY", "/tls/tls.key")
	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.TLSCert != "/tls/tls.crt" || cfg.TLSKey != "/tls/tls.key" {
		t.Fatalf("unexpected TLS config: %+v", cfg)
	}
}

func TestLoadWithoutTLS(t *testing.T) {
	setValidEnv(t)
	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.TLSCert != "" || cfg.TLSKey != "" {
		t.Fatalf("unexpected TLS config: %+v", cfg)
	}
}

func TestLoadPostgresDriver(t *testing.T) {
	setValidEnv(t)
	t.Setenv("MEMORY_STORE_DRIVER", "postgres")
	t.Setenv("MEMORY_DATABASE_URL", "postgres://user:pass@localhost:5432/db")
	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.StoreDriver != DriverPostgres || !cfg.AutoMigrate {
		t.Fatalf("unexpected cfg: %+v", cfg)
	}
}
