// Package config loads and validates all environment configuration for the
// Memory MCP sample. Secrets are never logged.
package config

import (
	"errors"
	"fmt"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"
)

const (
	DriverMemory   = "memory"
	DriverPostgres = "postgres"
)

// Config holds all runtime settings.
type Config struct {
	ListenAddr             string
	TLSCert                string
	TLSKey                 string
	OIDCIssuer             string
	OIDCAudience           string
	AllowedAtespaces       []string
	ControlPlaneURL        string
	ControlPlaneAdminToken string
	AdminToken             string
	StoreDriver            string
	DatabaseURL            string
	AutoMigrate            bool
	BindingCacheTTL        time.Duration
	JWKSRefreshInterval    time.Duration
	JWKSMinRefreshInterval time.Duration
	ControlPlaneTimeout    time.Duration
	MaxBodyBytes           int64
	QuotaMaxEntries        int64
	QuotaMaxBytes          int64
	RateLimitRPS           float64
	RateLimitBurst         float64
	SweepInterval          time.Duration
	LogLevel               string
}

func envString(name, def string) string {
	if v, ok := os.LookupEnv(name); ok {
		return strings.TrimSpace(v)
	}
	return def
}

func parseDuration(name, def string) (time.Duration, error) {
	raw := envString(name, def)
	d, err := time.ParseDuration(raw)
	if err != nil {
		return 0, fmt.Errorf("%s: invalid duration %q", name, raw)
	}
	return d, nil
}

func parseInt64(name, def string) (int64, error) {
	raw := envString(name, def)
	v, err := strconv.ParseInt(raw, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("%s: invalid integer %q", name, raw)
	}
	return v, nil
}

func parseFloat(name, def string) (float64, error) {
	raw := envString(name, def)
	v, err := strconv.ParseFloat(raw, 64)
	if err != nil {
		return 0, fmt.Errorf("%s: invalid number %q", name, raw)
	}
	return v, nil
}

func parseBool(name string, def bool) (bool, error) {
	raw := envString(name, "")
	if raw == "" {
		return def, nil
	}
	v, err := strconv.ParseBool(raw)
	if err != nil {
		return false, fmt.Errorf("%s: invalid boolean %q", name, raw)
	}
	return v, nil
}

// Load reads configuration from environment variables.
func Load() (Config, error) {
	cfg := Config{}
	cfg.ListenAddr = envString("MEMORY_LISTEN_ADDR", ":8080")
	cfg.TLSCert = envString("MEMORY_TLS_CERT", "")
	cfg.TLSKey = envString("MEMORY_TLS_KEY", "")
	cfg.OIDCIssuer = envString("MEMORY_OIDC_ISSUER", "")
	cfg.OIDCAudience = envString("MEMORY_OIDC_AUDIENCE", "vela-memory")
	cfg.ControlPlaneURL = envString("MEMORY_CONTROL_PLANE_URL", "")
	cfg.ControlPlaneAdminToken = envString("MEMORY_CONTROL_PLANE_ADMIN_TOKEN", "")
	cfg.AdminToken = envString("MEMORY_ADMIN_TOKEN", "")
	cfg.StoreDriver = strings.ToLower(envString("MEMORY_STORE_DRIVER", DriverMemory))
	cfg.DatabaseURL = envString("MEMORY_DATABASE_URL", "")
	cfg.LogLevel = strings.ToLower(envString("MEMORY_LOG_LEVEL", "info"))

	rawAtespaces := envString("MEMORY_ALLOWED_ATESPACES", "")
	for _, part := range strings.Split(rawAtespaces, ",") {
		if p := strings.TrimSpace(part); p != "" {
			cfg.AllowedAtespaces = append(cfg.AllowedAtespaces, p)
		}
	}

	var err error
	if cfg.AutoMigrate, err = parseBool("MEMORY_PG_AUTO_MIGRATE", true); err != nil {
		return Config{}, err
	}
	if cfg.BindingCacheTTL, err = parseDuration("MEMORY_BINDING_CACHE_TTL", "30s"); err != nil {
		return Config{}, err
	}
	if cfg.JWKSRefreshInterval, err = parseDuration("MEMORY_JWKS_REFRESH_INTERVAL", "5m"); err != nil {
		return Config{}, err
	}
	if cfg.JWKSMinRefreshInterval, err = parseDuration("MEMORY_JWKS_MIN_REFRESH_INTERVAL", "5s"); err != nil {
		return Config{}, err
	}
	if cfg.ControlPlaneTimeout, err = parseDuration("MEMORY_CONTROL_PLANE_TIMEOUT", "5s"); err != nil {
		return Config{}, err
	}
	if cfg.MaxBodyBytes, err = parseInt64("MEMORY_MAX_BODY_BYTES", "1048576"); err != nil {
		return Config{}, err
	}
	if cfg.QuotaMaxEntries, err = parseInt64("MEMORY_QUOTA_MAX_ENTRIES", "10000"); err != nil {
		return Config{}, err
	}
	if cfg.QuotaMaxBytes, err = parseInt64("MEMORY_QUOTA_MAX_BYTES", "67108864"); err != nil {
		return Config{}, err
	}
	if cfg.RateLimitRPS, err = parseFloat("MEMORY_RATE_LIMIT_RPS", "50"); err != nil {
		return Config{}, err
	}
	if cfg.RateLimitBurst, err = parseFloat("MEMORY_RATE_LIMIT_BURST", "100"); err != nil {
		return Config{}, err
	}
	if cfg.SweepInterval, err = parseDuration("MEMORY_SWEEP_INTERVAL", "5m"); err != nil {
		return Config{}, err
	}
	if err := cfg.Validate(); err != nil {
		return Config{}, err
	}
	return cfg, nil
}

func validateHTTPURL(name, raw string) error {
	u, err := url.Parse(raw)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return fmt.Errorf("%s must be an absolute http(s) URL", name)
	}
	return nil
}

// Validate enforces configuration invariants.
func (c Config) Validate() error {
	if strings.TrimSpace(c.ListenAddr) == "" {
		return errors.New("MEMORY_LISTEN_ADDR must not be empty")
	}
	if (strings.TrimSpace(c.TLSCert) == "") != (strings.TrimSpace(c.TLSKey) == "") {
		return errors.New("MEMORY_TLS_CERT and MEMORY_TLS_KEY must be set together")
	}
	if err := validateHTTPURL("MEMORY_OIDC_ISSUER", c.OIDCIssuer); err != nil {
		return err
	}
	if strings.TrimSpace(c.OIDCAudience) == "" {
		return errors.New("MEMORY_OIDC_AUDIENCE must not be empty")
	}
	if len(c.AllowedAtespaces) == 0 {
		return errors.New("MEMORY_ALLOWED_ATESPACES must list at least one atespace")
	}
	if err := validateHTTPURL("MEMORY_CONTROL_PLANE_URL", c.ControlPlaneURL); err != nil {
		return err
	}
	if len(c.ControlPlaneAdminToken) < 32 {
		return errors.New("MEMORY_CONTROL_PLANE_ADMIN_TOKEN must be at least 32 characters")
	}
	if len(c.AdminToken) < 32 {
		return errors.New("MEMORY_ADMIN_TOKEN must be at least 32 characters")
	}
	if c.AdminToken == c.ControlPlaneAdminToken {
		return errors.New("MEMORY_ADMIN_TOKEN must be separate from MEMORY_CONTROL_PLANE_ADMIN_TOKEN")
	}
	if velaToken := strings.TrimSpace(os.Getenv("CONTROL_ADMIN_TOKEN")); velaToken != "" && c.AdminToken == velaToken {
		return errors.New("MEMORY_ADMIN_TOKEN must not reuse the Vela control-plane admin token")
	}
	switch c.StoreDriver {
	case DriverMemory:
	case DriverPostgres:
		if strings.TrimSpace(c.DatabaseURL) == "" {
			return errors.New("MEMORY_DATABASE_URL is required when MEMORY_STORE_DRIVER=postgres")
		}
	default:
		return fmt.Errorf("MEMORY_STORE_DRIVER must be %q or %q", DriverMemory, DriverPostgres)
	}
	if c.BindingCacheTTL <= 0 || c.BindingCacheTTL > 60*time.Second {
		return errors.New("MEMORY_BINDING_CACHE_TTL must be >0 and <=60s")
	}
	if c.JWKSRefreshInterval <= 0 {
		return errors.New("MEMORY_JWKS_REFRESH_INTERVAL must be >0")
	}
	if c.JWKSMinRefreshInterval < 0 {
		return errors.New("MEMORY_JWKS_MIN_REFRESH_INTERVAL must be >=0")
	}
	if c.ControlPlaneTimeout <= 0 || c.ControlPlaneTimeout > 60*time.Second {
		return errors.New("MEMORY_CONTROL_PLANE_TIMEOUT must be >0 and <=60s")
	}
	if c.MaxBodyBytes <= 0 || c.MaxBodyBytes > 8<<20 {
		return errors.New("MEMORY_MAX_BODY_BYTES must be >0 and <=8 MiB")
	}
	if c.QuotaMaxEntries <= 0 {
		return errors.New("MEMORY_QUOTA_MAX_ENTRIES must be >0")
	}
	if c.QuotaMaxBytes <= 0 {
		return errors.New("MEMORY_QUOTA_MAX_BYTES must be >0")
	}
	if c.RateLimitRPS <= 0 {
		return errors.New("MEMORY_RATE_LIMIT_RPS must be >0")
	}
	if c.RateLimitBurst < 1 {
		return errors.New("MEMORY_RATE_LIMIT_BURST must be >=1")
	}
	if c.SweepInterval < 0 {
		return errors.New("MEMORY_SWEEP_INTERVAL must be >=0")
	}
	return nil
}
