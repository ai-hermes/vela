// Package config loads and validates the obo-proxy configuration from
// environment variables. All secrets stay out of logs and responses.
package config

import (
	"errors"
	"fmt"
	"net"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/ai-hermes/vela/samples/obo-proxy/internal/security"
)

// Config is the fully validated runtime configuration.
type Config struct {
	HTTPAddr           string
	TLSCertFile        string
	TLSKeyFile         string
	IssuerURL          string
	IssuerCAFile       string
	ExpectedAudience   string
	AtespaceAllowlist  []string
	ControlPlaneURL    string
	ControlPlaneCAFile string
	ControlPlaneToken  string
	AdminToken         string
	SecretKey          []byte
	SecretKeyVersion   int
	PreviousSecretKey  []byte
	SSRFAllowlist      []string
	UpstreamTimeout    time.Duration
	LookupCacheTTL     time.Duration
	TokenSafetyMargin  time.Duration
	RateLimitPerSecond float64
	RateLimitBurst     int
	DatabaseURL        string
	AutoMigrate        bool
	AllowMemoryStore   bool
}

// Load reads configuration from the process environment.
func Load() (Config, error) { return load(os.Getenv) }

func load(getenv func(string) string) (Config, error) {
	cfg := Config{
		HTTPAddr:           stringEnv(getenv, "OBO_HTTP_ADDR", ":8080"),
		TLSCertFile:        getenv("OBO_TLS_CERT_FILE"),
		TLSKeyFile:         getenv("OBO_TLS_KEY_FILE"),
		IssuerURL:          getenv("OBO_ISSUER"),
		IssuerCAFile:       getenv("OBO_ISSUER_CA_FILE"),
		ExpectedAudience:   stringEnv(getenv, "OBO_EXPECTED_AUDIENCE", "vela-obo"),
		ControlPlaneURL:    getenv("OBO_CONTROL_PLANE_URL"),
		ControlPlaneCAFile: getenv("OBO_CONTROL_PLANE_CA_FILE"),
		ControlPlaneToken:  getenv("OBO_CONTROL_PLANE_TOKEN"),
		AdminToken:         getenv("OBO_ADMIN_TOKEN"),
		SecretKeyVersion:   1,
		UpstreamTimeout:    5 * time.Second,
		LookupCacheTTL:     60 * time.Second,
		TokenSafetyMargin:  30 * time.Second,
		RateLimitPerSecond: 10,
		RateLimitBurst:     10,
		AutoMigrate:        true,
	}

	var err error
	cfg.AtespaceAllowlist = splitCSV(getenv("OBO_ATESPACE_ALLOWLIST"), "vela-runtime")
	if cfg.ExpectedAudience == "" {
		return cfg, errors.New("OBO_EXPECTED_AUDIENCE must not be empty")
	}
	if (cfg.TLSCertFile == "") != (cfg.TLSKeyFile == "") {
		return cfg, errors.New("OBO_TLS_CERT_FILE and OBO_TLS_KEY_FILE must be set together")
	}

	if err = validateIssuer(cfg.IssuerURL); err != nil {
		return cfg, fmt.Errorf("OBO_ISSUER: %w", err)
	}
	if err = validateControlPlaneURL(cfg.ControlPlaneURL); err != nil {
		return cfg, fmt.Errorf("OBO_CONTROL_PLANE_URL: %w", err)
	}
	if cfg.ControlPlaneToken == "" || len(cfg.ControlPlaneToken) < 32 {
		return cfg, errors.New("OBO_CONTROL_PLANE_TOKEN must be at least 32 characters")
	}
	if cfg.AdminToken == "" || len(cfg.AdminToken) < 32 {
		return cfg, errors.New("OBO_ADMIN_TOKEN must be at least 32 characters")
	}

	if raw := getenv("OBO_SECRET_KEY"); raw != "" {
		if cfg.SecretKey, err = security.ParseKey(raw); err != nil {
			return cfg, fmt.Errorf("OBO_SECRET_KEY: %w", err)
		}
	}
	hasPrevious := false
	if raw := getenv("OBO_SECRET_KEY_PREVIOUS"); raw != "" {
		if cfg.PreviousSecretKey, err = security.ParseKey(raw); err != nil {
			return cfg, fmt.Errorf("OBO_SECRET_KEY_PREVIOUS: %w", err)
		}
		hasPrevious = true
	}
	versionExplicit := false
	if raw := getenv("OBO_SECRET_KEY_VERSION"); raw != "" {
		v, perr := strconv.Atoi(raw)
		if perr != nil || v < 1 {
			return cfg, errors.New("OBO_SECRET_KEY_VERSION must be a positive integer")
		}
		cfg.SecretKeyVersion = v
		versionExplicit = true
	}
	// A previous key implies rotation: default the current version to 2 unless
	// explicitly set, and require version >= 2 (previous = version-1).
	if hasPrevious {
		if !versionExplicit {
			cfg.SecretKeyVersion = 2
		}
		if cfg.SecretKeyVersion < 2 {
			return cfg, errors.New("OBO_SECRET_KEY_VERSION must be >= 2 when OBO_SECRET_KEY_PREVIOUS is set")
		}
	}

	cfg.SSRFAllowlist = splitCSV(getenv("OBO_SSRF_ALLOWLIST"), "")
	if cfg.UpstreamTimeout, err = durationEnv(getenv, "OBO_UPSTREAM_TIMEOUT", 5*time.Second); err != nil {
		return cfg, err
	}
	if cfg.UpstreamTimeout < time.Second || cfg.UpstreamTimeout > 60*time.Second {
		return cfg, errors.New("OBO_UPSTREAM_TIMEOUT must be between 1s and 60s")
	}
	if cfg.LookupCacheTTL, err = durationEnv(getenv, "OBO_LOOKUP_CACHE_TTL", 60*time.Second); err != nil {
		return cfg, err
	}
	if cfg.LookupCacheTTL <= 0 || cfg.LookupCacheTTL > 60*time.Second {
		return cfg, errors.New("OBO_LOOKUP_CACHE_TTL must be between 1ns and 60s")
	}
	if cfg.TokenSafetyMargin, err = durationEnv(getenv, "OBO_TOKEN_SAFETY_MARGIN", 30*time.Second); err != nil {
		return cfg, err
	}
	if cfg.TokenSafetyMargin < 0 || cfg.TokenSafetyMargin > time.Hour {
		return cfg, errors.New("OBO_TOKEN_SAFETY_MARGIN must be between 0 and 1h")
	}

	cfg.RateLimitPerSecond, err = floatEnv(getenv, "OBO_RATE_LIMIT_PER_SECOND", 10)
	if err != nil || cfg.RateLimitPerSecond <= 0 {
		return cfg, errors.New("OBO_RATE_LIMIT_PER_SECOND must be a positive number")
	}
	cfg.RateLimitBurst, err = intEnv(getenv, "OBO_RATE_LIMIT_BURST", 10)
	if err != nil || cfg.RateLimitBurst < 1 {
		return cfg, errors.New("OBO_RATE_LIMIT_BURST must be a positive integer")
	}

	cfg.DatabaseURL = getenv("OBO_DATABASE_URL")
	cfg.AutoMigrate = boolEnv(getenv, "OBO_AUTO_MIGRATE", true)
	cfg.AllowMemoryStore = boolEnv(getenv, "OBO_ALLOW_MEMORY_STORE", false)
	if cfg.DatabaseURL == "" && !cfg.AllowMemoryStore {
		return cfg, errors.New("OBO_DATABASE_URL is required unless OBO_ALLOW_MEMORY_STORE=true (local single-process/tests only)")
	}
	if cfg.DatabaseURL != "" && len(cfg.SecretKey) == 0 {
		return cfg, errors.New("OBO_SECRET_KEY is required when OBO_DATABASE_URL is set")
	}
	return cfg, nil
}

func validateIssuer(raw string) error {
	if raw == "" {
		return errors.New("must be set")
	}
	u, err := url.Parse(raw)
	if err != nil || u.Scheme != "https" || u.Host == "" || u.User != nil || u.Fragment != "" {
		return errors.New("must be an https URL without userinfo or fragment")
	}
	return nil
}

// validateControlPlaneURL requires https in production but allows plain http
// only for loopback (the local control-plane default).
func validateControlPlaneURL(raw string) error {
	if raw == "" {
		return errors.New("must be set")
	}
	u, err := url.Parse(raw)
	if err != nil || u.Host == "" || u.User != nil || u.Fragment != "" {
		return errors.New("must be an absolute URL without userinfo or fragment")
	}
	if u.Scheme == "https" {
		return nil
	}
	if u.Scheme == "http" && isLoopbackHost(u.Hostname()) {
		return nil
	}
	return errors.New("must be https (or http for loopback only)")
}

func isLoopbackHost(host string) bool {
	ip := net.ParseIP(host)
	if ip != nil {
		return ip.IsLoopback()
	}
	return strings.EqualFold(host, "localhost")
}

func stringEnv(getenv func(string) string, key, def string) string {
	if v := getenv(key); v != "" {
		return v
	}
	return def
}

func boolEnv(getenv func(string) string, key string, def bool) bool {
	v := getenv(key)
	if v == "" {
		return def
	}
	b, err := strconv.ParseBool(v)
	if err != nil {
		return def
	}
	return b
}

func durationEnv(getenv func(string) string, key string, def time.Duration) (time.Duration, error) {
	v := getenv(key)
	if v == "" {
		return def, nil
	}
	d, err := time.ParseDuration(v)
	if err != nil {
		return 0, fmt.Errorf("%s: %w", key, err)
	}
	return d, nil
}

func floatEnv(getenv func(string) string, key string, def float64) (float64, error) {
	v := getenv(key)
	if v == "" {
		return def, nil
	}
	return strconv.ParseFloat(v, 64)
}

func intEnv(getenv func(string) string, key string, def int) (int, error) {
	v := getenv(key)
	if v == "" {
		return def, nil
	}
	return strconv.Atoi(v)
}

func splitCSV(v, def string) []string {
	if v == "" {
		v = def
	}
	if v == "" {
		return nil
	}
	var out []string
	for _, part := range strings.Split(v, ",") {
		if part = strings.TrimSpace(part); part != "" {
			out = append(out, part)
		}
	}
	return out
}
