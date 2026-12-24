// Command obo-proxy is the Credential/OBO Proxy reference sample: an RFC 8693
// token exchange endpoint that turns gateway-injected Actor JWTs into upstream
// access tokens without ever exposing secrets to the Actor.
package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/ai-hermes/vela/samples/obo-proxy/internal/config"
	"github.com/ai-hermes/vela/samples/obo-proxy/internal/exchange"
	"github.com/ai-hermes/vela/samples/obo-proxy/internal/httpserver"
	"github.com/ai-hermes/vela/samples/obo-proxy/internal/lookup"
	"github.com/ai-hermes/vela/samples/obo-proxy/internal/metrics"
	"github.com/ai-hermes/vela/samples/obo-proxy/internal/ratelimit"
	"github.com/ai-hermes/vela/samples/obo-proxy/internal/security"
	"github.com/ai-hermes/vela/samples/obo-proxy/internal/store"
)

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	slog.SetDefault(logger)

	if err := run(logger); err != nil {
		logger.Error("fatal", "error", err.Error())
		os.Exit(1)
	}
}

func run(logger *slog.Logger) error {
	cfg, err := config.Load()
	if err != nil {
		return fmt.Errorf("config: %w", err)
	}

	// Key ring: sample-specific env OBO_SECRET_KEY / _PREVIOUS / _VERSION.
	var ring *security.KeyRing
	if len(cfg.SecretKey) > 0 {
		keys := map[int][]byte{cfg.SecretKeyVersion: cfg.SecretKey}
		if len(cfg.PreviousSecretKey) > 0 {
			keys[cfg.SecretKeyVersion-1] = cfg.PreviousSecretKey
		}
		ring, err = security.NewKeyRing(keys, cfg.SecretKeyVersion)
		if err != nil {
			return fmt.Errorf("key ring: %w", err)
		}
	}

	// Storage: Postgres when OBO_DATABASE_URL is set, otherwise in-memory.
	var st store.Store
	if cfg.DatabaseURL != "" {
		st, err = store.NewPostgres(context.Background(), cfg.DatabaseURL, cfg.AutoMigrate)
		if err != nil {
			return fmt.Errorf("postgres: %w", err)
		}
		logger.Info("using postgres store")
	} else {
		st = store.NewMemory(10000)
		logger.Warn("using in-memory store (not for production)")
	}

	trusted := trustedClient(cfg.UpstreamTimeout)

	// Identity: OIDC discovery + JWKS verification of the Actor JWT.
	jwks := security.NewJWKSFetcher(trusted, cfg.IssuerURL, 5*time.Minute, 1<<20)
	verifier := security.NewVerifier(jwks, cfg.ExpectedAudience, cfg.AtespaceAllowlist)

	// Control-plane admin actor-bindings lookup, cached <= 60s.
	cpLookup := lookup.NewClient(cfg.ControlPlaneURL, cfg.ControlPlaneToken, trusted)
	cachedLookup := lookup.NewCachedLookuper(cpLookup, cfg.LookupCacheTTL)

	// Upstream IdP client credentials with an SSRF-safe client.
	ssrfClient := security.NewTokenClient(cfg.SSRFAllowlist, cfg.UpstreamTimeout)
	fetcher := exchange.NewHTTPFetcher(ssrfClient, 64<<10)

	m := metrics.New()
	svc := exchange.New(exchange.Deps{
		Store:    st,
		Verifier: verifier,
		Lookuper: cachedLookup,
		Decrypt:  ring,
		Fetcher:  fetcher,
		Cache:    exchange.NewAccessTokenCache(cfg.TokenSafetyMargin),
		Limiter:  ratelimit.New(cfg.RateLimitPerSecond, cfg.RateLimitBurst),
		Observe:  m.ObserveExchange,
		Audit: func(ctx context.Context, e store.AuditEntry) error {
			return st.RecordAudit(ctx, e)
		},
	})

	handler := httpserver.New(httpserver.Deps{
		Exchange:   svc,
		Store:      st,
		KeyRing:    ring,
		AdminToken: cfg.AdminToken,
		Metrics:    m,
		Readiness:  readiness(st),
		Logger:     logger,
	})

	srv := &http.Server{
		Addr:              cfg.HTTPAddr,
		Handler:           handler,
		ReadHeaderTimeout: 10 * time.Second,
		ReadTimeout:       30 * time.Second,
		WriteTimeout:      30 * time.Second,
		IdleTimeout:       60 * time.Second,
		MaxHeaderBytes:    1 << 20,
	}

	errCh := make(chan error, 1)
	go func() { errCh <- srv.ListenAndServe() }()
	logger.Info("obo-proxy listening", "addr", cfg.HTTPAddr)

	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGINT, syscall.SIGTERM)
	defer signal.Stop(sig)

	select {
	case err := <-errCh:
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			return err
		}
	case s := <-sig:
		logger.Info("shutting down", "signal", s.String())
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_ = srv.Shutdown(ctx)
	_ = st.Close()
	return nil
}

// trustedClient is used for operator-configured endpoints (issuer discovery,
// control plane). Unlike the SSRF client it does not block private IPs (the
// Issuer and control plane are internal hosts by design), but it still
// disables proxy env, refuses redirects and bounds timeouts.
func trustedClient(timeout time.Duration) *http.Client {
	return &http.Client{
		Transport: &http.Transport{
			Proxy:                 nil,
			DialContext:           (&net.Dialer{Timeout: timeout, KeepAlive: 30 * time.Second}).DialContext,
			ForceAttemptHTTP2:     true,
			TLSHandshakeTimeout:   timeout,
			MaxIdleConns:          16,
			IdleConnTimeout:       30 * time.Second,
			ExpectContinueTimeout: time.Second,
		},
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		Timeout:       timeout,
	}
}

// readiness reports whether the backing store is reachable (Postgres only;
// in-memory is always ready).
func readiness(st store.Store) func(context.Context) error {
	return func(ctx context.Context) error {
		if p, ok := st.(interface{ Ping(context.Context) error }); ok {
			return p.Ping(ctx)
		}
		return nil
	}
}
