// Command obo-proxy is the Credential/OBO Proxy reference sample: an RFC 8693
// token exchange endpoint that turns gateway-injected Actor JWTs into upstream
// access tokens without ever exposing secrets to the Actor.
package main

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"log/slog"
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

	// Storage: Postgres when OBO_DATABASE_URL is set, otherwise in-memory
	// (only allowed when OBO_ALLOW_MEMORY_STORE=true for local single-process
	// runs/tests; multi-replica deployments require Postgres).
	var st store.Store
	if cfg.DatabaseURL != "" {
		st, err = store.NewPostgres(context.Background(), cfg.DatabaseURL, cfg.AutoMigrate)
		if err != nil {
			return fmt.Errorf("postgres: %w", err)
		}
		logger.Info("using postgres store")
	} else {
		st = store.NewMemory(10000)
		logger.Warn("using in-memory store (local single-process only; not for production)")
	}

	issuerClient, err := security.NewTrustedClient(cfg.UpstreamTimeout, cfg.IssuerCAFile)
	if err != nil {
		return fmt.Errorf("issuer CA: %w", err)
	}
	controlPlaneClient, err := security.NewTrustedClient(cfg.UpstreamTimeout, cfg.ControlPlaneCAFile)
	if err != nil {
		return fmt.Errorf("control plane CA: %w", err)
	}

	// Identity: OIDC discovery + JWKS verification of the Actor JWT.
	jwks := security.NewJWKSFetcher(issuerClient, cfg.IssuerURL, 5*time.Minute, 1<<20)
	verifier := security.NewVerifier(jwks, cfg.ExpectedAudience, cfg.AtespaceAllowlist)

	// Control-plane admin actor-bindings lookup, cached <= 60s.
	cpLookup := lookup.NewClient(cfg.ControlPlaneURL, cfg.ControlPlaneToken, controlPlaneClient)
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

	tlsCfg, err := loadTLSConfig(cfg.TLSCertFile, cfg.TLSKeyFile)
	if err != nil {
		return fmt.Errorf("tls: %w", err)
	}
	srv := &http.Server{
		Addr:              cfg.HTTPAddr,
		Handler:           handler,
		TLSConfig:         tlsCfg,
		ReadHeaderTimeout: 10 * time.Second,
		ReadTimeout:       30 * time.Second,
		WriteTimeout:      30 * time.Second,
		IdleTimeout:       60 * time.Second,
		MaxHeaderBytes:    1 << 20,
	}

	errCh := make(chan error, 1)
	go func() {
		if tlsCfg != nil {
			errCh <- srv.ListenAndServeTLS("", "")
			return
		}
		errCh <- srv.ListenAndServe()
	}()
	logger.Info("obo-proxy listening", "addr", cfg.HTTPAddr, "tls", tlsCfg != nil)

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

// loadTLSConfig validates and preloads the serving certificate when TLS is
// configured. It requires both cert and key or neither and fails startup on
// unreadable/invalid key pairs.
func loadTLSConfig(certFile, keyFile string) (*tls.Config, error) {
	if certFile == "" && keyFile == "" {
		return nil, nil
	}
	if certFile == "" || keyFile == "" {
		return nil, errors.New("OBO_TLS_CERT_FILE and OBO_TLS_KEY_FILE must be set together")
	}
	cert, err := tls.LoadX509KeyPair(certFile, keyFile)
	if err != nil {
		return nil, fmt.Errorf("load key pair: %w", err)
	}
	return &tls.Config{
		Certificates: []tls.Certificate{cert},
		MinVersion:   tls.VersionTLS12,
	}, nil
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
