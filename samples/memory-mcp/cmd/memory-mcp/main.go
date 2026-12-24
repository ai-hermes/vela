// Command memory-mcp runs the Memory MCP reference sample service.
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
	"strings"
	"syscall"
	"time"

	"github.com/ai-hermes/vela/samples/memory-mcp/internal/auth"
	"github.com/ai-hermes/vela/samples/memory-mcp/internal/config"
	"github.com/ai-hermes/vela/samples/memory-mcp/internal/obs"
	"github.com/ai-hermes/vela/samples/memory-mcp/internal/ratelimit"
	"github.com/ai-hermes/vela/samples/memory-mcp/internal/server"
	"github.com/ai-hermes/vela/samples/memory-mcp/internal/store"
)

func parseLogLevel(raw string) slog.Level {
	switch strings.ToLower(raw) {
	case "debug":
		return slog.LevelDebug
	case "warn", "warning":
		return slog.LevelWarn
	case "error":
		return slog.LevelError
	default:
		return slog.LevelInfo
	}
}

// loadTLSKeyPair validates a certificate/private key pair up front so an
// invalid pair fails startup deterministically instead of surfacing only after
// background goroutines have already been launched.
func loadTLSKeyPair(certFile, keyFile string) (*tls.Certificate, error) {
	cert, err := tls.LoadX509KeyPair(certFile, keyFile)
	if err != nil {
		return nil, err
	}
	return &cert, nil
}

// serve starts the HTTP server, using TLS when both certificate paths are set.
func serve(srv *http.Server, tlsCert, tlsKey string) error {
	if tlsCert != "" {
		return srv.ListenAndServeTLS(tlsCert, tlsKey)
	}
	return srv.ListenAndServe()
}

func main() {
	if err := run(); err != nil {
		slog.Error("memory_mcp_fatal", "error", err.Error())
		os.Exit(1)
	}
}

func run() error {
	cfg, err := config.Load()
	if err != nil {
		return err
	}
	// Fail fast on an invalid certificate/key pair. Config already enforces
	// that both MEMORY_TLS_CERT and MEMORY_TLS_KEY are set or neither is.
	if cfg.TLSCert != "" {
		if _, err := loadTLSKeyPair(cfg.TLSCert, cfg.TLSKey); err != nil {
			return fmt.Errorf("load TLS key pair: %w", err)
		}
	}
	logger := obs.NewLogger(os.Stdout, parseLogLevel(cfg.LogLevel))
	slog.SetDefault(logger)

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	var st store.Store
	switch cfg.StoreDriver {
	case config.DriverMemory:
		st = store.NewMemoryStore(cfg.QuotaMaxEntries, cfg.QuotaMaxBytes)
	case config.DriverPostgres:
		pg, err := store.NewPostgres(ctx, cfg.DatabaseURL, store.PostgresOptions{
			MaxEntries:  cfg.QuotaMaxEntries,
			MaxBytes:    cfg.QuotaMaxBytes,
			AutoMigrate: cfg.AutoMigrate,
		})
		if err != nil {
			return err
		}
		st = pg
	default:
		return errors.New("unsupported store driver")
	}
	defer st.Close()

	httpClient := &http.Client{Timeout: cfg.ControlPlaneTimeout}
	verifier, err := auth.NewVerifier(auth.VerifierConfig{
		Issuer:             cfg.OIDCIssuer,
		Audience:           cfg.OIDCAudience,
		AllowedAtespaces:   cfg.AllowedAtespaces,
		HTTPClient:         httpClient,
		Now:                time.Now,
		MinRefreshInterval: cfg.JWKSMinRefreshInterval,
	})
	if err != nil {
		return err
	}
	lookupClient, err := auth.NewLookupClient(cfg.ControlPlaneURL, cfg.ControlPlaneAdminToken, httpClient)
	if err != nil {
		return err
	}
	resolver := auth.NewBindingCache(lookupClient, cfg.BindingCacheTTL, time.Now)
	limiter := ratelimit.New(cfg.RateLimitRPS, cfg.RateLimitBurst, time.Now)
	metrics := obs.NewMetrics()

	handler := server.NewHandler(server.Deps{
		Store:        st,
		Verifier:     verifier,
		Resolver:     resolver,
		Limiter:      limiter,
		Metrics:      metrics,
		Logger:       logger,
		AdminToken:   cfg.AdminToken,
		MaxBodyBytes: cfg.MaxBodyBytes,
		Now:          time.Now,
	})

	// Background JWKS refresh picks up signing-key rotation.
	go func() {
		ticker := time.NewTicker(cfg.JWKSRefreshInterval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				refreshCtx, cancel := context.WithTimeout(ctx, cfg.ControlPlaneTimeout)
				if err := verifier.Refresh(refreshCtx); err != nil {
					logger.Warn("memory_jwks_refresh_failed", "error", err.Error())
				}
				cancel()
			}
		}
	}()

	// Background physical cleanup for expired entries and old tombstones.
	if cfg.SweepInterval > 0 {
		go func() {
			ticker := time.NewTicker(cfg.SweepInterval)
			defer ticker.Stop()
			for {
				select {
				case <-ctx.Done():
					return
				case <-ticker.C:
					sweepCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
					removed, err := st.Sweep(sweepCtx, time.Now())
					if err != nil {
						logger.Warn("memory_sweep_failed", "error", err.Error())
					} else if removed > 0 {
						logger.Info("memory_sweep", "removed", removed)
					}
					cancel()
				}
			}
		}()
	}

	srv := &http.Server{
		Addr:              cfg.ListenAddr,
		Handler:           handler,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       15 * time.Second,
		WriteTimeout:      15 * time.Second,
		IdleTimeout:       60 * time.Second,
		MaxHeaderBytes:    1 << 16,
	}

	logger.Info("memory_mcp_starting",
		"listen_addr", cfg.ListenAddr,
		"tls_enabled", cfg.TLSCert != "",
		"store_driver", cfg.StoreDriver,
		"oidc_issuer", cfg.OIDCIssuer,
		"oidc_audience", cfg.OIDCAudience,
		"allowed_atespaces", strings.Join(cfg.AllowedAtespaces, ","),
		"control_plane_url", cfg.ControlPlaneURL,
		"binding_cache_ttl", cfg.BindingCacheTTL.String(),
		"quota_max_entries", cfg.QuotaMaxEntries,
		"quota_max_bytes", cfg.QuotaMaxBytes,
		"rate_limit_rps", cfg.RateLimitRPS,
		"rate_limit_burst", cfg.RateLimitBurst,
	)

	errCh := make(chan error, 1)
	go func() {
		if err := serve(srv, cfg.TLSCert, cfg.TLSKey); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
		close(errCh)
	}()

	select {
	case <-ctx.Done():
	case err := <-errCh:
		if err != nil {
			return err
		}
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := srv.Shutdown(shutdownCtx); err != nil {
		return err
	}
	logger.Info("memory_mcp_stopped")
	return nil
}
