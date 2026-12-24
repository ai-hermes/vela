// Package server wires the public HTTP surface: /mcp, /admin/v1/*, health and metrics.
package server

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"time"

	"github.com/ai-hermes/vela/samples/memory-mcp/internal/admin"
	"github.com/ai-hermes/vela/samples/memory-mcp/internal/auth"
	"github.com/ai-hermes/vela/samples/memory-mcp/internal/mcp"
	"github.com/ai-hermes/vela/samples/memory-mcp/internal/obs"
	"github.com/ai-hermes/vela/samples/memory-mcp/internal/ratelimit"
	"github.com/ai-hermes/vela/samples/memory-mcp/internal/store"
)

// Deps are the root handler dependencies.
type Deps struct {
	Store        store.Store
	Verifier     auth.TokenVerifier
	Resolver     auth.BindingResolver
	Limiter      *ratelimit.Limiter
	Metrics      *obs.Metrics
	Logger       *slog.Logger
	AdminToken   string
	MaxBodyBytes int64
	Now          func() time.Time
}

// NewHandler builds the HTTP handler for the service.
func NewHandler(d Deps) http.Handler {
	logger := d.Logger
	if logger == nil {
		logger = slog.Default()
	}
	metrics := d.Metrics
	if metrics == nil {
		metrics = obs.NewMetrics()
	}
	now := d.Now
	if now == nil {
		now = time.Now
	}
	mcpHandler := mcp.New(mcp.Config{MaxBodyBytes: d.MaxBodyBytes, Now: now}, mcp.Deps{
		Store:    d.Store,
		Verifier: d.Verifier,
		Resolver: d.Resolver,
		Limiter:  d.Limiter,
		Metrics:  metrics,
		Logger:   logger,
	})
	adminHandler := admin.New(d.Store, d.AdminToken, logger, now)

	mux := http.NewServeMux()
	mux.Handle("/mcp", mcpHandler)
	mux.Handle("/admin/v1/", adminHandler)
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet && r.Method != http.MethodHead {
			w.Header().Set("Allow", "GET, HEAD")
			writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "method not allowed"})
			return
		}
		writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
	})
	mux.HandleFunc("/readyz", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet && r.Method != http.MethodHead {
			w.Header().Set("Allow", "GET, HEAD")
			writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "method not allowed"})
			return
		}
		if d.Store == nil {
			writeJSON(w, http.StatusServiceUnavailable, map[string]string{"status": "not_ready"})
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		defer cancel()
		if err := d.Store.Ping(ctx); err != nil {
			logger.Warn("memory_readyz_failed", "error", err.Error())
			writeJSON(w, http.StatusServiceUnavailable, map[string]string{"status": "not_ready"})
			return
		}
		writeJSON(w, http.StatusOK, map[string]string{"status": "ready"})
	})
	mux.HandleFunc("/metrics", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet && r.Method != http.MethodHead {
			w.Header().Set("Allow", "GET, HEAD")
			writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "method not allowed"})
			return
		}
		w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
		metrics.WritePrometheus(w)
	})
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "not found"})
	})

	return withRecovery(logger, withSecurityHeaders(mux))
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(v); err != nil {
		http.Error(w, `{"error":"internal error"}`, http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	_, _ = w.Write(buf.Bytes())
}

func withSecurityHeaders(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Content-Type-Options", "nosniff")
		next.ServeHTTP(w, r)
	})
}

func withRecovery(logger *slog.Logger, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer func() {
			if rec := recover(); rec != nil {
				logger.Error("memory_panic", "method", r.Method, "path", r.URL.Path)
				writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "internal error"})
			}
		}()
		next.ServeHTTP(w, r)
	})
}
