// Package httpserver wires the obo-proxy HTTP surface: the RFC 8693 token
// endpoint, health endpoints, the admin provider/audit API, and /metrics.
package httpserver

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"log/slog"
	"net/http"
	"time"

	"github.com/ai-hermes/vela/samples/obo-proxy/internal/exchange"
	"github.com/ai-hermes/vela/samples/obo-proxy/internal/security"
	"github.com/ai-hermes/vela/samples/obo-proxy/internal/store"
)

// Metrics is the minimal metrics surface the server needs.
type Metrics interface {
	ObserveExchange(provider, result string)
	Handler() http.Handler
}

// Deps holds the runtime dependencies for the HTTP layer.
type Deps struct {
	Exchange   *exchange.Service
	Store      store.Store
	KeyRing    *security.KeyRing
	AdminToken string
	Metrics    Metrics
	// Readiness, when set, gates /readyz. A nil func always reports ready.
	Readiness func(ctx context.Context) error
	Logger    *slog.Logger
}

type server struct {
	deps Deps
}

// New builds the HTTP handler with all routes registered.
func New(deps Deps) http.Handler {
	if deps.Logger == nil {
		deps.Logger = slog.Default()
	}
	s := &server{deps: deps}

	mux := http.NewServeMux()
	mux.HandleFunc("POST /token", s.handleToken)
	mux.HandleFunc("GET /healthz", s.handleHealthz)
	mux.HandleFunc("GET /readyz", s.handleReadyz)

	mux.HandleFunc("POST /admin/v1/providers", s.requireAdmin(s.handleCreateProvider))
	mux.HandleFunc("PATCH /admin/v1/providers/{id}", s.requireAdmin(s.handlePatchProvider))
	mux.HandleFunc("DELETE /admin/v1/providers/{id}", s.requireAdmin(s.handleDeleteProvider))
	mux.HandleFunc("GET /admin/v1/providers", s.requireAdmin(s.handleListProviders))
	mux.HandleFunc("GET /admin/v1/providers/{id}", s.requireAdmin(s.handleGetProvider))
	mux.HandleFunc("GET /admin/v1/audit", s.requireAdmin(s.handleAudit))

	if deps.Metrics != nil {
		mux.Handle("GET /metrics", deps.Metrics.Handler())
	}

	return s.recoverMiddleware(s.accessLog(mux))
}

// requireAdmin enforces the sample's own admin credential (>= 32 chars).
func (s *server) requireAdmin(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		got := bearerToken(r)
		if got == "" || subtle.ConstantTimeCompare([]byte(got), []byte(s.deps.AdminToken)) != 1 {
			writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "unauthorized"})
			return
		}
		next(w, r)
	}
}

func bearerToken(r *http.Request) string {
	const prefix = "Bearer "
	h := r.Header.Get("Authorization")
	if len(h) > len(prefix) && h[:len(prefix)] == prefix {
		return h[len(prefix):]
	}
	return ""
}

func (s *server) handleHealthz(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

func (s *server) handleReadyz(w http.ResponseWriter, r *http.Request) {
	if s.deps.Readiness != nil {
		ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
		defer cancel()
		if err := s.deps.Readiness(ctx); err != nil {
			writeJSON(w, http.StatusServiceUnavailable, map[string]string{"status": "not ready"})
			return
		}
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "ready"})
}

// accessLog emits a safe request log: no headers, bodies, tokens or secrets.
func (s *server) accessLog(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		sw := &statusWriter{ResponseWriter: w, status: http.StatusOK}
		next.ServeHTTP(sw, r)
		s.deps.Logger.Info("http",
			"method", r.Method, "path", r.URL.Path,
			"status", sw.status, "duration_ms", time.Since(start).Milliseconds())
	})
}

func (s *server) recoverMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer func() {
			if rec := recover(); rec != nil {
				s.deps.Logger.Error("panic recovered", "panic", rec)
				writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "internal error"})
			}
		}()
		next.ServeHTTP(w, r)
	})
}

type statusWriter struct {
	http.ResponseWriter
	status int
}

func (w *statusWriter) WriteHeader(code int) {
	w.status = code
	w.ResponseWriter.WriteHeader(code)
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

// writeOAuthError emits an RFC 8693 error body.
func writeOAuthError(w http.ResponseWriter, status int, code, description string) {
	writeJSON(w, status, map[string]string{"error": code, "error_description": description})
}
