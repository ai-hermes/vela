// Package admin implements the sample's admin API (/admin/v1/usage and purge).
package admin

import (
	"bytes"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"github.com/ai-hermes/vela/samples/memory-mcp/internal/auth"
	"github.com/ai-hermes/vela/samples/memory-mcp/internal/store"
)

const maxAdminBody = 16 << 10

// Handler serves /admin/v1/*.
type Handler struct {
	store  store.Store
	token  string
	logger *slog.Logger
	now    func() time.Time
}

// New creates an admin handler. token must be a separate credential from the
// control-plane admin token (validated by config).
func New(st store.Store, token string, logger *slog.Logger, now func() time.Time) *Handler {
	if logger == nil {
		logger = slog.Default()
	}
	if now == nil {
		now = time.Now
	}
	return &Handler{store: st, token: token, logger: logger, now: now}
}

func secureEqual(a, b string) bool {
	ha := sha256.Sum256([]byte(a))
	hb := sha256.Sum256([]byte(b))
	return subtle.ConstantTimeCompare(ha[:], hb[:]) == 1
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

func writeError(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, map[string]string{"error": msg})
}

func (h *Handler) authorized(r *http.Request) bool {
	values := r.Header.Values("Authorization")
	if len(values) != 1 {
		return false
	}
	fields := strings.Fields(values[0])
	if len(fields) != 2 || !strings.EqualFold(fields[0], "Bearer") {
		return false
	}
	return secureEqual(fields[1], h.token)
}

type purgeRequest struct {
	Tenant     *string `json:"tenant"`
	Agent      *string `json:"agent"`
	Aggregate  *string `json:"aggregate"`
	Collection *string `json:"collection"`
}

func optField(name string, p *string, validate func(string) error) (string, string) {
	if p == nil {
		return "", ""
	}
	if *p == "" {
		return "", name + " must not be empty"
	}
	if validate != nil {
		if err := validate(*p); err != nil {
			return "", name + ": " + err.Error()
		}
	}
	return *p, ""
}

func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if !h.authorized(r) {
		h.logger.Warn("memory_admin_auth_failed", "status", http.StatusUnauthorized)
		writeError(w, http.StatusUnauthorized, "unauthorized")
		return
	}
	switch r.URL.Path {
	case "/admin/v1/usage":
		if r.Method != http.MethodGet {
			w.Header().Set("Allow", http.MethodGet)
			writeError(w, http.StatusMethodNotAllowed, "method not allowed")
			return
		}
		h.handleUsage(w, r)
	case "/admin/v1/purge":
		if r.Method != http.MethodPost {
			w.Header().Set("Allow", http.MethodPost)
			writeError(w, http.StatusMethodNotAllowed, "method not allowed")
			return
		}
		h.handlePurge(w, r)
	default:
		writeError(w, http.StatusNotFound, "not found")
	}
}

func (h *Handler) handleUsage(w http.ResponseWriter, r *http.Request) {
	tenant := r.URL.Query().Get("tenant")
	if strings.TrimSpace(tenant) == "" {
		writeError(w, http.StatusBadRequest, "tenant is required")
		return
	}
	result, err := h.store.Usage(r.Context(), store.UsageFilter{Tenant: tenant}, h.now())
	if err != nil {
		h.logger.Error("memory_admin_usage_failed", "tenant", tenant, "error", err.Error())
		writeError(w, http.StatusServiceUnavailable, "storage unavailable")
		return
	}
	if result.Scopes == nil {
		result.Scopes = []store.ScopeUsage{}
	}
	h.logger.Info("memory_admin_usage", "tenant", tenant, "result", "ok", "scopes", len(result.Scopes))
	writeJSON(w, http.StatusOK, result)
}

func (h *Handler) handlePurge(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxAdminBody))
	if err != nil {
		var mbe *http.MaxBytesError
		if errors.As(err, &mbe) {
			writeError(w, http.StatusRequestEntityTooLarge, "request body too large")
			return
		}
		writeError(w, http.StatusBadRequest, "invalid request body")
		return
	}
	var req purgeRequest
	dec := json.NewDecoder(bytes.NewReader(body))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid request")
		return
	}
	var trailing struct{}
	if err := dec.Decode(&trailing); err != io.EOF {
		writeError(w, http.StatusBadRequest, "invalid request")
		return
	}
	if req.Tenant == nil || strings.TrimSpace(*req.Tenant) == "" {
		writeError(w, http.StatusBadRequest, "tenant is required")
		return
	}
	agent, msg := optField("agent", req.Agent, nil)
	if msg != "" {
		writeError(w, http.StatusBadRequest, msg)
		return
	}
	aggregate, msg := optField("aggregate", req.Aggregate, auth.ValidateDNS1123Label)
	if msg != "" {
		writeError(w, http.StatusBadRequest, msg)
		return
	}
	collection, msg := optField("collection", req.Collection, auth.ValidateCollection)
	if msg != "" {
		writeError(w, http.StatusBadRequest, msg)
		return
	}
	filter := store.PurgeFilter{
		Tenant:     *req.Tenant,
		Agent:      agent,
		Aggregate:  aggregate,
		Collection: collection,
	}
	deleted, err := h.store.Purge(r.Context(), filter)
	if err != nil {
		h.logger.Error("memory_admin_purge_failed", "tenant", filter.Tenant, "error", err.Error())
		writeError(w, http.StatusServiceUnavailable, "storage unavailable")
		return
	}
	h.logger.Info("memory_admin_purge", "tenant", filter.Tenant, "agent", filter.Agent,
		"aggregate", filter.Aggregate, "collection", filter.Collection, "result", "ok", "deleted", deleted)
	writeJSON(w, http.StatusOK, map[string]int64{"deleted": deleted})
}
