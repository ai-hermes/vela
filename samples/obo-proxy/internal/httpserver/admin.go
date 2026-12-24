package httpserver

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"

	"github.com/ai-hermes/vela/samples/obo-proxy/internal/security"
	"github.com/ai-hermes/vela/samples/obo-proxy/internal/store"
)

const maxAdminBody = 1 << 20 // 1 MiB

type createProviderRequest struct {
	ID            string   `json:"id"`
	Tenant        string   `json:"tenant"`
	TokenEndpoint string   `json:"tokenEndpoint"`
	ClientID      string   `json:"clientId"`
	ClientSecret  string   `json:"clientSecret"`
	Scopes        []string `json:"scopes"`
	Agents        []string `json:"agents"`
}

type patchProviderRequest struct {
	ClientSecret *string   `json:"clientSecret"`
	Scopes       *[]string `json:"scopes"`
	Agents       *[]string `json:"agents"`
}

func decodeStrict(w http.ResponseWriter, r *http.Request, v any) error {
	r.Body = http.MaxBytesReader(w, r.Body, maxAdminBody)
	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields()
	if err := dec.Decode(v); err != nil {
		return err
	}
	// Reject trailing data (e.g. a second JSON value).
	if err := dec.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		return errors.New("unexpected trailing data")
	}
	return nil
}

func (s *server) handleCreateProvider(w http.ResponseWriter, r *http.Request) {
	var req createProviderRequest
	if err := decodeStrict(w, r, &req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid request body"})
		return
	}
	if req.ClientSecret == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "clientSecret is required"})
		return
	}
	if err := security.ValidateTokenEndpointURL(req.TokenEndpoint); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "tokenEndpoint must be an https URL"})
		return
	}

	if s.deps.KeyRing == nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "secret encryption unavailable"})
		return
	}
	version, ciphertext, err := s.deps.KeyRing.Encrypt([]byte(req.ClientSecret), security.ProviderAAD(req.Tenant, req.ID))
	if err != nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "secret encryption unavailable"})
		return
	}

	p := &store.Provider{
		ID: req.ID, Tenant: req.Tenant, TokenEndpoint: req.TokenEndpoint,
		ClientID: req.ClientID, SecretCipher: ciphertext, SecretVersion: version,
		Scopes: req.Scopes, Agents: req.Agents,
	}
	if err := store.ValidateProvider(p); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	if err := s.deps.Store.Create(r.Context(), p); err != nil {
		if errors.Is(err, store.ErrConflict) {
			writeJSON(w, http.StatusConflict, map[string]string{"error": "provider already exists"})
			return
		}
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "storage error"})
		return
	}
	writeJSON(w, http.StatusCreated, map[string]any{"provider": store.ViewOf(p)})
}

func (s *server) handlePatchProvider(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	var req patchProviderRequest
	if err := decodeStrict(w, r, &req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid request body"})
		return
	}
	if req.ClientSecret != nil && *req.ClientSecret == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "clientSecret must not be empty"})
		return
	}
	if req.Scopes != nil {
		for _, sc := range *req.Scopes {
			if sc == "" || containsSpace(sc) {
				writeJSON(w, http.StatusBadRequest, map[string]string{"error": "scopes must not contain whitespace or empty entries"})
				return
			}
		}
	}

	p, err := s.deps.Store.Update(r.Context(), id, func(p *store.Provider) (bool, error) {
		changed := false
		if req.ClientSecret != nil {
			if s.deps.KeyRing == nil {
				return false, errors.New("secret encryption unavailable")
			}
			version, ciphertext, err := s.deps.KeyRing.Encrypt(
				[]byte(*req.ClientSecret), security.ProviderAAD(p.Tenant, p.ID))
			if err != nil {
				return false, errors.New("secret encryption unavailable")
			}
			p.SecretCipher = ciphertext
			p.SecretVersion = version
			changed = true
		}
		if req.Scopes != nil {
			p.Scopes = *req.Scopes
			changed = true
		}
		if req.Agents != nil {
			for _, a := range *req.Agents {
				if err := store.ValidateAgent(a); err != nil {
					return false, err
				}
			}
			p.Agents = *req.Agents
			changed = true
		}
		return changed, nil
	})
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			writeJSON(w, http.StatusNotFound, map[string]string{"error": "provider not found"})
			return
		}
		if err.Error() == "secret encryption unavailable" {
			writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "secret encryption unavailable"})
			return
		}
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}

	// Any provider mutation (including secret/scopes/agents) invalidates its
	// cached upstream token.
	s.deps.Exchange.Invalidate(id)
	writeJSON(w, http.StatusOK, map[string]any{"provider": store.ViewOf(p)})
}

func (s *server) handleDeleteProvider(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	ok, err := s.deps.Store.Delete(r.Context(), id)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "storage error"})
		return
	}
	if !ok {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "provider not found"})
		return
	}
	s.deps.Exchange.Invalidate(id)
	w.WriteHeader(http.StatusNoContent)
}

func (s *server) handleListProviders(w http.ResponseWriter, r *http.Request) {
	tenant := r.URL.Query().Get("tenant")
	providers, err := s.deps.Store.List(r.Context(), tenant)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "storage error"})
		return
	}
	views := make([]store.View, 0, len(providers))
	for _, p := range providers {
		views = append(views, store.ViewOf(p))
	}
	writeJSON(w, http.StatusOK, map[string]any{"providers": views})
}

func (s *server) handleGetProvider(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	p, err := s.deps.Store.Get(r.Context(), id)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			writeJSON(w, http.StatusNotFound, map[string]string{"error": "provider not found"})
			return
		}
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "storage error"})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"provider": store.ViewOf(p)})
}

func (s *server) handleAudit(w http.ResponseWriter, r *http.Request) {
	tenant := r.URL.Query().Get("tenant")
	summary, err := s.deps.Store.AuditSummary(r.Context(), tenant)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "storage error"})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"tenant": tenant, "providers": summary})
}

func containsSpace(s string) bool {
	for _, r := range s {
		if r == ' ' || r == '\t' || r == '\n' || r == '\r' {
			return true
		}
	}
	return false
}
