package httpserver

import (
	"net/http"
	"strings"
)

const maxTokenBody = 64 << 10 // 64 KiB

// handleToken implements POST /token (RFC 8693,
// application/x-www-form-urlencoded).
func (s *server) handleToken(w http.ResponseWriter, r *http.Request) {
	ct := r.Header.Get("Content-Type")
	if idx := strings.Index(ct, ";"); idx >= 0 {
		ct = strings.TrimSpace(ct[:idx])
	}
	if !strings.EqualFold(ct, "application/x-www-form-urlencoded") {
		writeOAuthError(w, http.StatusBadRequest, "invalid_request", "content type must be application/x-www-form-urlencoded")
		return
	}

	r.Body = http.MaxBytesReader(w, r.Body, maxTokenBody)
	if err := r.ParseForm(); err != nil {
		writeOAuthError(w, http.StatusBadRequest, "invalid_request", "invalid form body")
		return
	}

	resp, xerr := s.deps.Exchange.Exchange(r.Context(), r.PostForm)
	if xerr != nil {
		writeOAuthError(w, xerr.Status, xerr.Code, xerr.Description)
		return
	}
	writeJSON(w, http.StatusOK, resp)
}
