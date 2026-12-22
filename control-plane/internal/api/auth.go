package api

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

const (
	tenantSessionCookie    = "vela_tenant_session"
	adminSessionCookie     = "vela_admin_session"
	csrfHeader             = "X-CSRF-Token"
	defaultSessionTTL      = 12 * time.Hour
	maxCredentialLength    = 512
	ctxAuthMode            = "vela.authMode"
	ctxSessionToken        = "vela.sessionToken"
	ctxResolvedBy          = "vela.resolvedBy"
	ctxPrincipal           = "vela.principal"
	authModeBearer         = "bearer"
	authModeCookie         = "cookie"
	auditEventLogin        = "session.login"
	auditEventLoginDenied  = "session.login_denied"
	auditEventLogout       = "session.logout"
	auditEventCSRFRejected = "csrf.rejected"
)

type SessionStore interface {
	AuthenticateCredential(context.Context, string) (domain.TenantCredential, error)
	CreateConsoleSession(context.Context, domain.ConsoleSessionInput) (domain.NewConsoleSession, error)
	GetTenantSession(context.Context, string) (domain.ConsoleSession, error)
	GetAdminSession(context.Context, string, string) (domain.ConsoleSession, error)
	RevokeConsoleSession(context.Context, uuid.UUID) error
	CleanupConsoleSessions(context.Context) error
}

type tenantSessionState struct {
	TenantID  string    `json:"tenantId"`
	CSRFToken string    `json:"csrfToken"`
	ExpiresAt time.Time `json:"expiresAt"`
}

type adminSessionState struct {
	CSRFToken string    `json:"csrfToken"`
	ExpiresAt time.Time `json:"expiresAt"`
}

type sessionStatusResponse struct {
	Tenant *tenantSessionState `json:"tenant"`
	Admin  *adminSessionState  `json:"admin"`
}

func (a API) sessionStore() SessionStore {
	if a.Sessions != nil {
		return a.Sessions
	}
	if sessions, ok := a.Store.(SessionStore); ok {
		return sessions
	}
	return nil
}

func (a API) sessionTTL() time.Duration {
	if a.SessionTTL > 0 {
		return a.SessionTTL
	}
	return defaultSessionTTL
}

func hashCredential(raw string) string {
	sum := sha256.Sum256([]byte(raw))
	return hex.EncodeToString(sum[:])
}

func (a API) auditLogger() *slog.Logger {
	if a.Logger != nil {
		return a.Logger
	}
	return slog.Default()
}

func (a API) logAudit(c *gin.Context, event, result, tenantID string, attrs ...any) {
	fields := []any{"audit", true, "audit_event", event, "audit_result", result}
	if tenantID != "" {
		fields = append(fields, "tenant_id", tenantID)
	}
	fields = append(fields, attrs...)
	a.auditLogger().InfoContext(c.Request.Context(), "audit", fields...)
}

func (a API) cookieSecure(c *gin.Context) bool {
	switch strings.ToLower(strings.TrimSpace(a.SessionCookieSecure)) {
	case "true":
		return true
	case "false":
		return false
	}
	if c.Request.TLS != nil {
		return true
	}
	proto := c.GetHeader("X-Forwarded-Proto")
	if comma := strings.IndexByte(proto, ','); comma >= 0 {
		proto = proto[:comma]
	}
	return strings.EqualFold(strings.TrimSpace(proto), "https")
}

func cookieMaxAge(ttl time.Duration) int {
	seconds := int(ttl / time.Second)
	if ttl%time.Second != 0 {
		seconds++
	}
	if seconds < 1 {
		seconds = 1
	}
	return seconds
}

func (a API) writeSessionCookie(c *gin.Context, name, value string, maxAge int) {
	http.SetCookie(c.Writer, &http.Cookie{
		Name: name, Value: value, Path: "/", MaxAge: maxAge,
		Expires:  time.Now().Add(time.Duration(maxAge) * time.Second),
		HttpOnly: true, SameSite: http.SameSiteLaxMode, Secure: a.cookieSecure(c),
	})
}

func (a API) clearSessionCookie(c *gin.Context, name string) {
	http.SetCookie(c.Writer, &http.Cookie{
		Name: name, Value: "", Path: "/", MaxAge: -1,
		HttpOnly: true, SameSite: http.SameSiteLaxMode, Secure: a.cookieSecure(c),
	})
}

func isWriteMethod(method string) bool {
	switch method {
	case http.MethodGet, http.MethodHead, http.MethodOptions:
		return false
	default:
		return true
	}
}

func validCSRF(c *gin.Context, session domain.ConsoleSession) bool {
	provided := c.GetHeader(csrfHeader)
	return provided != "" && constantEqual(provided, session.CSRFToken)
}

func (a API) tenantLogin(c *gin.Context) {
	var input struct {
		APIKey string `json:"apiKey"`
	}
	if decode(c, &input) != nil {
		a.logAudit(c, auditEventLoginDenied, "failure", "")
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid JSON"})
		return
	}
	sessions := a.sessionStore()
	if sessions == nil {
		a.logAudit(c, auditEventLoginDenied, "failure", "")
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "session authentication is unavailable"})
		return
	}
	if input.APIKey == "" || len(input.APIKey) > maxCredentialLength {
		a.logAudit(c, auditEventLoginDenied, "denied", "")
		c.JSON(http.StatusUnauthorized, gin.H{"error": "unauthorized"})
		return
	}
	credential, err := sessions.AuthenticateCredential(c.Request.Context(), input.APIKey)
	if errors.Is(err, pgx.ErrNoRows) {
		a.logAudit(c, auditEventLoginDenied, "denied", "")
		c.JSON(http.StatusUnauthorized, gin.H{"error": "unauthorized"})
		return
	}
	if err != nil {
		a.logAudit(c, auditEventLoginDenied, "failure", "")
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "authentication unavailable"})
		return
	}
	ttl := a.sessionTTL()
	created, err := sessions.CreateConsoleSession(c.Request.Context(), domain.ConsoleSessionInput{
		Kind: "tenant", TenantID: credential.TenantID, APIKeyID: &credential.APIKeyID, TTL: ttl,
	})
	if err != nil {
		a.logAudit(c, auditEventLoginDenied, "failure", credential.TenantID)
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "session could not be created"})
		return
	}
	_ = sessions.CleanupConsoleSessions(c.Request.Context())
	a.writeSessionCookie(c, tenantSessionCookie, created.Token, cookieMaxAge(ttl))
	a.logAudit(c, auditEventLogin, "success", credential.TenantID)
	c.JSON(http.StatusOK, gin.H{
		"kind": "tenant", "tenantId": credential.TenantID,
		"csrfToken": created.CSRFToken, "expiresAt": created.ExpiresAt,
	})
}

func (a API) adminLogin(c *gin.Context) {
	var input struct {
		AdminToken string `json:"adminToken"`
	}
	if decode(c, &input) != nil {
		a.logAudit(c, auditEventLoginDenied, "failure", "")
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid JSON"})
		return
	}
	if a.AdminToken == "" {
		a.logAudit(c, auditEventLoginDenied, "failure", "")
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "admin authentication is unavailable"})
		return
	}
	if input.AdminToken == "" || len(input.AdminToken) > maxCredentialLength ||
		!constantEqual(input.AdminToken, a.AdminToken) {
		a.logAudit(c, auditEventLoginDenied, "denied", "")
		c.JSON(http.StatusUnauthorized, gin.H{"error": "unauthorized"})
		return
	}
	sessions := a.sessionStore()
	if sessions == nil {
		a.logAudit(c, auditEventLoginDenied, "failure", "")
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "session authentication is unavailable"})
		return
	}
	ttl := a.sessionTTL()
	created, err := sessions.CreateConsoleSession(c.Request.Context(), domain.ConsoleSessionInput{
		Kind: "admin", CredentialHash: hashCredential(a.AdminToken), TTL: ttl,
	})
	if err != nil {
		a.logAudit(c, auditEventLoginDenied, "failure", "")
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "session could not be created"})
		return
	}
	_ = sessions.CleanupConsoleSessions(c.Request.Context())
	a.writeSessionCookie(c, adminSessionCookie, created.Token, cookieMaxAge(ttl))
	a.logAudit(c, auditEventLogin, "success", "")
	c.JSON(http.StatusOK, gin.H{
		"kind": "admin", "csrfToken": created.CSRFToken, "expiresAt": created.ExpiresAt,
	})
}

func (a API) sessionStatus(c *gin.Context) {
	c.Header("Cache-Control", "no-store")
	var response sessionStatusResponse
	sessions := a.sessionStore()
	if sessions == nil {
		if _, err := c.Cookie(tenantSessionCookie); err == nil {
			a.clearSessionCookie(c, tenantSessionCookie)
		}
		if _, err := c.Cookie(adminSessionCookie); err == nil {
			a.clearSessionCookie(c, adminSessionCookie)
		}
		c.JSON(http.StatusOK, response)
		return
	}
	if token, err := c.Cookie(tenantSessionCookie); err == nil && token != "" {
		session, sessionErr := sessions.GetTenantSession(c.Request.Context(), token)
		switch {
		case sessionErr == nil && session.TenantID != "":
			response.Tenant = &tenantSessionState{
				TenantID: session.TenantID, CSRFToken: session.CSRFToken, ExpiresAt: session.ExpiresAt,
			}
		case errors.Is(sessionErr, pgx.ErrNoRows):
			a.clearSessionCookie(c, tenantSessionCookie)
		}
	}
	if token, err := c.Cookie(adminSessionCookie); err == nil && token != "" {
		if a.AdminToken == "" {
			a.clearSessionCookie(c, adminSessionCookie)
		} else {
			session, sessionErr := sessions.GetAdminSession(c.Request.Context(), token, hashCredential(a.AdminToken))
			switch {
			case sessionErr == nil:
				response.Admin = &adminSessionState{CSRFToken: session.CSRFToken, ExpiresAt: session.ExpiresAt}
			case errors.Is(sessionErr, pgx.ErrNoRows):
				a.clearSessionCookie(c, adminSessionCookie)
			}
		}
	}
	c.JSON(http.StatusOK, response)
}

func (a API) logout(c *gin.Context) {
	scope := "all"
	if c.Request.Body != nil && c.Request.ContentLength != 0 {
		var input struct {
			Scope string `json:"scope"`
		}
		err := decode(c, &input)
		if err != nil && !errors.Is(err, io.EOF) {
			a.logAudit(c, auditEventLogout, "failure", "")
			c.JSON(http.StatusBadRequest, gin.H{"error": "invalid JSON"})
			return
		}
		if err == nil {
			switch input.Scope {
			case "", "all":
			case "tenant", "admin":
				scope = input.Scope
			default:
				a.logAudit(c, auditEventLogout, "failure", "")
				c.JSON(http.StatusBadRequest, gin.H{"error": "invalid scope"})
				return
			}
		}
	}
	sessions := a.sessionStore()
	var tenantSession *domain.ConsoleSession
	var adminSession *domain.ConsoleSession
	if sessions != nil {
		if scope == "tenant" || scope == "all" {
			if token, err := c.Cookie(tenantSessionCookie); err == nil && token != "" {
				if session, err := sessions.GetTenantSession(c.Request.Context(), token); err == nil {
					tenantSession = &session
				}
			}
		}
		if scope == "admin" || scope == "all" {
			if token, err := c.Cookie(adminSessionCookie); err == nil && token != "" && a.AdminToken != "" {
				if session, err := sessions.GetAdminSession(c.Request.Context(), token, hashCredential(a.AdminToken)); err == nil {
					adminSession = &session
				}
			}
		}
	}
	if tenantSession != nil || adminSession != nil {
		provided := c.GetHeader(csrfHeader)
		matched := false
		for _, session := range []*domain.ConsoleSession{tenantSession, adminSession} {
			if session == nil {
				continue
			}
			if provided != "" && constantEqual(provided, session.CSRFToken) {
				matched = true
				break
			}
		}
		if !matched {
			tenantID := ""
			if tenantSession != nil {
				tenantID = tenantSession.TenantID
			}
			a.logAudit(c, auditEventCSRFRejected, "denied", tenantID, "scope", scope)
			c.JSON(http.StatusForbidden, gin.H{"error": "invalid csrf token"})
			return
		}
	}
	if sessions != nil {
		if tenantSession != nil {
			_ = sessions.RevokeConsoleSession(c.Request.Context(), tenantSession.ID)
		}
		if adminSession != nil {
			_ = sessions.RevokeConsoleSession(c.Request.Context(), adminSession.ID)
		}
		_ = sessions.CleanupConsoleSessions(c.Request.Context())
	}
	if scope == "tenant" || scope == "all" {
		a.clearSessionCookie(c, tenantSessionCookie)
	}
	if scope == "admin" || scope == "all" {
		a.clearSessionCookie(c, adminSessionCookie)
	}
	tenantID := ""
	if tenantSession != nil {
		tenantID = tenantSession.TenantID
	}
	a.logAudit(c, auditEventLogout, "success", tenantID, "scope", scope)
	c.Status(http.StatusNoContent)
}
