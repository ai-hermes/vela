//go:build integration

package integration

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/api"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/ai-hermes/vela/control-plane/internal/store"
	"github.com/ai-hermes/vela/control-plane/migrations"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

type authEnv struct {
	ctx    context.Context
	db     *store.Store
	conn   *pgx.Conn
	server *httptest.Server
}

func newAuthEnv(t *testing.T, configure func(*api.API)) *authEnv {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	t.Cleanup(cancel)
	resetInfrastructure(t, ctx)
	db, err := store.Open(ctx, testDatabaseURL)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(db.Close)
	if err := db.MigrateWithBootstrap(ctx, testBootstrap()); err != nil {
		t.Fatal(err)
	}
	if err := db.CheckSchema(ctx); err != nil {
		t.Fatal(err)
	}
	seedTestAPIKey(t, ctx)
	conn, err := pgx.Connect(ctx, testDatabaseURL)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close(context.Background()) })
	instance := api.API{
		Store: db, Health: db, AdminToken: adminToken, Prober: fakeProber{},
		EventPollInterval: 10 * time.Millisecond, HeartbeatInterval: time.Hour,
		SessionTTL: 12 * time.Hour,
	}
	if configure != nil {
		configure(&instance)
	}
	server := httptest.NewServer(instance.Router())
	t.Cleanup(server.Close)
	return &authEnv{ctx: ctx, db: db, conn: conn, server: server}
}

type authResponse struct {
	status  int
	cookies []*http.Cookie
	body    []byte
}

func authRequest(t *testing.T, client *http.Client, method, url string, body any, headers map[string]string) authResponse {
	t.Helper()
	var reader io.Reader
	if body != nil {
		switch value := body.(type) {
		case string:
			reader = strings.NewReader(value)
		default:
			raw, err := json.Marshal(body)
			if err != nil {
				t.Fatal(err)
			}
			reader = bytes.NewReader(raw)
		}
	}
	req, err := http.NewRequest(method, url, reader)
	if err != nil {
		t.Fatal(err)
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	for key, value := range headers {
		req.Header.Set(key, value)
	}
	if client == nil {
		client = http.DefaultClient
	}
	res, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	data, err := io.ReadAll(res.Body)
	if err != nil {
		t.Fatal(err)
	}
	return authResponse{status: res.StatusCode, cookies: res.Cookies(), body: data}
}

func findAuthCookie(cookies []*http.Cookie, name string) *http.Cookie {
	for _, cookie := range cookies {
		if cookie.Name == name {
			return cookie
		}
	}
	return nil
}

func authCookieHeader(cookies ...*http.Cookie) string {
	parts := make([]string, 0, len(cookies))
	for _, cookie := range cookies {
		if cookie != nil {
			parts = append(parts, cookie.Name+"="+cookie.Value)
		}
	}
	return strings.Join(parts, "; ")
}

func assertSessionCookie(t *testing.T, cookie *http.Cookie, wantSecure bool) {
	t.Helper()
	if cookie == nil {
		t.Fatal("missing session cookie")
	}
	if cookie.Value == "" {
		t.Fatal("session cookie has empty value")
	}
	if !cookie.HttpOnly {
		t.Fatal("session cookie must be HttpOnly")
	}
	if cookie.Path != "/" {
		t.Fatalf("session cookie path = %q, want /", cookie.Path)
	}
	if cookie.SameSite != http.SameSiteLaxMode {
		t.Fatalf("session cookie SameSite = %v, want Lax", cookie.SameSite)
	}
	if cookie.Secure != wantSecure {
		t.Fatalf("session cookie Secure = %v, want %v", cookie.Secure, wantSecure)
	}
	if cookie.MaxAge <= 0 {
		t.Fatalf("session cookie MaxAge = %d, want > 0", cookie.MaxAge)
	}
}

type tenantLoginResponse struct {
	Kind      string    `json:"kind"`
	TenantID  string    `json:"tenantId"`
	CSRFToken string    `json:"csrfToken"`
	ExpiresAt time.Time `json:"expiresAt"`
}

type adminLoginResponse struct {
	Kind      string    `json:"kind"`
	CSRFToken string    `json:"csrfToken"`
	ExpiresAt time.Time `json:"expiresAt"`
}

type sessionStatusResponse struct {
	Tenant *struct {
		TenantID  string    `json:"tenantId"`
		CSRFToken string    `json:"csrfToken"`
		ExpiresAt time.Time `json:"expiresAt"`
	} `json:"tenant"`
	Admin *struct {
		CSRFToken string    `json:"csrfToken"`
		ExpiresAt time.Time `json:"expiresAt"`
	} `json:"admin"`
}

func loginTenant(t *testing.T, baseURL, apiKey string) (*http.Cookie, tenantLoginResponse) {
	t.Helper()
	res := authRequest(t, nil, http.MethodPost, baseURL+"/auth/tenant/login",
		map[string]string{"apiKey": apiKey}, nil)
	if res.status != http.StatusOK {
		t.Fatalf("tenant login status=%d body=%s", res.status, res.body)
	}
	var body tenantLoginResponse
	if err := json.Unmarshal(res.body, &body); err != nil {
		t.Fatal(err)
	}
	cookie := findAuthCookie(res.cookies, "vela_tenant_session")
	if cookie == nil {
		t.Fatal("tenant login did not set vela_tenant_session")
	}
	return cookie, body
}

func loginAdmin(t *testing.T, baseURL, adminTokenValue string) (*http.Cookie, adminLoginResponse) {
	t.Helper()
	res := authRequest(t, nil, http.MethodPost, baseURL+"/auth/admin/login",
		map[string]string{"adminToken": adminTokenValue}, nil)
	if res.status != http.StatusOK {
		t.Fatalf("admin login status=%d body=%s", res.status, res.body)
	}
	var body adminLoginResponse
	if err := json.Unmarshal(res.body, &body); err != nil {
		t.Fatal(err)
	}
	cookie := findAuthCookie(res.cookies, "vela_admin_session")
	if cookie == nil {
		t.Fatal("admin login did not set vela_admin_session")
	}
	return cookie, body
}

func assertErrorBody(t *testing.T, res authResponse, want string) {
	t.Helper()
	var payload struct {
		Error string `json:"error"`
	}
	if err := json.Unmarshal(res.body, &payload); err != nil {
		t.Fatalf("error body is not JSON: %s", res.body)
	}
	if payload.Error != want {
		t.Fatalf("error = %q, want %q (body=%s)", payload.Error, want, res.body)
	}
}

func TestAuthTenantSessionCookieCSRFLogout(t *testing.T) {
	env := newAuthEnv(t, nil)
	agentID, err := env.db.DefaultAgent(env.ctx, "integration")
	if err != nil {
		t.Fatal(err)
	}
	cookie, login := loginTenant(t, env.server.URL, testAPIToken)
	if login.Kind != "tenant" || login.TenantID != "integration" || login.CSRFToken == "" || login.ExpiresAt.IsZero() {
		t.Fatalf("tenant login response = %+v", login)
	}
	assertSessionCookie(t, cookie, false)

	cookieOnly := map[string]string{"Cookie": authCookieHeader(cookie)}
	res := authRequest(t, nil, http.MethodGet, env.server.URL+"/v1/agents", nil, cookieOnly)
	if res.status != http.StatusOK {
		t.Fatalf("GET /v1/agents with cookie status=%d body=%s", res.status, res.body)
	}

	requestPath := "/v1/agents/" + agentID.String() + "/requests"
	requestBody := map[string]string{"requestId": "cookie-req", "prompt": "hello"}
	res = authRequest(t, nil, http.MethodPost, env.server.URL+requestPath, requestBody, cookieOnly)
	if res.status != http.StatusForbidden {
		t.Fatalf("write without CSRF status=%d body=%s", res.status, res.body)
	}
	assertErrorBody(t, res, "invalid csrf token")

	wrongCSRF := map[string]string{"Cookie": authCookieHeader(cookie), "X-CSRF-Token": "wrong"}
	res = authRequest(t, nil, http.MethodPost, env.server.URL+requestPath, requestBody, wrongCSRF)
	if res.status != http.StatusForbidden {
		t.Fatalf("write with wrong CSRF status=%d body=%s", res.status, res.body)
	}
	validCSRF := map[string]string{"Cookie": authCookieHeader(cookie), "X-CSRF-Token": login.CSRFToken}
	res = authRequest(t, nil, http.MethodPost, env.server.URL+requestPath, requestBody, validCSRF)
	if res.status != http.StatusAccepted {
		t.Fatalf("write with CSRF status=%d body=%s", res.status, res.body)
	}

	res = authRequest(t, nil, http.MethodGet, env.server.URL+"/auth/session", nil, cookieOnly)
	if res.status != http.StatusOK {
		t.Fatalf("GET /auth/session status=%d", res.status)
	}
	var status sessionStatusResponse
	if err := json.Unmarshal(res.body, &status); err != nil {
		t.Fatal(err)
	}
	if status.Tenant == nil || status.Tenant.TenantID != "integration" ||
		status.Tenant.CSRFToken != login.CSRFToken || status.Admin != nil {
		t.Fatalf("auth/session = %s", res.body)
	}

	logoutBody := map[string]string{"scope": "tenant"}
	res = authRequest(t, nil, http.MethodPost, env.server.URL+"/auth/logout", logoutBody, cookieOnly)
	if res.status != http.StatusForbidden {
		t.Fatalf("logout without CSRF status=%d body=%s", res.status, res.body)
	}
	res = authRequest(t, nil, http.MethodPost, env.server.URL+"/auth/logout", logoutBody, map[string]string{
		"Cookie": authCookieHeader(cookie), "X-CSRF-Token": login.CSRFToken,
	})
	if res.status != http.StatusNoContent {
		t.Fatalf("logout status=%d body=%s", res.status, res.body)
	}
	cleared := findAuthCookie(res.cookies, "vela_tenant_session")
	if cleared == nil || cleared.MaxAge > 0 {
		t.Fatalf("logout did not clear tenant cookie: %#v", cleared)
	}
	res = authRequest(t, nil, http.MethodGet, env.server.URL+"/v1/agents", nil, cookieOnly)
	if res.status != http.StatusUnauthorized {
		t.Fatalf("GET after logout status=%d body=%s", res.status, res.body)
	}
	assertErrorBody(t, res, "unauthorized")
	if findAuthCookie(res.cookies, "vela_tenant_session") == nil {
		t.Fatal("invalid cookie was not cleared")
	}
	res = authRequest(t, nil, http.MethodGet, env.server.URL+"/auth/session", nil, cookieOnly)
	if err := json.Unmarshal(res.body, &status); err != nil {
		t.Fatal(err)
	}
	if status.Tenant != nil || status.Admin != nil {
		t.Fatalf("auth/session after logout = %s", res.body)
	}
	var revoked int
	if err := env.conn.QueryRow(env.ctx,
		`SELECT count(*) FROM vela.console_sessions WHERE kind='tenant' AND revoked_at IS NOT NULL`).Scan(&revoked); err != nil {
		t.Fatal(err)
	}
	if revoked == 0 {
		t.Fatal("logout did not revoke the session row")
	}
}

func TestAuthAdminSessionCSRFAndScopeIsolation(t *testing.T) {
	env := newAuthEnv(t, nil)
	res := authRequest(t, nil, http.MethodPost, env.server.URL+"/auth/admin/login",
		map[string]string{"adminToken": "wrong-admin-token"}, nil)
	if res.status != http.StatusUnauthorized {
		t.Fatalf("wrong admin login status=%d body=%s", res.status, res.body)
	}
	assertErrorBody(t, res, "unauthorized")

	adminCookie, adminLogin := loginAdmin(t, env.server.URL, adminToken)
	if adminLogin.Kind != "admin" || adminLogin.CSRFToken == "" || adminLogin.ExpiresAt.IsZero() {
		t.Fatalf("admin login response = %+v", adminLogin)
	}
	assertSessionCookie(t, adminCookie, false)

	adminCookieOnly := map[string]string{"Cookie": authCookieHeader(adminCookie)}
	res = authRequest(t, nil, http.MethodGet, env.server.URL+"/admin/v1/tenants", nil, adminCookieOnly)
	if res.status != http.StatusOK {
		t.Fatalf("admin GET with cookie status=%d body=%s", res.status, res.body)
	}
	res = authRequest(t, nil, http.MethodPost, env.server.URL+"/admin/v1/tenants",
		map[string]string{"id": "team-a"}, adminCookieOnly)
	if res.status != http.StatusForbidden {
		t.Fatalf("admin write without CSRF status=%d body=%s", res.status, res.body)
	}
	res = authRequest(t, nil, http.MethodPost, env.server.URL+"/admin/v1/tenants",
		map[string]string{"id": "team-a"}, map[string]string{
			"Cookie": authCookieHeader(adminCookie), "X-CSRF-Token": adminLogin.CSRFToken,
		})
	if res.status != http.StatusCreated {
		t.Fatalf("admin write with CSRF status=%d body=%s", res.status, res.body)
	}

	tenantCookie, tenantLogin := loginTenant(t, env.server.URL, testAPIToken)
	// Tenant cookie cannot access admin endpoints.
	res = authRequest(t, nil, http.MethodGet, env.server.URL+"/admin/v1/tenants", nil,
		map[string]string{"Cookie": authCookieHeader(tenantCookie)})
	if res.status != http.StatusUnauthorized {
		t.Fatalf("tenant cookie on admin API status=%d body=%s", res.status, res.body)
	}
	// Admin cookie cannot access tenant endpoints.
	res = authRequest(t, nil, http.MethodGet, env.server.URL+"/v1/agents", nil, adminCookieOnly)
	if res.status != http.StatusUnauthorized {
		t.Fatalf("admin cookie on tenant API status=%d body=%s", res.status, res.body)
	}

	both := map[string]string{"Cookie": authCookieHeader(tenantCookie, adminCookie)}
	res = authRequest(t, nil, http.MethodGet, env.server.URL+"/auth/session", nil, both)
	if res.status != http.StatusOK {
		t.Fatalf("GET /auth/session status=%d", res.status)
	}
	var status sessionStatusResponse
	if err := json.Unmarshal(res.body, &status); err != nil {
		t.Fatal(err)
	}
	if status.Tenant == nil || status.Admin == nil ||
		status.Tenant.CSRFToken != tenantLogin.CSRFToken ||
		status.Admin.CSRFToken != adminLogin.CSRFToken {
		t.Fatalf("auth/session with both cookies = %s", res.body)
	}
	res = authRequest(t, nil, http.MethodGet, env.server.URL+"/v1/agents", nil, both)
	if res.status != http.StatusOK {
		t.Fatalf("tenant API with both cookies status=%d body=%s", res.status, res.body)
	}
	res = authRequest(t, nil, http.MethodGet, env.server.URL+"/admin/v1/tenants", nil, both)
	if res.status != http.StatusOK {
		t.Fatalf("admin API with both cookies status=%d body=%s", res.status, res.body)
	}

	// Admin-scoped logout requires the admin session CSRF token.
	res = authRequest(t, nil, http.MethodPost, env.server.URL+"/auth/logout",
		map[string]string{"scope": "admin"}, map[string]string{
			"Cookie": authCookieHeader(tenantCookie, adminCookie), "X-CSRF-Token": tenantLogin.CSRFToken,
		})
	if res.status != http.StatusForbidden {
		t.Fatalf("admin logout with tenant CSRF status=%d body=%s", res.status, res.body)
	}
	res = authRequest(t, nil, http.MethodPost, env.server.URL+"/auth/logout",
		map[string]string{"scope": "admin"}, map[string]string{
			"Cookie": authCookieHeader(tenantCookie, adminCookie), "X-CSRF-Token": adminLogin.CSRFToken,
		})
	if res.status != http.StatusNoContent {
		t.Fatalf("admin logout status=%d body=%s", res.status, res.body)
	}
	res = authRequest(t, nil, http.MethodGet, env.server.URL+"/admin/v1/tenants", nil, adminCookieOnly)
	if res.status != http.StatusUnauthorized {
		t.Fatalf("admin cookie after logout status=%d body=%s", res.status, res.body)
	}
	res = authRequest(t, nil, http.MethodGet, env.server.URL+"/v1/agents", nil,
		map[string]string{"Cookie": authCookieHeader(tenantCookie)})
	if res.status != http.StatusOK {
		t.Fatalf("tenant cookie should remain valid after admin logout: status=%d body=%s", res.status, res.body)
	}
}

func TestAuthLogoutScopesAndIdempotency(t *testing.T) {
	env := newAuthEnv(t, nil)
	res := authRequest(t, nil, http.MethodPost, env.server.URL+"/auth/logout", nil, nil)
	if res.status != http.StatusNoContent {
		t.Fatalf("logout without session status=%d body=%s", res.status, res.body)
	}
	res = authRequest(t, nil, http.MethodPost, env.server.URL+"/auth/logout",
		map[string]string{"scope": "bogus"}, nil)
	if res.status != http.StatusBadRequest {
		t.Fatalf("logout invalid scope status=%d body=%s", res.status, res.body)
	}
	assertErrorBody(t, res, "invalid scope")

	tenantCookie, tenantLogin := loginTenant(t, env.server.URL, testAPIToken)
	adminCookie, adminLogin := loginAdmin(t, env.server.URL, adminToken)
	both := map[string]string{"Cookie": authCookieHeader(tenantCookie, adminCookie)}
	res = authRequest(t, nil, http.MethodPost, env.server.URL+"/auth/logout",
		map[string]string{"scope": "all"}, both)
	if res.status != http.StatusForbidden {
		t.Fatalf("logout all without CSRF status=%d body=%s", res.status, res.body)
	}
	// Logout all accepts either valid session's CSRF token.
	res = authRequest(t, nil, http.MethodPost, env.server.URL+"/auth/logout",
		map[string]string{"scope": "all"}, map[string]string{
			"Cookie": authCookieHeader(tenantCookie, adminCookie), "X-CSRF-Token": adminLogin.CSRFToken,
		})
	if res.status != http.StatusNoContent {
		t.Fatalf("logout all status=%d body=%s", res.status, res.body)
	}
	if findAuthCookie(res.cookies, "vela_tenant_session") == nil ||
		findAuthCookie(res.cookies, "vela_admin_session") == nil {
		t.Fatal("logout all did not clear both cookies")
	}
	res = authRequest(t, nil, http.MethodGet, env.server.URL+"/v1/agents", nil,
		map[string]string{"Cookie": authCookieHeader(tenantCookie)})
	if res.status != http.StatusUnauthorized {
		t.Fatalf("tenant cookie after logout all status=%d", res.status)
	}
	res = authRequest(t, nil, http.MethodGet, env.server.URL+"/admin/v1/tenants", nil,
		map[string]string{"Cookie": authCookieHeader(adminCookie)})
	if res.status != http.StatusUnauthorized {
		t.Fatalf("admin cookie after logout all status=%d", res.status)
	}

	// Tenant-scoped logout leaves admin valid, and default (no body) logs out all.
	tenantCookie, tenantLogin = loginTenant(t, env.server.URL, testAPIToken)
	adminCookie, _ = loginAdmin(t, env.server.URL, adminToken)
	res = authRequest(t, nil, http.MethodPost, env.server.URL+"/auth/logout",
		map[string]string{"scope": "tenant"}, map[string]string{
			"Cookie": authCookieHeader(tenantCookie, adminCookie), "X-CSRF-Token": tenantLogin.CSRFToken,
		})
	if res.status != http.StatusNoContent {
		t.Fatalf("tenant logout status=%d body=%s", res.status, res.body)
	}
	res = authRequest(t, nil, http.MethodGet, env.server.URL+"/admin/v1/tenants", nil,
		map[string]string{"Cookie": authCookieHeader(adminCookie)})
	if res.status != http.StatusOK {
		t.Fatalf("admin cookie after tenant logout status=%d body=%s", res.status, res.body)
	}

	tenantCookie, tenantLogin = loginTenant(t, env.server.URL, testAPIToken)
	res = authRequest(t, nil, http.MethodPost, env.server.URL+"/auth/logout", nil, map[string]string{
		"Cookie": authCookieHeader(tenantCookie, adminCookie), "X-CSRF-Token": tenantLogin.CSRFToken,
	})
	if res.status != http.StatusNoContent {
		t.Fatalf("default logout status=%d body=%s", res.status, res.body)
	}
	res = authRequest(t, nil, http.MethodGet, env.server.URL+"/admin/v1/tenants", nil,
		map[string]string{"Cookie": authCookieHeader(adminCookie)})
	if res.status != http.StatusUnauthorized {
		t.Fatalf("admin cookie after default logout status=%d", res.status)
	}
}

func TestAuthLoginValidationAndUnavailableModes(t *testing.T) {
	env := newAuthEnv(t, nil)
	res := authRequest(t, nil, http.MethodPost, env.server.URL+"/auth/tenant/login",
		map[string]string{"apiKey": "nope"}, nil)
	if res.status != http.StatusUnauthorized {
		t.Fatalf("unknown tenant key status=%d body=%s", res.status, res.body)
	}
	assertErrorBody(t, res, "unauthorized")

	for _, body := range []string{
		`{"apiKey":"x","unknown":true}`,
		`{`,
		`{"apiKey":"x"} {"apiKey":"y"}`,
	} {
		res = authRequest(t, nil, http.MethodPost, env.server.URL+"/auth/tenant/login", body, nil)
		if res.status != http.StatusBadRequest {
			t.Fatalf("malformed tenant login %q status=%d body=%s", body, res.status, res.body)
		}
		assertErrorBody(t, res, "invalid JSON")
	}
	for _, body := range []map[string]string{
		{},
		{"apiKey": ""},
		{"apiKey": strings.Repeat("a", 513)},
	} {
		res = authRequest(t, nil, http.MethodPost, env.server.URL+"/auth/tenant/login", body, nil)
		if res.status != http.StatusUnauthorized {
			t.Fatalf("invalid tenant key %+v status=%d body=%s", body, res.status, res.body)
		}
		assertErrorBody(t, res, "unauthorized")
	}

	res = authRequest(t, nil, http.MethodPost, env.server.URL+"/auth/admin/login",
		`{"adminToken":"x","unknown":true}`, nil)
	if res.status != http.StatusBadRequest {
		t.Fatalf("unknown field admin login status=%d body=%s", res.status, res.body)
	}
	assertErrorBody(t, res, "invalid JSON")
	res = authRequest(t, nil, http.MethodPost, env.server.URL+"/auth/admin/login",
		map[string]string{"adminToken": "wrong"}, nil)
	if res.status != http.StatusUnauthorized {
		t.Fatalf("wrong admin token status=%d body=%s", res.status, res.body)
	}

	// Admin auth unavailable when no admin token is configured.
	envNoAdmin := newAuthEnv(t, func(a *api.API) { a.AdminToken = "" })
	res = authRequest(t, nil, http.MethodPost, envNoAdmin.server.URL+"/auth/admin/login",
		map[string]string{"adminToken": "anything"}, nil)
	if res.status != http.StatusServiceUnavailable {
		t.Fatalf("unconfigured admin login status=%d body=%s", res.status, res.body)
	}
	assertErrorBody(t, res, "admin authentication is unavailable")

	// Session store unavailable: cookie login returns 503, bearer keeps working.
	envNoSessions := newAuthEnv(t, func(a *api.API) {
		a.Sessions = nil
		a.Store = authRequestStoreOnly{RequestStore: a.Store}
	})
	res = authRequest(t, nil, http.MethodPost, envNoSessions.server.URL+"/auth/tenant/login",
		map[string]string{"apiKey": testAPIToken}, nil)
	if res.status != http.StatusServiceUnavailable {
		t.Fatalf("login without session store status=%d body=%s", res.status, res.body)
	}
	res = authRequest(t, nil, http.MethodGet, envNoSessions.server.URL+"/v1/agents", nil,
		map[string]string{"Authorization": "Bearer " + testAPIToken})
	if res.status != http.StatusOK {
		t.Fatalf("bearer without session store status=%d body=%s", res.status, res.body)
	}
	res = authRequest(t, nil, http.MethodGet, envNoSessions.server.URL+"/auth/session", nil, nil)
	if res.status != http.StatusOK || !strings.Contains(string(res.body), `"tenant":null`) {
		t.Fatalf("auth/session without session store status=%d body=%s", res.status, res.body)
	}
}

type authRequestStoreOnly struct {
	api.RequestStore
}

func TestAuthSessionExpiryRevocationAndAdminRotation(t *testing.T) {
	env := newAuthEnv(t, nil)
	cookie, _ := loginTenant(t, env.server.URL, testAPIToken)
	if _, err := env.conn.Exec(env.ctx,
		`UPDATE vela.console_sessions SET expires_at = clock_timestamp() - interval '1 second' WHERE kind='tenant'`); err != nil {
		t.Fatal(err)
	}
	res := authRequest(t, nil, http.MethodGet, env.server.URL+"/v1/agents", nil,
		map[string]string{"Cookie": authCookieHeader(cookie)})
	if res.status != http.StatusUnauthorized {
		t.Fatalf("expired session status=%d body=%s", res.status, res.body)
	}
	if findAuthCookie(res.cookies, "vela_tenant_session") == nil {
		t.Fatal("expired session cookie was not cleared")
	}
	res = authRequest(t, nil, http.MethodGet, env.server.URL+"/auth/session", nil,
		map[string]string{"Cookie": authCookieHeader(cookie)})
	if !strings.Contains(string(res.body), `"tenant":null`) {
		t.Fatalf("expired session still in auth/session: %s", res.body)
	}

	cookie, _ = loginTenant(t, env.server.URL, testAPIToken)
	var keyID uuid.UUID
	if err := env.conn.QueryRow(env.ctx,
		`SELECT id FROM vela.tenant_api_keys WHERE key_hash=$1`,
		domain.HashPrompt(testAPIToken)).Scan(&keyID); err != nil {
		t.Fatal(err)
	}
	res = authRequest(t, nil, http.MethodDelete,
		env.server.URL+"/admin/v1/tenants/integration/api-keys/"+keyID.String(),
		nil, map[string]string{"Authorization": "Bearer " + adminToken})
	if res.status != http.StatusNoContent {
		t.Fatalf("revoke key status=%d body=%s", res.status, res.body)
	}
	res = authRequest(t, nil, http.MethodGet, env.server.URL+"/v1/agents", nil,
		map[string]string{"Cookie": authCookieHeader(cookie)})
	if res.status != http.StatusUnauthorized {
		t.Fatalf("session after key revocation status=%d body=%s", res.status, res.body)
	}
	res = authRequest(t, nil, http.MethodPost, env.server.URL+"/auth/tenant/login",
		map[string]string{"apiKey": testAPIToken}, nil)
	if res.status != http.StatusUnauthorized {
		t.Fatalf("login with revoked key status=%d body=%s", res.status, res.body)
	}

	// Rotating the admin token invalidates existing admin sessions.
	adminCookie, _ := loginAdmin(t, env.server.URL, adminToken)
	rotatedToken := "rotated-integration-admin-token-32chars"
	rotatedServer := httptest.NewServer(api.API{
		Store: env.db, Health: env.db, AdminToken: rotatedToken, SessionTTL: 12 * time.Hour,
	}.Router())
	defer rotatedServer.Close()
	res = authRequest(t, nil, http.MethodGet, rotatedServer.URL+"/admin/v1/tenants", nil,
		map[string]string{"Cookie": authCookieHeader(adminCookie)})
	if res.status != http.StatusUnauthorized {
		t.Fatalf("old admin session after rotation status=%d body=%s", res.status, res.body)
	}
	res = authRequest(t, nil, http.MethodPost, rotatedServer.URL+"/auth/admin/login",
		map[string]string{"adminToken": adminToken}, nil)
	if res.status != http.StatusUnauthorized {
		t.Fatalf("old admin token login status=%d body=%s", res.status, res.body)
	}
	newCookie, _ := loginAdmin(t, rotatedServer.URL, rotatedToken)
	res = authRequest(t, nil, http.MethodGet, rotatedServer.URL+"/admin/v1/tenants", nil,
		map[string]string{"Cookie": authCookieHeader(newCookie)})
	if res.status != http.StatusOK {
		t.Fatalf("rotated admin session status=%d body=%s", res.status, res.body)
	}
}

func TestAuthSessionCookieSecureModes(t *testing.T) {
	t.Run("auto_forwarded_proto", func(t *testing.T) {
		env := newAuthEnv(t, nil)
		res := authRequest(t, nil, http.MethodPost, env.server.URL+"/auth/tenant/login",
			map[string]string{"apiKey": testAPIToken}, map[string]string{"X-Forwarded-Proto": "https"})
		if res.status != http.StatusOK {
			t.Fatalf("login status=%d body=%s", res.status, res.body)
		}
		assertSessionCookie(t, findAuthCookie(res.cookies, "vela_tenant_session"), true)
	})
	t.Run("auto_plain_http", func(t *testing.T) {
		env := newAuthEnv(t, nil)
		cookie, _ := loginTenant(t, env.server.URL, testAPIToken)
		assertSessionCookie(t, cookie, false)
	})
	t.Run("explicit_true", func(t *testing.T) {
		env := newAuthEnv(t, func(a *api.API) { a.SessionCookieSecure = "true" })
		cookie, _ := loginTenant(t, env.server.URL, testAPIToken)
		assertSessionCookie(t, cookie, true)
	})
	t.Run("explicit_false_overrides_header", func(t *testing.T) {
		env := newAuthEnv(t, func(a *api.API) { a.SessionCookieSecure = "false" })
		res := authRequest(t, nil, http.MethodPost, env.server.URL+"/auth/tenant/login",
			map[string]string{"apiKey": testAPIToken}, map[string]string{"X-Forwarded-Proto": "https"})
		if res.status != http.StatusOK {
			t.Fatalf("login status=%d body=%s", res.status, res.body)
		}
		assertSessionCookie(t, findAuthCookie(res.cookies, "vela_tenant_session"), false)
	})
	t.Run("auto_tls", func(t *testing.T) {
		env := newAuthEnv(t, nil)
		tlsServer := httptest.NewTLSServer(api.API{
			Store: env.db, Health: env.db, AdminToken: adminToken, SessionTTL: 12 * time.Hour,
		}.Router())
		defer tlsServer.Close()
		res := authRequest(t, tlsServer.Client(), http.MethodPost, tlsServer.URL+"/auth/tenant/login",
			map[string]string{"apiKey": testAPIToken}, nil)
		if res.status != http.StatusOK {
			t.Fatalf("TLS login status=%d body=%s", res.status, res.body)
		}
		assertSessionCookie(t, findAuthCookie(res.cookies, "vela_tenant_session"), true)
	})
}

func TestAuthSSECookieSessionAndRevocation(t *testing.T) {
	env := newAuthEnv(t, nil)
	agentID, err := env.db.DefaultAgent(env.ctx, "integration")
	if err != nil {
		t.Fatal(err)
	}
	request, created, err := env.db.CreateRequest(env.ctx, "integration", agentID, "cookie-sse", "default", "hello")
	if err != nil || !created {
		t.Fatalf("create request: created=%v err=%v", created, err)
	}
	cookie, _ := loginTenant(t, env.server.URL, testAPIToken)
	streamCtx, cancel := context.WithCancel(env.ctx)
	defer cancel()
	httpRequest, err := http.NewRequestWithContext(streamCtx, http.MethodGet,
		env.server.URL+"/v1/requests/"+request.ID.String()+"/events", nil)
	if err != nil {
		t.Fatal(err)
	}
	httpRequest.Header.Set("Cookie", authCookieHeader(cookie))
	response, err := http.DefaultClient.Do(httpRequest)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(response.Body)
		t.Fatalf("cookie SSE status=%d body=%s", response.StatusCode, body)
	}
	lines := make(chan string, 256)
	go func() {
		defer close(lines)
		scanner := bufio.NewScanner(response.Body)
		for scanner.Scan() {
			lines <- scanner.Text()
		}
	}()
	awaitSSEContains(t, lines, `"status":"queued"`, 3*time.Second)
	if _, err := env.conn.Exec(env.ctx,
		`UPDATE vela.agent_requests SET status='admitted', actor_submission_id=55, updated_at=clock_timestamp() WHERE id=$1`,
		request.ID); err != nil {
		t.Fatal(err)
	}
	awaitSSEContains(t, lines, `"status":"admitted"`, 2*time.Second)
	if _, err := env.conn.Exec(env.ctx,
		`UPDATE vela.console_sessions SET revoked_at=clock_timestamp() WHERE kind='tenant'`); err != nil {
		t.Fatal(err)
	}
	awaitSSEClosed(t, lines, 2*time.Second)
}

func TestAuthSSECookieSessionExpiryClosesStream(t *testing.T) {
	env := newAuthEnv(t, nil)
	agentID, err := env.db.DefaultAgent(env.ctx, "integration")
	if err != nil {
		t.Fatal(err)
	}
	request, created, err := env.db.CreateRequest(env.ctx, "integration", agentID, "cookie-sse-expiry", "default", "hello")
	if err != nil || !created {
		t.Fatalf("create request: created=%v err=%v", created, err)
	}
	cookie, _ := loginTenant(t, env.server.URL, testAPIToken)
	streamCtx, cancel := context.WithCancel(env.ctx)
	defer cancel()
	httpRequest, err := http.NewRequestWithContext(streamCtx, http.MethodGet,
		env.server.URL+"/v1/requests/"+request.ID.String()+"/events", nil)
	if err != nil {
		t.Fatal(err)
	}
	httpRequest.Header.Set("Cookie", authCookieHeader(cookie))
	response, err := http.DefaultClient.Do(httpRequest)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		t.Fatalf("cookie SSE status=%d", response.StatusCode)
	}
	lines := make(chan string, 256)
	go func() {
		defer close(lines)
		scanner := bufio.NewScanner(response.Body)
		for scanner.Scan() {
			lines <- scanner.Text()
		}
	}()
	awaitSSEContains(t, lines, `"status":"queued"`, 3*time.Second)
	if _, err := env.conn.Exec(env.ctx,
		`UPDATE vela.console_sessions SET expires_at = clock_timestamp() - interval '1 second' WHERE kind='tenant'`); err != nil {
		t.Fatal(err)
	}
	awaitSSEClosed(t, lines, 2*time.Second)
}

type authSyncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *authSyncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *authSyncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func TestAuthAuditLogsNeverContainSecrets(t *testing.T) {
	logs := &authSyncBuffer{}
	env := newAuthEnv(t, func(a *api.API) {
		a.Logger = slog.New(slog.NewJSONHandler(logs, nil))
	})
	agentID, err := env.db.DefaultAgent(env.ctx, "integration")
	if err != nil {
		t.Fatal(err)
	}
	cookie, login := loginTenant(t, env.server.URL, testAPIToken)
	const wrongKey = "wrong-secret-tenant-key"
	res := authRequest(t, nil, http.MethodPost, env.server.URL+"/auth/tenant/login",
		map[string]string{"apiKey": wrongKey}, nil)
	if res.status != http.StatusUnauthorized {
		t.Fatalf("wrong key status=%d", res.status)
	}
	res = authRequest(t, nil, http.MethodPost,
		env.server.URL+"/v1/agents/"+agentID.String()+"/requests",
		map[string]string{"requestId": "audit-csrf", "prompt": "hello"},
		map[string]string{"Cookie": authCookieHeader(cookie)})
	if res.status != http.StatusForbidden {
		t.Fatalf("csrf rejection status=%d body=%s", res.status, res.body)
	}
	res = authRequest(t, nil, http.MethodPost, env.server.URL+"/auth/logout",
		map[string]string{"scope": "tenant"}, map[string]string{
			"Cookie": authCookieHeader(cookie), "X-CSRF-Token": login.CSRFToken,
		})
	if res.status != http.StatusNoContent {
		t.Fatalf("logout status=%d", res.status)
	}

	raw := logs.String()
	for _, secret := range []string{testAPIToken, wrongKey, cookie.Value, login.CSRFToken, "Authorization"} {
		if secret != "" && strings.Contains(raw, secret) {
			t.Fatalf("audit log leaked secret %q: %s", secret, raw)
		}
	}
	seen := map[string]string{}
	scanner := bufio.NewScanner(strings.NewReader(raw))
	for scanner.Scan() {
		var entry map[string]any
		if err := json.Unmarshal(scanner.Bytes(), &entry); err != nil {
			t.Fatalf("audit log is not JSON: %s", scanner.Text())
		}
		if entry["audit"] != true {
			t.Fatalf("log entry missing audit=true: %v", entry)
		}
		event, _ := entry["audit_event"].(string)
		result, _ := entry["audit_result"].(string)
		if event == "" || result == "" {
			t.Fatalf("audit entry missing event/result: %v", entry)
		}
		seen[event] = result
		if event == "session.login" && entry["tenant_id"] != "integration" {
			t.Fatalf("session.login missing tenant_id: %v", entry)
		}
	}
	if seen["session.login"] != "success" ||
		seen["session.login_denied"] != "denied" ||
		seen["csrf.rejected"] != "denied" ||
		seen["session.logout"] != "success" {
		t.Fatalf("audit events = %v", seen)
	}
}

func TestConsoleSessionsMigrationCurrentVersion(t *testing.T) {
	env := newAuthEnv(t, nil)
	var version int
	if err := env.conn.QueryRow(env.ctx, `SELECT max(version) FROM vela.schema_migrations`).Scan(&version); err != nil {
		t.Fatal(err)
	}
	if version != migrations.Version {
		t.Fatalf("schema version = %d, want %d", version, migrations.Version)
	}
	var table *string
	if err := env.conn.QueryRow(env.ctx, `SELECT to_regclass('vela.console_sessions')::text`).Scan(&table); err != nil {
		t.Fatal(err)
	}
	if table == nil || *table == "" {
		t.Fatal("vela.console_sessions table was not created")
	}
	var adapter string
	if err := env.conn.QueryRow(env.ctx,
		`SELECT harness_adapter FROM vela.agents WHERE tenant_id='integration' ORDER BY created_at LIMIT 1`).Scan(&adapter); err != nil {
		t.Fatal(err)
	}
	if adapter != "pi-durable" {
		t.Fatalf("existing Agent harness_adapter = %q, want pi-durable", adapter)
	}
}
