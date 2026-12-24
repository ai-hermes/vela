package httpserver

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/ai-hermes/vela/samples/obo-proxy/internal/exchange"
	"github.com/ai-hermes/vela/samples/obo-proxy/internal/lookup"
	"github.com/ai-hermes/vela/samples/obo-proxy/internal/ratelimit"
	"github.com/ai-hermes/vela/samples/obo-proxy/internal/security"
	"github.com/ai-hermes/vela/samples/obo-proxy/internal/store"
)

type testVerifier struct{ err error }

func (v testVerifier) Verify(context.Context, string) (security.Actor, error) {
	if v.err != nil {
		return security.Actor{}, v.err
	}
	return security.Actor{Atespace: "vela-runtime", Name: "alice", UID: "uid-1"}, nil
}

type testLookuper struct{}

func (testLookuper) Lookup(context.Context, string, string, string) (*lookup.Binding, error) {
	return &lookup.Binding{TenantID: "tenant-a", AgentID: "agent-1"}, nil
}

type captureFetcher struct {
	calls   int
	secrets []string
}

func (c *captureFetcher) FetchAccessToken(_ context.Context, ep exchange.Endpoint, _ []string) (exchange.UpstreamToken, error) {
	c.calls++
	c.secrets = append(c.secrets, ep.ClientSecret)
	// The token must never embed the secret text, so the "no secret leak"
	// assertion can safely scan the response body.
	return exchange.UpstreamToken{AccessToken: "tok-" + fingerprint(ep.ClientSecret), TokenType: "Bearer", ExpiresIn: 3600}, nil
}

func fingerprint(s string) string {
	sum := sha256.Sum256([]byte(s))
	return hex.EncodeToString(sum[:6])
}

type env struct {
	store   *store.Memory
	keyring *security.KeyRing
	fetch   *captureFetcher
	svc     *exchange.Service
	handler http.Handler
	admin   string
}

const testAdminToken = "admin-token-0123456789-0123456789"

func newEnv(t *testing.T) *env { return newEnvWithVerifier(t, testVerifier{}) }

func newEnvWithVerifier(t *testing.T, verifier exchange.Verifier) *env {
	t.Helper()
	key, _ := security.ParseKey("000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f")
	ring, err := security.NewKeyRing(map[int][]byte{1: key}, 1)
	if err != nil {
		t.Fatal(err)
	}
	e := &env{
		store:   store.NewMemory(100),
		keyring: ring,
		fetch:   &captureFetcher{},
		admin:   testAdminToken,
	}
	e.svc = exchange.New(exchange.Deps{
		Store:    e.store,
		Verifier: verifier,
		Lookuper: testLookuper{},
		Decrypt:  ring,
		Fetcher:  e.fetch,
		Cache:    exchange.NewAccessTokenCache(30 * time.Second),
		Limiter:  ratelimit.New(1000, 1000),
		Audit:    func(ctx context.Context, entry store.AuditEntry) error { return e.store.RecordAudit(ctx, entry) },
	})
	e.handler = New(Deps{
		Exchange:   e.svc,
		Store:      e.store,
		KeyRing:    ring,
		AdminToken: testAdminToken,
	})
	return e
}

func (e *env) do(r *http.Request) *httptest.ResponseRecorder {
	w := httptest.NewRecorder()
	e.handler.ServeHTTP(w, r)
	return w
}

func (e *env) postForm(path string, form url.Values) *httptest.ResponseRecorder {
	r := httptest.NewRequest(http.MethodPost, path, strings.NewReader(form.Encode()))
	r.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	return e.do(r)
}

func (e *env) tokenForm(overrides map[string]string) *httptest.ResponseRecorder {
	form := url.Values{
		"grant_type":         {"urn:ietf:params:oauth:grant-type:token-exchange"},
		"subject_token_type": {"urn:ietf:params:oauth:token-type:jwt"},
		"subject_token":      {"jwt"},
		"audience":           {"provider:p1"},
	}
	for k, v := range overrides {
		if v == "" {
			form.Del(k)
			continue
		}
		form.Set(k, v)
	}
	return e.postForm("/token", form)
}

func (e *env) adminJSON(method, path string, body any) *httptest.ResponseRecorder {
	var buf bytes.Buffer
	if body != nil {
		if err := json.NewEncoder(&buf).Encode(body); err != nil {
			panic(err)
		}
	}
	r := httptest.NewRequest(method, path, &buf)
	r.Header.Set("Authorization", "Bearer "+testAdminToken)
	if body != nil {
		r.Header.Set("Content-Type", "application/json")
	}
	return e.do(r)
}

func (e *env) createProvider(id, tenant, secret string) *httptest.ResponseRecorder {
	return e.adminJSON(http.MethodPost, "/admin/v1/providers", map[string]any{
		"id": id, "tenant": tenant, "tokenEndpoint": "https://idp.example.com/token",
		"clientId": "client-" + id, "clientSecret": secret,
		"scopes": []string{"read"}, "agents": []string{"agent-1"},
	})
}

func decodeBody(t *testing.T, rec *httptest.ResponseRecorder, v any) {
	t.Helper()
	if err := json.Unmarshal(rec.Body.Bytes(), v); err != nil {
		t.Fatalf("decode %s: %v (body=%q)", rec.Body.String(), err, rec.Body.String())
	}
}

func TestTokenSuccessAndNoSecretLeak(t *testing.T) {
	e := newEnv(t)
	e.createProvider("p1", "tenant-a", "secret-p1")

	rec := e.tokenForm(nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d body=%s", rec.Code, rec.Body.String())
	}
	var resp exchange.TokenResponse
	decodeBody(t, rec, &resp)
	if resp.AccessToken != "tok-"+fingerprint("secret-p1") || resp.TokenType != "Bearer" {
		t.Fatalf("resp = %+v", resp)
	}
	if strings.Contains(rec.Body.String(), "secret-p1") {
		t.Fatalf("response leaked the client secret: %s", rec.Body.String())
	}
}

func TestTokenWrongGrantType(t *testing.T) {
	e := newEnv(t)
	rec := e.tokenForm(map[string]string{"grant_type": "client_credentials"})
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("status = %d", rec.Code)
	}
	if !strings.Contains(rec.Body.String(), "invalid_request") {
		t.Fatalf("body = %s", rec.Body.String())
	}
}

func TestTokenInvalidJWTIsInvalidRequest(t *testing.T) {
	e := newEnvWithVerifier(t, testVerifier{err: errors.New("bad signature")})
	rec := e.tokenForm(nil)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400; body=%s", rec.Code, rec.Body.String())
	}
	var body map[string]string
	decodeBody(t, rec, &body)
	if body["error"] != "invalid_request" || body["error_description"] == "" {
		t.Fatalf("body = %v, want invalid_request with error_description", body)
	}
}

func TestTokenUnknownProviderInvalidTarget(t *testing.T) {
	e := newEnv(t)
	rec := e.tokenForm(nil)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("status = %d", rec.Code)
	}
	if !strings.Contains(rec.Body.String(), "invalid_target") {
		t.Fatalf("body = %s", rec.Body.String())
	}
}

func TestHealthAndReady(t *testing.T) {
	e := newEnv(t)
	r := httptest.NewRequest(http.MethodGet, "/healthz", nil)
	if rec := e.do(r); rec.Code != http.StatusOK {
		t.Fatalf("healthz = %d", rec.Code)
	}
	r = httptest.NewRequest(http.MethodGet, "/readyz", nil)
	if rec := e.do(r); rec.Code != http.StatusOK {
		t.Fatalf("readyz = %d", rec.Code)
	}
}

func TestAdminAuthRequired(t *testing.T) {
	e := newEnv(t)
	r := httptest.NewRequest(http.MethodGet, "/admin/v1/providers", nil)
	if rec := e.do(r); rec.Code != http.StatusUnauthorized {
		t.Fatalf("no auth status = %d", rec.Code)
	}
	r = httptest.NewRequest(http.MethodGet, "/admin/v1/providers", nil)
	r.Header.Set("Authorization", "Bearer wrong-token")
	if rec := e.do(r); rec.Code != http.StatusUnauthorized {
		t.Fatalf("wrong auth status = %d", rec.Code)
	}
}

func TestAdminCreateAndView(t *testing.T) {
	e := newEnv(t)
	rec := e.createProvider("p1", "tenant-a", "secret-p1")
	if rec.Code != http.StatusCreated {
		t.Fatalf("create status = %d body=%s", rec.Code, rec.Body.String())
	}
	var out struct {
		Provider store.View `json:"provider"`
	}
	decodeBody(t, rec, &out)
	if out.Provider.ID != "p1" || !out.Provider.HasSecret {
		t.Fatalf("view = %+v", out.Provider)
	}
	if strings.Contains(rec.Body.String(), "secret-p1") {
		t.Fatalf("create response leaked secret: %s", rec.Body.String())
	}
	// Stored ciphertext must not equal plaintext.
	p, _ := e.store.Get(context.Background(), "p1")
	if string(p.SecretCipher) == "secret-p1" {
		t.Fatalf("secret stored in plaintext")
	}
}

func TestAdminCreateRejectsUnknownField(t *testing.T) {
	e := newEnv(t)
	rec := e.adminJSON(http.MethodPost, "/admin/v1/providers", map[string]any{
		"id": "p1", "tenant": "tenant-a", "tokenEndpoint": "https://idp.example.com/token",
		"clientId": "c", "clientSecret": "s", "unexpected": true,
	})
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("status = %d body=%s", rec.Code, rec.Body.String())
	}
}

func TestAdminCreateRejectsHTTPEndpoint(t *testing.T) {
	e := newEnv(t)
	rec := e.adminJSON(http.MethodPost, "/admin/v1/providers", map[string]any{
		"id": "p1", "tenant": "tenant-a", "tokenEndpoint": "http://idp.example.com/token",
		"clientId": "c", "clientSecret": "s",
	})
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("status = %d body=%s", rec.Code, rec.Body.String())
	}
}

func TestAdminCreateDuplicateConflict(t *testing.T) {
	e := newEnv(t)
	e.createProvider("p1", "tenant-a", "secret-p1")
	rec := e.createProvider("p1", "tenant-b", "secret-p1")
	if rec.Code != http.StatusConflict {
		t.Fatalf("status = %d", rec.Code)
	}
}

func TestAdminPatchRotatesSecret(t *testing.T) {
	e := newEnv(t)
	e.createProvider("p1", "tenant-a", "secret-p1")

	// Exchange once to populate the cache with the old secret.
	if rec := e.tokenForm(nil); rec.Code != http.StatusOK {
		t.Fatalf("first exchange = %d", rec.Code)
	}
	rec := e.adminJSON(http.MethodPatch, "/admin/v1/providers/p1", map[string]any{
		"clientSecret": "secret-p1-rotated",
	})
	if rec.Code != http.StatusOK {
		t.Fatalf("patch = %d body=%s", rec.Code, rec.Body.String())
	}
	// Rotation invalidated the cache; next exchange uses the new secret.
	rec = e.tokenForm(nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("exchange after rotation = %d", rec.Code)
	}
	var resp exchange.TokenResponse
	decodeBody(t, rec, &resp)
	if resp.AccessToken != "tok-"+fingerprint("secret-p1-rotated") {
		t.Fatalf("token after rotation = %q", resp.AccessToken)
	}
}

func TestAdminCopiedCiphertextFailsForOtherProvider(t *testing.T) {
	e := newEnv(t)
	e.createProvider("p1", "tenant-a", "secret-p1")
	e.createProvider("p2", "tenant-a", "secret-p2")
	p1, err := e.store.Get(context.Background(), "p1")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := e.store.Update(context.Background(), "p2", func(p *store.Provider) (bool, error) {
		p.SecretCipher = append([]byte(nil), p1.SecretCipher...)
		p.SecretVersion = p1.SecretVersion
		return true, nil
	}); err != nil {
		t.Fatal(err)
	}
	e.svc.Invalidate("p2")
	rec := e.tokenForm(map[string]string{"audience": "provider:p2"})
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("status = %d, want 503 for copied ciphertext; body=%s", rec.Code, rec.Body.String())
	}
}

func TestAdminNilKeyRingReturns503(t *testing.T) {
	e := newEnv(t)
	handler := New(Deps{
		Exchange:   e.svc,
		Store:      e.store,
		KeyRing:    nil,
		AdminToken: testAdminToken,
	})
	body := bytes.NewBufferString(`{"id":"p1","tenant":"tenant-a","tokenEndpoint":"https://idp.example.com/token","clientId":"c","clientSecret":"s","scopes":["read"]}`)
	r := httptest.NewRequest(http.MethodPost, "/admin/v1/providers", body)
	r.Header.Set("Authorization", "Bearer "+testAdminToken)
	r.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	handler.ServeHTTP(w, r)
	if w.Code != http.StatusServiceUnavailable {
		t.Fatalf("status = %d, want 503; body=%s", w.Code, w.Body.String())
	}
}

func TestAdminDeleteInvalidates(t *testing.T) {
	e := newEnv(t)
	e.createProvider("p1", "tenant-a", "secret-p1")
	if rec := e.tokenForm(nil); rec.Code != http.StatusOK {
		t.Fatalf("exchange = %d", rec.Code)
	}
	rec := e.adminJSON(http.MethodDelete, "/admin/v1/providers/p1", nil)
	if rec.Code != http.StatusNoContent {
		t.Fatalf("delete = %d", rec.Code)
	}
	rec = e.tokenForm(nil)
	if rec.Code != http.StatusBadRequest || !strings.Contains(rec.Body.String(), "invalid_target") {
		t.Fatalf("exchange after delete = %d body=%s", rec.Code, rec.Body.String())
	}
}

func TestAdminListAndGet(t *testing.T) {
	e := newEnv(t)
	e.createProvider("p1", "tenant-a", "secret-p1")
	e.createProvider("p2", "tenant-b", "secret-p2")

	rec := e.adminJSON(http.MethodGet, "/admin/v1/providers?tenant=tenant-a", nil)
	var list struct {
		Providers []store.View `json:"providers"`
	}
	decodeBody(t, rec, &list)
	if len(list.Providers) != 1 || list.Providers[0].ID != "p1" {
		t.Fatalf("list = %+v", list)
	}

	rec = e.adminJSON(http.MethodGet, "/admin/v1/providers/p2", nil)
	var one struct {
		Provider store.View `json:"provider"`
	}
	decodeBody(t, rec, &one)
	if one.Provider.ID != "p2" || !one.Provider.HasSecret {
		t.Fatalf("get = %+v", one)
	}

	rec = e.adminJSON(http.MethodGet, "/admin/v1/providers/missing", nil)
	if rec.Code != http.StatusNotFound {
		t.Fatalf("get missing = %d", rec.Code)
	}
}

func TestAdminAuditSummary(t *testing.T) {
	e := newEnv(t)
	e.createProvider("p1", "tenant-a", "secret-p1")
	e.tokenForm(nil)                                               // success
	e.tokenForm(map[string]string{"audience": "provider:missing"}) // invalid_target

	rec := e.adminJSON(http.MethodGet, "/admin/v1/audit?tenant=tenant-a", nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("audit = %d", rec.Code)
	}
	var out struct {
		Providers []store.AuditSummary `json:"providers"`
	}
	decodeBody(t, rec, &out)
	// Two exchanges were recorded: one success for p1, one invalid_target for
	// an unknown provider. The caller-supplied id must be collapsed to the
	// bounded "unknown" label rather than creating arbitrary audit cardinality.
	var total int64
	var successes, invalidTargets int64
	for _, sum := range out.Providers {
		if sum.Provider == "missing" {
			t.Fatalf("caller-supplied provider id leaked into audit: %+v", out.Providers)
		}
		total += sum.Total
		successes += sum.Results["success"]
		invalidTargets += sum.Results["invalid_target"]
	}
	if total != 2 || successes != 1 || invalidTargets != 1 {
		t.Fatalf("audit summary: total=%d success=%d invalid_target=%d (%+v)", total, successes, invalidTargets, out.Providers)
	}
	foundUnknown := false
	for _, sum := range out.Providers {
		if sum.Provider == "unknown" && sum.Results["invalid_target"] == 1 {
			foundUnknown = true
		}
	}
	if !foundUnknown {
		t.Fatalf("audit summary missing bounded unknown invalid_target entry: %+v", out.Providers)
	}
	// Audit output must never contain a secret or raw token.
	if strings.Contains(rec.Body.String(), "secret-p1") || strings.Contains(rec.Body.String(), "tok-") {
		t.Fatalf("audit leaked material: %s", rec.Body.String())
	}
}

func TestTokenBodyTooLarge(t *testing.T) {
	e := newEnv(t)
	big := strings.Repeat("x", maxTokenBody+1)
	form := url.Values{"grant_type": {big}}
	r := httptest.NewRequest(http.MethodPost, "/token", strings.NewReader(form.Encode()))
	r.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	if rec := e.do(r); rec.Code != http.StatusBadRequest {
		t.Fatalf("status = %d", rec.Code)
	}
}
