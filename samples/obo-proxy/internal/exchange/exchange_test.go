package exchange

import (
	"context"
	"errors"
	"net/url"
	"testing"
	"time"

	"github.com/ai-hermes/vela/samples/obo-proxy/internal/lookup"
	"github.com/ai-hermes/vela/samples/obo-proxy/internal/ratelimit"
	"github.com/ai-hermes/vela/samples/obo-proxy/internal/security"
	"github.com/ai-hermes/vela/samples/obo-proxy/internal/store"
)

type fakeVerifier struct {
	actor security.Actor
	err   error
}

func (f *fakeVerifier) Verify(context.Context, string) (security.Actor, error) { return f.actor, f.err }

type fakeLookuper struct {
	binding *lookup.Binding
	err     error
}

func (f *fakeLookuper) Lookup(context.Context, string, string, string) (*lookup.Binding, error) {
	return f.binding, f.err
}

type probeFetcher struct {
	calls     int
	secrets   []string
	err       error
	expiresIn int
}

func (f *probeFetcher) FetchAccessToken(_ context.Context, ep Endpoint, _ []string) (UpstreamToken, error) {
	f.calls++
	f.secrets = append(f.secrets, ep.ClientSecret)
	if f.err != nil {
		return UpstreamToken{}, f.err
	}
	exp := f.expiresIn
	if exp == 0 {
		exp = 3600
	}
	return UpstreamToken{AccessToken: "tok-" + ep.ClientSecret, TokenType: "Bearer", ExpiresIn: exp}, nil
}

type auditSink struct{ entries []store.AuditEntry }

func (a *auditSink) record(ctx context.Context, e store.AuditEntry) error {
	a.entries = append(a.entries, e)
	return nil
}

func baseForm() url.Values {
	return url.Values{
		"grant_type":         {"urn:ietf:params:oauth:grant-type:token-exchange"},
		"subject_token_type": {"urn:ietf:params:oauth:token-type:jwt"},
		"subject_token":      {"subject-jwt"},
		"audience":           {"provider:p1"},
	}
}

type harness struct {
	store   *store.Memory
	verify  *fakeVerifier
	lookup  *fakeLookuper
	fetch   *probeFetcher
	audit   *auditSink
	cache   *AccessTokenCache
	limiter *ratelimit.Limiter
	svc     *Service
}

func newHarness(t *testing.T) *harness {
	t.Helper()
	h := &harness{
		store:   store.NewMemory(100),
		verify:  &fakeVerifier{actor: security.Actor{Atespace: "vela-runtime", Name: "alice", UID: "uid-1"}},
		lookup:  &fakeLookuper{binding: &lookup.Binding{TenantID: "tenant-a", AgentID: "agent-1"}},
		fetch:   &probeFetcher{},
		audit:   &auditSink{},
		cache:   NewAccessTokenCache(30 * time.Second),
		limiter: ratelimit.New(1000, 1000),
	}
	h.svc = New(Deps{
		Store:    h.store,
		Verifier: h.verify,
		Lookuper: h.lookup,
		Decrypt:  &fakeDecrypter{},
		Fetcher:  h.fetch,
		Cache:    h.cache,
		Limiter:  h.limiter,
		Observe:  func(string, string) {},
		Audit:    h.audit.record,
	})
	return h
}

type fakeDecrypter struct{}

func (fakeDecrypter) Decrypt(_ int, ciphertext []byte) ([]byte, error) {
	return ciphertext, nil // test ciphertext is already plaintext
}

func (h *harness) createProvider(t *testing.T, id, tenant string, agents ...string) *store.Provider {
	t.Helper()
	p := &store.Provider{
		ID: id, Tenant: tenant, TokenEndpoint: "https://idp.example.com/token",
		ClientID: "client-" + id, SecretCipher: []byte("secret-" + id), SecretVersion: 1,
		Scopes: []string{"read"},
		Agents: agents,
	}
	if err := h.store.Create(context.Background(), p); err != nil {
		t.Fatal(err)
	}
	return p
}

func expectErr(t *testing.T, got *ExchangeError, status int, code string) {
	t.Helper()
	if got == nil {
		t.Fatalf("expected error status %d %s, got nil", status, code)
	}
	if got.Status != status || got.Code != code {
		t.Fatalf("error = %d %s, want %d %s", got.Status, got.Code, status, code)
	}
}

func TestExchangeSuccess(t *testing.T) {
	h := newHarness(t)
	h.createProvider(t, "p1", "tenant-a")

	resp, xerr := h.svc.Exchange(context.Background(), baseForm())
	if xerr != nil {
		t.Fatalf("Exchange: %v", xerr)
	}
	if resp.AccessToken != "tok-secret-p1" || resp.TokenType != "Bearer" || resp.ExpiresIn != 3600 {
		t.Fatalf("resp = %+v", resp)
	}
	if resp.IssuedTokenType != accessTokenTypeURN {
		t.Fatalf("issued_token_type = %q", resp.IssuedTokenType)
	}
	if h.fetch.calls != 1 {
		t.Fatalf("fetch calls = %d, want 1", h.fetch.calls)
	}
	if len(h.audit.entries) != 1 || h.audit.entries[0].Result != "success" {
		t.Fatalf("audit = %+v", h.audit.entries)
	}
}

func TestExchangeWrongGrantType(t *testing.T) {
	h := newHarness(t)
	f := baseForm()
	f.Set("grant_type", "client_credentials")
	_, xerr := h.svc.Exchange(context.Background(), f)
	expectErr(t, xerr, 400, "invalid_request")
}

func TestExchangeWrongSubjectTokenType(t *testing.T) {
	h := newHarness(t)
	f := baseForm()
	f.Set("subject_token_type", "urn:ietf:params:oauth:token-type:access_token")
	_, xerr := h.svc.Exchange(context.Background(), f)
	expectErr(t, xerr, 400, "invalid_request")
}

func TestExchangeMissingAudience(t *testing.T) {
	h := newHarness(t)
	f := baseForm()
	f.Del("audience")
	_, xerr := h.svc.Exchange(context.Background(), f)
	expectErr(t, xerr, 400, "invalid_request")
}

func TestExchangeMalformedAudience(t *testing.T) {
	h := newHarness(t)
	f := baseForm()
	f.Set("audience", "docs")
	_, xerr := h.svc.Exchange(context.Background(), f)
	expectErr(t, xerr, 400, "invalid_target")
}

func TestExchangeInvalidJWT(t *testing.T) {
	h := newHarness(t)
	h.verify = &fakeVerifier{err: errors.New("bad signature")}
	h.svc.deps.Verifier = h.verify
	_, xerr := h.svc.Exchange(context.Background(), baseForm())
	expectErr(t, xerr, 401, "invalid_token")
}

func TestExchangeLookupNotFound(t *testing.T) {
	h := newHarness(t)
	h.lookup = &fakeLookuper{err: lookup.ErrNotFound}
	h.svc.deps.Lookuper = h.lookup
	_, xerr := h.svc.Exchange(context.Background(), baseForm())
	expectErr(t, xerr, 401, "invalid_token")
}

func TestExchangeControlPlaneUnavailable(t *testing.T) {
	h := newHarness(t)
	h.lookup = &fakeLookuper{err: lookup.ErrUnavailable}
	h.svc.deps.Lookuper = h.lookup
	_, xerr := h.svc.Exchange(context.Background(), baseForm())
	expectErr(t, xerr, 503, "temporarily_unavailable")
}

func TestExchangeUnknownProvider(t *testing.T) {
	h := newHarness(t)
	_, xerr := h.svc.Exchange(context.Background(), baseForm())
	expectErr(t, xerr, 400, "invalid_target")
}

func TestExchangeCrossTenantDestTarget(t *testing.T) {
	h := newHarness(t)
	h.createProvider(t, "p1", "tenant-other") // registered to a different tenant
	_, xerr := h.svc.Exchange(context.Background(), baseForm())
	expectErr(t, xerr, 400, "invalid_target")
	if h.fetch.calls != 0 {
		t.Fatalf("fetch called for cross-tenant provider")
	}
}

func TestExchangeAgentRestriction(t *testing.T) {
	h := newHarness(t)
	h.createProvider(t, "p1", "tenant-a", "agent-other")
	_, xerr := h.svc.Exchange(context.Background(), baseForm())
	expectErr(t, xerr, 400, "invalid_target")
}

func TestExchangeUpstreamFailure(t *testing.T) {
	h := newHarness(t)
	h.createProvider(t, "p1", "tenant-a")
	h.fetch = &probeFetcher{err: errors.New("idp down")}
	h.svc.deps.Fetcher = h.fetch
	_, xerr := h.svc.Exchange(context.Background(), baseForm())
	expectErr(t, xerr, 502, "temporarily_unavailable")
}

func TestExchangeCacheAndInvalidate(t *testing.T) {
	h := newHarness(t)
	h.createProvider(t, "p1", "tenant-a")

	// First exchange fetches.
	if _, xerr := h.svc.Exchange(context.Background(), baseForm()); xerr != nil {
		t.Fatal(xerr)
	}
	// Second exchange is served from cache (no extra fetch).
	resp, xerr := h.svc.Exchange(context.Background(), baseForm())
	if xerr != nil {
		t.Fatal(xerr)
	}
	if h.fetch.calls != 1 {
		t.Fatalf("fetch calls = %d, want 1 (cache hit)", h.fetch.calls)
	}
	if resp.AccessToken != "tok-secret-p1" {
		t.Fatalf("cached token = %q", resp.AccessToken)
	}

	// Invalidate and refetch.
	h.svc.Invalidate("p1")
	if _, xerr := h.svc.Exchange(context.Background(), baseForm()); xerr != nil {
		t.Fatal(xerr)
	}
	if h.fetch.calls != 2 {
		t.Fatalf("fetch calls = %d, want 2 after invalidation", h.fetch.calls)
	}
}

func TestExchangeSecretRotation(t *testing.T) {
	h := newHarness(t)
	p := h.createProvider(t, "p1", "tenant-a")

	if _, xerr := h.svc.Exchange(context.Background(), baseForm()); xerr != nil {
		t.Fatal(xerr)
	}
	// Rotate the secret (admin path would re-encrypt; here the ciphertext is
	// the plaintext under the fake decrypter).
	_, err := h.store.Update(context.Background(), "p1", func(pr *store.Provider) (bool, error) {
		pr.SecretCipher = []byte("secret-p1-rotated")
		pr.SecretVersion = 2
		return true, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	h.svc.Invalidate("p1")

	resp, xerr := h.svc.Exchange(context.Background(), baseForm())
	if xerr != nil {
		t.Fatal(xerr)
	}
	if resp.AccessToken != "tok-secret-p1-rotated" {
		t.Fatalf("token after rotation = %q", resp.AccessToken)
	}
	_ = p
}

func TestExchangeRateLimit(t *testing.T) {
	h := newHarness(t)
	h.createProvider(t, "p1", "tenant-a")
	h.limiter = ratelimit.New(1000, 1) // burst = 1
	h.svc.deps.Limiter = h.limiter

	if _, xerr := h.svc.Exchange(context.Background(), baseForm()); xerr != nil {
		t.Fatal(xerr)
	}
	_, xerr := h.svc.Exchange(context.Background(), baseForm())
	expectErr(t, xerr, 429, "temporarily_unavailable")
}

func TestExchangeRequestedTokenTypeUnsupported(t *testing.T) {
	h := newHarness(t)
	h.createProvider(t, "p1", "tenant-a")
	f := baseForm()
	f.Set("requested_token_type", "urn:ietf:params:oauth:token-type:jwt")
	_, xerr := h.svc.Exchange(context.Background(), f)
	expectErr(t, xerr, 400, "invalid_target")
}

func TestExchangeDecryptFailure(t *testing.T) {
	h := newHarness(t)
	h.createProvider(t, "p1", "tenant-a")
	h.svc.deps.Decrypt = failingDecrypter{}
	_, xerr := h.svc.Exchange(context.Background(), baseForm())
	expectErr(t, xerr, 503, "temporarily_unavailable")
}

type failingDecrypter struct{}

func (failingDecrypter) Decrypt(int, []byte) ([]byte, error) { return nil, security.ErrKeyUnavailable }
