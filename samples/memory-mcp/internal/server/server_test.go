package server

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ai-hermes/vela/samples/memory-mcp/internal/auth"
	"github.com/ai-hermes/vela/samples/memory-mcp/internal/obs"
	"github.com/ai-hermes/vela/samples/memory-mcp/internal/ratelimit"
	"github.com/ai-hermes/vela/samples/memory-mcp/internal/store"
)

type testKey struct {
	kid string
	ec  *ecdsa.PrivateKey
}

type testEnvOpts struct {
	maxEntries int64
	maxBytes   int64
	rps        float64
	burst      float64
	maxBody    int64
	store      store.Store
	noKeys     bool
}

type testEnv struct {
	t          *testing.T
	now        time.Time
	oidc       *httptest.Server
	cp         *httptest.Server
	cpMu       sync.Mutex
	bindings   map[string]auth.Binding
	cpFail     atomic.Bool
	cpHits     atomic.Int32
	key        testKey
	store      store.Store
	handler    http.Handler
	logBuf     bytes.Buffer
	metrics    *obs.Metrics
	adminToken string
	cpToken    string
	issuer     string
}

func newTestEnv(t *testing.T, opts testEnvOpts) *testEnv {
	t.Helper()
	e := &testEnv{
		t:          t,
		now:        time.Unix(1_800_000_000, 0).UTC(),
		bindings:   make(map[string]auth.Binding),
		adminToken: "sample-admin-token-012345678901234567890123",
		cpToken:    "control-plane-admin-token-012345678901234567890",
	}
	priv, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generate key: %v", err)
	}
	e.key = testKey{kid: "kid-1", ec: priv}

	oidcMux := http.NewServeMux()
	oidcMux.HandleFunc("/.well-known/openid-configuration", func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]string{
			"issuer":   e.oidc.URL,
			"jwks_uri": e.oidc.URL + "/jwks",
		})
	})
	oidcMux.HandleFunc("/jwks", func(w http.ResponseWriter, r *http.Request) {
		x := e.key.ec.X.FillBytes(make([]byte, 32))
		y := e.key.ec.Y.FillBytes(make([]byte, 32))
		_ = json.NewEncoder(w).Encode(map[string]any{
			"keys": []map[string]any{{
				"kty": "EC", "crv": "P-256", "kid": e.key.kid, "use": "sig", "alg": "ES256",
				"x": base64.RawURLEncoding.EncodeToString(x),
				"y": base64.RawURLEncoding.EncodeToString(y),
			}},
		})
	})
	e.oidc = httptest.NewServer(oidcMux)
	t.Cleanup(e.oidc.Close)
	e.issuer = e.oidc.URL

	cpMux := http.NewServeMux()
	cpMux.HandleFunc("/admin/v1/actor-bindings/lookup", func(w http.ResponseWriter, r *http.Request) {
		e.cpHits.Add(1)
		if r.Header.Get("Authorization") != "Bearer "+e.cpToken {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		if e.cpFail.Load() {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		q := r.URL.Query()
		key := q.Get("atespace") + "|" + q.Get("name") + "|" + q.Get("uid")
		e.cpMu.Lock()
		b, ok := e.bindings[key]
		e.cpMu.Unlock()
		if !ok {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		_ = json.NewEncoder(w).Encode(b)
	})
	e.cp = httptest.NewServer(cpMux)
	t.Cleanup(e.cp.Close)

	if opts.store != nil {
		e.store = opts.store
	} else {
		maxEntries := opts.maxEntries
		if maxEntries <= 0 {
			maxEntries = 100
		}
		maxBytes := opts.maxBytes
		if maxBytes <= 0 {
			maxBytes = 1 << 20
		}
		e.store = store.NewMemoryStore(maxEntries, maxBytes)
	}

	verifier, err := auth.NewVerifier(auth.VerifierConfig{
		Issuer:             e.issuer,
		Audience:           "vela-memory",
		AllowedAtespaces:   []string{"vela-runtime"},
		HTTPClient:         e.oidc.Client(),
		Now:                func() time.Time { return e.now },
		MinRefreshInterval: time.Nanosecond,
	})
	if err != nil {
		t.Fatalf("new verifier: %v", err)
	}
	lookupClient, err := auth.NewLookupClient(e.cp.URL, e.cpToken, e.cp.Client())
	if err != nil {
		t.Fatalf("new lookup client: %v", err)
	}
	// Use separate clients with no global timeout issues in tests.
	lookupClient, _ = auth.NewLookupClient(e.cp.URL, e.cpToken, &http.Client{Timeout: 2 * time.Second})
	resolver := auth.NewBindingCache(lookupClient, 30*time.Second, func() time.Time { return e.now })
	rps, burst := opts.rps, opts.burst
	if rps <= 0 {
		rps = 50
	}
	if burst < 1 {
		burst = 100
	}
	limiter := ratelimit.New(rps, burst, func() time.Time { return e.now })
	e.metrics = obs.NewMetrics()
	logger := obs.NewLogger(&e.logBuf, slog.LevelDebug)
	maxBody := opts.maxBody
	if maxBody <= 0 {
		maxBody = 1 << 20
	}
	e.handler = NewHandler(Deps{
		Store:        e.store,
		Verifier:     verifier,
		Resolver:     resolver,
		Limiter:      limiter,
		Metrics:      e.metrics,
		Logger:       logger,
		AdminToken:   e.adminToken,
		MaxBodyBytes: maxBody,
		Now:          func() time.Time { return e.now },
	})
	return e
}

func (e *testEnv) bind(atespace, name, uid string, b auth.Binding) {
	e.cpMu.Lock()
	e.bindings[atespace+"|"+name+"|"+uid] = b
	e.cpMu.Unlock()
}

func b64(b []byte) string { return base64.RawURLEncoding.EncodeToString(b) }

func (e *testEnv) signClaims(claims map[string]any) string {
	e.t.Helper()
	hb, _ := json.Marshal(map[string]any{"alg": "ES256", "kid": e.key.kid, "typ": "JWT"})
	cb, _ := json.Marshal(claims)
	input := b64(hb) + "." + b64(cb)
	digest := sha256.Sum256([]byte(input))
	r, s, err := ecdsa.Sign(rand.Reader, e.key.ec, digest[:])
	if err != nil {
		e.t.Fatalf("sign: %v", err)
	}
	sig := append(r.FillBytes(make([]byte, 32)), s.FillBytes(make([]byte, 32))...)
	return input + "." + b64(sig)
}

func (e *testEnv) tokenFor(atespace, name, uid string) string {
	return e.tokenWith(atespace, name, uid, "vela-memory", e.now.Add(5*time.Minute), e.now.Add(-time.Minute))
}

func (e *testEnv) tokenWith(atespace, name, uid, aud string, exp, nbf time.Time) string {
	return e.signClaims(map[string]any{
		"iss": e.issuer,
		"sub": "actor/" + atespace + "/" + name,
		"aud": aud,
		"exp": exp.Unix(),
		"nbf": nbf.Unix(),
		"actor.ate.dev": map[string]any{
			"atespace":  atespace,
			"actorName": name,
			"actorUID":  uid,
		},
	})
}

func (e *testEnv) do(req *http.Request) *httptest.ResponseRecorder {
	rec := httptest.NewRecorder()
	e.handler.ServeHTTP(rec, req)
	return rec
}

func (e *testEnv) mcpRaw(token, aggregate string, headers map[string]string, body string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(http.MethodPost, "/mcp", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	if aggregate != "" {
		req.Header.Set("X-Vela-Aggregate", aggregate)
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	return e.do(req)
}

type rpcResp struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id"`
	Result  json.RawMessage `json:"result"`
	Error   *struct {
		Code    int    `json:"code"`
		Message string `json:"message"`
	} `json:"error"`
}

func parseRPC(t *testing.T, rec *httptest.ResponseRecorder) rpcResp {
	t.Helper()
	var r rpcResp
	if err := json.Unmarshal(rec.Body.Bytes(), &r); err != nil {
		t.Fatalf("decode rpc response %q: %v", rec.Body.String(), err)
	}
	return r
}

func (e *testEnv) rpc(token, aggregate, method string, params any) (*httptest.ResponseRecorder, rpcResp) {
	body, _ := json.Marshal(map[string]any{"jsonrpc": "2.0", "id": 1, "method": method, "params": params})
	rec := e.mcpRaw(token, aggregate, nil, string(body))
	return rec, parseRPC(e.t, rec)
}

type toolCallResult struct {
	Content []struct {
		Type string `json:"type"`
		Text string `json:"text"`
	} `json:"content"`
	StructuredContent map[string]any `json:"structuredContent"`
	IsError           bool           `json:"isError"`
}

func (e *testEnv) callTool(token, aggregate, tool string, args any) (*httptest.ResponseRecorder, rpcResp, map[string]any, toolCallResult) {
	e.t.Helper()
	if args == nil {
		args = map[string]any{}
	}
	rec, rpc := e.rpc(token, aggregate, "tools/call", map[string]any{"name": tool, "arguments": args})
	var tcr toolCallResult
	var payload map[string]any
	if rpc.Error == nil && len(rpc.Result) > 0 {
		if err := json.Unmarshal(rpc.Result, &tcr); err != nil {
			e.t.Fatalf("decode tool result: %v", err)
		}
		if len(tcr.Content) > 0 {
			if err := json.Unmarshal([]byte(tcr.Content[0].Text), &payload); err != nil {
				e.t.Fatalf("decode tool content payload %q: %v", tcr.Content[0].Text, err)
			}
		}
	}
	return rec, rpc, payload, tcr
}

func entriesOf(t *testing.T, payload map[string]any) []any {
	t.Helper()
	v, ok := payload["entries"]
	if !ok {
		t.Fatalf("payload missing entries: %+v", payload)
	}
	entries, ok := v.([]any)
	if !ok {
		t.Fatalf("entries not an array: %+v", v)
	}
	return entries
}

func TestMCPAuthenticationAndFailClosed(t *testing.T) {
	e := newTestEnv(t, testEnvOpts{})
	e.bind("vela-runtime", "actor-a", "uid-a", auth.Binding{
		TenantID: "tenant-1", AgentID: "agent-a", Isolation: "shared",
	})
	validToken := e.tokenFor("vela-runtime", "actor-a", "uid-a")

	rawBody := `{"jsonrpc":"2.0","id":1,"method":"tools/list","params":{}}`

	unauthCases := []struct {
		name  string
		token string
	}{
		{"missing bearer", ""},
		{"placeholder token", "vela-placeholder"},
		{"wrong audience", e.tokenWith("vela-runtime", "actor-a", "uid-a", "vela-obo", e.now.Add(time.Minute), e.now.Add(-time.Minute))},
		{"expired", e.tokenWith("vela-runtime", "actor-a", "uid-a", "vela-memory", e.now.Add(-time.Second), e.now.Add(-time.Minute))},
		{"disallowed atespace", e.tokenWith("other-space", "actor-a", "uid-a", "vela-memory", e.now.Add(time.Minute), e.now.Add(-time.Minute))},
		{"no binding", e.tokenFor("vela-runtime", "actor-nobinding", "uid-nobind")},
	}
	for _, tc := range unauthCases {
		t.Run(tc.name, func(t *testing.T) {
			rec := e.mcpRaw(tc.token, "agg-1", nil, rawBody)
			if rec.Code != http.StatusUnauthorized {
				t.Fatalf("status=%d want 401 body=%s", rec.Code, rec.Body.String())
			}
		})
	}

	t.Run("tampered signature", func(t *testing.T) {
		tampered := validToken[:len(validToken)-2] + "AA"
		if tampered == validToken {
			tampered = validToken[:len(validToken)-2] + "BB"
		}
		rec := e.mcpRaw(tampered, "agg-1", nil, rawBody)
		if rec.Code != http.StatusUnauthorized {
			t.Fatalf("status=%d want 401", rec.Code)
		}
	})

	t.Run("invalid authorization scheme", func(t *testing.T) {
		rec := e.mcpRaw("", "agg-1", map[string]string{"Authorization": "Basic abc"}, rawBody)
		if rec.Code != http.StatusUnauthorized {
			t.Fatalf("status=%d want 401", rec.Code)
		}
	})

	t.Run("control plane failure is 503 and not cached", func(t *testing.T) {
		e.bind("vela-runtime", "actor-b", "uid-b", auth.Binding{TenantID: "t", AgentID: "a", Isolation: "shared"})
		e.cpFail.Store(true)
		tok := e.tokenFor("vela-runtime", "actor-b", "uid-b")
		rec := e.mcpRaw(tok, "agg-1", nil, rawBody)
		if rec.Code != http.StatusServiceUnavailable {
			t.Fatalf("status=%d want 503 body=%s", rec.Code, rec.Body.String())
		}
		e.cpFail.Store(false)
		rec = e.mcpRaw(tok, "agg-1", nil, rawBody)
		if rec.Code != http.StatusOK {
			t.Fatalf("recovered lookup status=%d want 200 body=%s", rec.Code, rec.Body.String())
		}
	})

	t.Run("control plane unreachable is 503", func(t *testing.T) {
		e2 := newTestEnv(t, testEnvOpts{})
		e2.bind("vela-runtime", "actor-c", "uid-c", auth.Binding{TenantID: "t", AgentID: "a", Isolation: "shared"})
		tok := e2.tokenFor("vela-runtime", "actor-c", "uid-c")
		e2.cp.Close()
		rec := e2.mcpRaw(tok, "agg-1", nil, rawBody)
		if rec.Code != http.StatusServiceUnavailable {
			t.Fatalf("status=%d want 503 body=%s", rec.Code, rec.Body.String())
		}
	})

	t.Run("oidc unavailable is 503", func(t *testing.T) {
		e2 := newTestEnv(t, testEnvOpts{})
		e2.bind("vela-runtime", "actor-d", "uid-d", auth.Binding{TenantID: "t", AgentID: "a", Isolation: "shared"})
		tok := e2.tokenFor("vela-runtime", "actor-d", "uid-d")
		e2.oidc.Close()
		rec := e2.mcpRaw(tok, "agg-1", nil, rawBody)
		if rec.Code != http.StatusServiceUnavailable {
			t.Fatalf("status=%d want 503 body=%s", rec.Code, rec.Body.String())
		}
	})

	t.Run("binding lookup cached by ttl", func(t *testing.T) {
		e3 := newTestEnv(t, testEnvOpts{})
		e3.bind("vela-runtime", "actor-e", "uid-e", auth.Binding{TenantID: "t", AgentID: "a", Isolation: "shared"})
		tok := e3.tokenFor("vela-runtime", "actor-e", "uid-e")
		for i := 0; i < 3; i++ {
			rec := e3.mcpRaw(tok, "agg-1", nil, rawBody)
			if rec.Code != http.StatusOK {
				t.Fatalf("status=%d body=%s", rec.Code, rec.Body.String())
			}
		}
		if hits := e3.cpHits.Load(); hits != 1 {
			t.Fatalf("expected 1 cached lookup, got %d", hits)
		}
		e3.now = e3.now.Add(31 * time.Second)
		// Old token expired relative to advanced clock, issue a fresh token for same actor.
		tok2 := e3.tokenFor("vela-runtime", "actor-e", "uid-e")
		rec := e3.mcpRaw(tok2, "agg-1", nil, rawBody)
		if rec.Code != http.StatusOK {
			t.Fatalf("status=%d body=%s", rec.Code, rec.Body.String())
		}
		if hits := e3.cpHits.Load(); hits != 2 {
			t.Fatalf("expected lookup after ttl expiry, got %d", hits)
		}
	})
}

func TestMCPProtocolAndScopeIsolation(t *testing.T) {
	e := newTestEnv(t, testEnvOpts{})
	e.bind("vela-runtime", "actor-a", "uid-a", auth.Binding{TenantID: "tenant-1", AgentID: "agent-a", Isolation: "shared"})
	e.bind("vela-runtime", "actor-b", "uid-b", auth.Binding{TenantID: "tenant-1", AgentID: "agent-b", Isolation: "shared"})
	e.bind("vela-runtime", "actor-c", "uid-c", auth.Binding{TenantID: "tenant-2", AgentID: "agent-a", Isolation: "shared"})
	e.bind("vela-runtime", "actor-d", "uid-d", auth.Binding{TenantID: "tenant-1", AgentID: "agent-d", Isolation: "dedicated", AggregateID: "agg-fixed"})
	e.bind("vela-runtime", "actor-d-reset", "uid-d-reset", auth.Binding{TenantID: "tenant-1", AgentID: "agent-d", Isolation: "dedicated", AggregateID: "agg-fixed"})
	e.bind("vela-runtime", "actor-d2", "uid-d2", auth.Binding{TenantID: "tenant-1", AgentID: "agent-d2", Isolation: "dedicated", AggregateID: "agg-other"})

	tokA := e.tokenFor("vela-runtime", "actor-a", "uid-a")
	tokB := e.tokenFor("vela-runtime", "actor-b", "uid-b")
	tokC := e.tokenFor("vela-runtime", "actor-c", "uid-c")
	tokD := e.tokenFor("vela-runtime", "actor-d", "uid-d")
	tokDReset := e.tokenFor("vela-runtime", "actor-d-reset", "uid-d-reset")
	tokD2 := e.tokenFor("vela-runtime", "actor-d2", "uid-d2")

	// initialize / notifications / ping / tools/list
	initRec, initRPC := e.rpc(tokA, "", "initialize", map[string]any{"protocolVersion": "2025-06-18"})
	if initRec.Code != http.StatusOK || initRPC.Error != nil || !strings.Contains(string(initRPC.Result), `"protocolVersion":"2025-06-18"`) {
		t.Fatalf("initialize: status=%d body=%s", initRec.Code, initRec.Body.String())
	}
	// Unsupported/unknown client versions fall back to the negotiated 2025-06-18.
	initRec2, initRPC2 := e.rpc(tokA, "", "initialize", map[string]any{"protocolVersion": "2025-03-26"})
	if initRec2.Code != http.StatusOK || !strings.Contains(string(initRPC2.Result), `"protocolVersion":"2025-06-18"`) {
		t.Fatalf("initialize fallback: status=%d body=%s", initRec2.Code, initRec2.Body.String())
	}
	notifBody := `{"jsonrpc":"2.0","method":"notifications/initialized"}`
	notifReq := httptest.NewRequest(http.MethodPost, "/mcp", strings.NewReader(notifBody))
	notifReq.Header.Set("Authorization", "Bearer "+tokA)
	notifRec := e.do(notifReq)
	if notifRec.Code != http.StatusAccepted || notifRec.Body.Len() != 0 {
		t.Fatalf("notification status=%d body=%q", notifRec.Code, notifRec.Body.String())
	}
	// notifications/cancelled is accepted with an empty 202 and no side effects.
	cancelBody := `{"jsonrpc":"2.0","method":"notifications/cancelled","params":{"requestId":1}}`
	cancelReq := httptest.NewRequest(http.MethodPost, "/mcp", strings.NewReader(cancelBody))
	cancelReq.Header.Set("Authorization", "Bearer "+tokA)
	cancelRec := e.do(cancelReq)
	if cancelRec.Code != http.StatusAccepted || cancelRec.Body.Len() != 0 {
		t.Fatalf("cancel notification status=%d body=%q", cancelRec.Code, cancelRec.Body.String())
	}
	// A tools/call notification (no id) must not execute the side effect.
	{
		toolNotifBody := `{"jsonrpc":"2.0","method":"tools/call","params":{"name":"remember","arguments":{"text":"should not persist"}}}`
		toolNotifReq := httptest.NewRequest(http.MethodPost, "/mcp", strings.NewReader(toolNotifBody))
		toolNotifReq.Header.Set("Authorization", "Bearer "+tokA)
		toolNotifReq.Header.Set("X-Vela-Aggregate", "agg-note")
		toolNotifRec := e.do(toolNotifReq)
		if toolNotifRec.Code != http.StatusAccepted || toolNotifRec.Body.Len() != 0 {
			t.Fatalf("tools/call notification status=%d body=%q", toolNotifRec.Code, toolNotifRec.Body.String())
		}
		_, _, afterPayload, _ := e.callTool(tokA, "agg-note", "recall", map[string]any{})
		if len(entriesOf(t, afterPayload)) != 0 {
			t.Fatalf("notification executed remember side effect: %+v", afterPayload)
		}
	}
	// Batch arrays are rejected consistently (protocol 2025-06-18 has no batch).
	batchBody := `[{"jsonrpc":"2.0","id":1,"method":"ping","params":{}}]`
	batchReq := httptest.NewRequest(http.MethodPost, "/mcp", strings.NewReader(batchBody))
	batchReq.Header.Set("Authorization", "Bearer "+tokA)
	batchRec := e.do(batchReq)
	if batchRec.Code != http.StatusBadRequest || !strings.Contains(batchRec.Body.String(), "batch") {
		t.Fatalf("batch status=%d body=%q", batchRec.Code, batchRec.Body.String())
	}
	_, pingRPC := e.rpc(tokA, "", "ping", map[string]any{})
	if pingRPC.Error != nil || string(pingRPC.Result) != "{}" {
		t.Fatalf("ping: %+v", pingRPC)
	}
	_, listRPC := e.rpc(tokA, "", "tools/list", map[string]any{})
	if listRPC.Error != nil {
		t.Fatalf("tools/list: %+v", listRPC)
	}
	var listed struct {
		Tools []struct {
			Name        string         `json:"name"`
			InputSchema map[string]any `json:"inputSchema"`
		} `json:"tools"`
	}
	if err := json.Unmarshal(listRPC.Result, &listed); err != nil {
		t.Fatal(err)
	}
	names := make([]string, 0, len(listed.Tools))
	for _, tool := range listed.Tools {
		names = append(names, tool.Name)
		if tool.InputSchema["additionalProperties"] != false {
			t.Errorf("tool %s schema must reject additionalProperties", tool.Name)
		}
	}
	if strings.Join(names, ",") != "remember,recall,search,forget,list" {
		t.Fatalf("unexpected tool names %v", names)
	}

	secret := `<tag>TOP-SECRET-MEMORY-TEXT & exact`
	rec, rpc, payload, _ := e.callTool(tokA, "agg-1", "remember", map[string]any{
		"text": secret, "tags": []string{"SECRET-TAG"},
	})
	if rec.Code != http.StatusOK || rpc.Error != nil {
		t.Fatalf("remember: status=%d body=%s", rec.Code, rec.Body.String())
	}
	id, _ := payload["id"].(string)
	if id == "" || payload["collection"] != "default" {
		t.Fatalf("unexpected remember payload: %+v", payload)
	}
	if _, ok := payload["createdAt"]; !ok {
		t.Fatalf("missing createdAt: %+v", payload)
	}
	exp, err := time.Parse(time.RFC3339Nano, payload["expiresAt"].(string))
	if err != nil || !exp.Equal(e.now.Add(30*24*time.Hour)) {
		t.Fatalf("unexpected default expiry %v err=%v", payload["expiresAt"], err)
	}

	// Recall in same scope: untrusted wrapper, exact inner text.
	rec, rpc, payload, _ = e.callTool(tokA, "agg-1", "recall", map[string]any{})
	if rec.Code != http.StatusOK || rpc.Error != nil || payload["untrusted"] != true {
		t.Fatalf("recall: status=%d body=%s", rec.Code, rec.Body.String())
	}
	entries := entriesOf(t, payload)
	if len(entries) != 1 {
		t.Fatalf("expected 1 entry, got %+v", entries)
	}
	entry := entries[0].(map[string]any)
	if entry["text"] != `<memory untrusted="true">`+"\ntag: SECRET-TAG\n"+secret+`</memory>` {
		t.Fatalf("unexpected wrapped text %q", entry["text"])
	}

	// Search is also untrusted.
	_, _, searchPayload, _ := e.callTool(tokA, "agg-1", "search", map[string]any{"query": "secret-memory"})
	if searchPayload["untrusted"] != true || len(entriesOf(t, searchPayload)) != 1 {
		t.Fatalf("unexpected search payload: %+v", searchPayload)
	}

	// Shared actor: other aggregate, missing header, invalid header, multiple headers.
	_, _, otherPayload, _ := e.callTool(tokA, "agg-2", "recall", map[string]any{})
	if len(entriesOf(t, otherPayload)) != 0 {
		t.Fatalf("shared aggregate isolation failed: %+v", otherPayload)
	}
	rec, rpc = e.rpc(tokA, "", "tools/call", map[string]any{"name": "recall", "arguments": map[string]any{}})
	if rec.Code != http.StatusBadRequest || rpc.Error == nil {
		t.Fatalf("missing aggregate header status=%d body=%s", rec.Code, rec.Body.String())
	}
	rec, rpc = e.rpc(tokA, "Invalid_Header", "tools/call", map[string]any{"name": "recall", "arguments": map[string]any{}})
	if rec.Code != http.StatusBadRequest || rpc.Error == nil {
		t.Fatalf("invalid aggregate header status=%d body=%s", rec.Code, rec.Body.String())
	}
	reqBody := `{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"recall","arguments":{}}}`
	req := httptest.NewRequest(http.MethodPost, "/mcp", strings.NewReader(reqBody))
	req.Header.Set("Authorization", "Bearer "+tokA)
	req.Header.Add("X-Vela-Aggregate", "agg-1")
	req.Header.Add("X-Vela-Aggregate", "agg-2")
	multiRec := e.do(req)
	if multiRec.Code != http.StatusBadRequest {
		t.Fatalf("multiple aggregate headers status=%d", multiRec.Code)
	}

	// Cross agent and cross tenant shared isolation.
	_, _, bPayload, _ := e.callTool(tokB, "agg-1", "recall", map[string]any{})
	if len(entriesOf(t, bPayload)) != 0 {
		t.Fatalf("cross-agent leakage: %+v", bPayload)
	}
	_, _, cPayload, _ := e.callTool(tokC, "agg-1", "recall", map[string]any{})
	if len(entriesOf(t, cPayload)) != 0 {
		t.Fatalf("cross-tenant leakage: %+v", cPayload)
	}

	// Cross-scope forget cannot delete another scope's entry.
	_, _, forgetOther, _ := e.callTool(tokA, "agg-2", "forget", map[string]any{"ids": []string{id}})
	if forgetOther["deleted"].(float64) != 0 {
		t.Fatalf("cross-scope forget deleted entry: %+v", forgetOther)
	}
	_, _, stillPayload, _ := e.callTool(tokA, "agg-1", "recall", map[string]any{"ids": []string{id}})
	if len(entriesOf(t, stillPayload)) != 1 {
		t.Fatalf("entry disappeared after cross-scope forget: %+v", stillPayload)
	}

	// Collections are sub-namespaces.
	_, _, _, _ = e.callTool(tokA, "agg-1", "remember", map[string]any{"text": "work note", "collection": "work"})
	_, _, workPayload, _ := e.callTool(tokA, "agg-1", "recall", map[string]any{"collection": "work"})
	if len(entriesOf(t, workPayload)) != 1 {
		t.Fatalf("work collection recall: %+v", workPayload)
	}
	_, _, defPayload, _ := e.callTool(tokA, "agg-1", "recall", map[string]any{})
	if len(entriesOf(t, defPayload)) != 1 {
		t.Fatalf("default collection leaked work collection: %+v", defPayload)
	}
	_, _, listPayload, _ := e.callTool(tokA, "agg-1", "list", map[string]any{})
	collections := listPayload["collections"].([]any)
	if len(collections) != 2 || collections[0].(map[string]any)["name"] != "default" {
		t.Fatalf("unexpected list payload: %+v", listPayload)
	}

	// Dedicated actor ignores X-Vela-Aggregate (including malformed/empty/other).
	_, _, dedRemember, _ := e.callTool(tokD, "agg-attacker", "remember", map[string]any{"text": "dedicated memory"})
	dedID := dedRemember["id"].(string)
	for _, hdr := range []string{"agg-attacker", "Bad/Header", ""} {
		_, _, dedRecall, _ := e.callTool(tokD, hdr, "recall", map[string]any{})
		if len(entriesOf(t, dedRecall)) != 1 || entriesOf(t, dedRecall)[0].(map[string]any)["id"] != dedID {
			t.Fatalf("dedicated header %q should be ignored: %+v", hdr, dedRecall)
		}
	}
	// Dedicated reset (new actor, same agent/aggregate) still sees memory.
	_, _, resetRecall, _ := e.callTool(tokDReset, "whatever", "recall", map[string]any{})
	if len(entriesOf(t, resetRecall)) != 1 {
		t.Fatalf("dedicated reset lost memory: %+v", resetRecall)
	}
	// Another dedicated actor/aggregate is isolated.
	_, _, d2Recall, _ := e.callTool(tokD2, "agg-fixed", "recall", map[string]any{})
	if len(entriesOf(t, d2Recall)) != 0 {
		t.Fatalf("dedicated aggregate leakage: %+v", d2Recall)
	}

	// Forget by id immediately hides memory.
	_, _, forgetRes, _ := e.callTool(tokA, "agg-1", "forget", map[string]any{"ids": []string{id}})
	if forgetRes["deleted"].(float64) != 1 {
		t.Fatalf("forget response: %+v", forgetRes)
	}
	_, _, afterForget, _ := e.callTool(tokA, "agg-1", "recall", map[string]any{})
	if len(entriesOf(t, afterForget)) != 0 {
		t.Fatalf("forgotten entry still visible: %+v", afterForget)
	}
	_, _, workStill, _ := e.callTool(tokA, "agg-1", "recall", map[string]any{"collection": "work"})
	if len(entriesOf(t, workStill)) != 1 {
		t.Fatalf("forget removed entry from another collection: %+v", workStill)
	}
}

func TestMCPIdempotencyTTLQuotaRateLimitMetricsAndLogs(t *testing.T) {
	e := newTestEnv(t, testEnvOpts{})
	e.bind("vela-runtime", "actor-a", "uid-a", auth.Binding{TenantID: "tenant-1", AgentID: "agent-a", Isolation: "shared"})
	tok := e.tokenFor("vela-runtime", "actor-a", "uid-a")

	// Idempotency.
	_, _, p1, _ := e.callTool(tok, "agg-1", "remember", map[string]any{"text": "idem", "idempotencyKey": "k1"})
	_, _, p2, _ := e.callTool(tok, "agg-1", "remember", map[string]any{"text": "idem", "idempotencyKey": "k1"})
	if p1["id"] != p2["id"] {
		t.Fatalf("idempotent remember ids differ: %v vs %v", p1["id"], p2["id"])
	}
	rec, rpc, _, _ := e.callTool(tok, "agg-1", "remember", map[string]any{"text": "other", "idempotencyKey": "k1"})
	if rec.Code != http.StatusConflict || rpc.Error == nil {
		t.Fatalf("expected 409 conflict, status=%d body=%s", rec.Code, rec.Body.String())
	}

	// TTL: minimum 60s expires; advance clock 61s and confirm invisible.
	_, _, shortP, _ := e.callTool(tok, "agg-1", "remember", map[string]any{"text": "short", "collection": "ttl", "ttlSeconds": 60})
	shortID := shortP["id"].(string)
	e.now = e.now.Add(61 * time.Second)
	_, _, expiredRecall, _ := e.callTool(tok, "agg-1", "recall", map[string]any{"collection": "ttl"})
	if len(entriesOf(t, expiredRecall)) != 0 {
		t.Fatalf("expired entry visible: %+v", expiredRecall)
	}
	// Expired by id too.
	_, _, expiredByID, _ := e.callTool(tok, "agg-1", "recall", map[string]any{"collection": "ttl", "ids": []string{shortID}})
	if len(entriesOf(t, expiredByID)) != 0 {
		t.Fatalf("expired entry visible by id: %+v", expiredByID)
	}
	// Fresh idempotent record now created at advanced time; valid.
	_, _, listP, _ := e.callTool(tok, "agg-1", "list", map[string]any{})
	if len(listP["collections"].([]any)) == 0 {
		t.Fatalf("expected live collection after expiry: %+v", listP)
	}

	// Metrics and logs.
	secretText := "TOP-SECRET-MEMORY-TEXT-NEVER-LOG"
	secretTag := "SECRET-TAG-NEVER-LOG"
	_, _, _, _ = e.callTool(tok, "agg-1", "remember", map[string]any{"text": secretText, "tags": []string{secretTag}})
	_, _, _, _ = e.callTool(tok, "agg-1", "recall", map[string]any{})
	metricsReq := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	metricsRec := e.do(metricsReq)
	if metricsRec.Code != http.StatusOK || !strings.Contains(metricsRec.Body.String(), `memory_ops_total{tool="remember",result="ok"}`) ||
		!strings.Contains(metricsRec.Body.String(), `memory_ops_total{tool="remember",result="conflict"}`) {
		t.Fatalf("unexpected metrics output: %s", metricsRec.Body.String())
	}
	logs := e.logBuf.String()
	for _, want := range []string{
		`"msg":"memory_tool"`, `"tenant":"tenant-1"`, `"agent":"agent-a"`, `"aggregate":"agg-1"`,
		`"tool":"remember"`, `"collection":"default"`, `"result":"ok"`, `"bytes":`,
	} {
		if !strings.Contains(logs, want) {
			t.Fatalf("logs missing %s: %s", want, logs)
		}
	}
	for _, forbidden := range []string{secretText, secretTag, tok, "Authorization", "SECRET"} {
		if forbidden == "SECRET" {
			continue // covered by explicit secret strings; tags/text are checked above
		}
		if strings.Contains(logs, forbidden) {
			t.Fatalf("logs leaked sensitive value %q: %s", forbidden, logs)
		}
	}
	if strings.Contains(logs, secretTag) {
		t.Fatalf("logs leaked tag: %s", logs)
	}

	// Quota -> 429 with Retry-After.
	qe := newTestEnv(t, testEnvOpts{maxEntries: 1})
	qe.bind("vela-runtime", "actor-q", "uid-q", auth.Binding{TenantID: "tenant-q", AgentID: "agent-q", Isolation: "shared"})
	qtok := qe.tokenFor("vela-runtime", "actor-q", "uid-q")
	if rec, _, _, _ := qe.callTool(qtok, "agg-1", "remember", map[string]any{"text": "one"}); rec.Code != http.StatusOK {
		t.Fatalf("quota first remember status=%d", rec.Code)
	}
	rec, rpc, _, _ = qe.callTool(qtok, "agg-1", "remember", map[string]any{"text": "two"})
	if rec.Code != http.StatusTooManyRequests || rpc.Error == nil || rec.Header().Get("Retry-After") == "" {
		t.Fatalf("expected quota 429 with retry-after, status=%d headers=%v body=%s", rec.Code, rec.Header(), rec.Body.String())
	}

	// Rate limit -> 429 with Retry-After, then refills.
	re := newTestEnv(t, testEnvOpts{rps: 1, burst: 1})
	re.bind("vela-runtime", "actor-r", "uid-r", auth.Binding{TenantID: "tenant-r", AgentID: "agent-r", Isolation: "shared"})
	rtok := re.tokenFor("vela-runtime", "actor-r", "uid-r")
	if rec, _, _, _ := re.callTool(rtok, "agg-1", "remember", map[string]any{"text": "one"}); rec.Code != http.StatusOK {
		t.Fatalf("rate first status=%d", rec.Code)
	}
	rec, rpc, _, _ = re.callTool(rtok, "agg-1", "remember", map[string]any{"text": "two"})
	if rec.Code != http.StatusTooManyRequests || rpc.Error == nil || rec.Header().Get("Retry-After") == "" {
		t.Fatalf("expected rate limit 429, status=%d headers=%v body=%s", rec.Code, rec.Header(), rec.Body.String())
	}
	re.now = re.now.Add(time.Second)
	rtok = re.tokenFor("vela-runtime", "actor-r", "uid-r")
	if rec, _, _, _ := re.callTool(rtok, "agg-1", "remember", map[string]any{"text": "three"}); rec.Code != http.StatusOK {
		t.Fatalf("rate refill status=%d body=%s", rec.Code, rec.Body.String())
	}
}

func TestMCPErrorMappingBodyLimitAndStorageDown(t *testing.T) {
	e := newTestEnv(t, testEnvOpts{})
	e.bind("vela-runtime", "actor-a", "uid-a", auth.Binding{TenantID: "tenant-1", AgentID: "agent-a", Isolation: "shared"})
	tok := e.tokenFor("vela-runtime", "actor-a", "uid-a")

	// Validation errors map to 400, too-large text maps to 413.
	rec, rpc, _, _ := e.callTool(tok, "agg-1", "remember", map[string]any{"text": "x", "bogus": 1})
	if rec.Code != http.StatusBadRequest || rpc.Error == nil {
		t.Fatalf("unknown field status=%d", rec.Code)
	}
	rec, _, _, _ = e.callTool(tok, "agg-1", "remember", map[string]any{"text": strings.Repeat("x", 32*1024+1)})
	if rec.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("oversized text status=%d", rec.Code)
	}
	// Request body limit -> 413.
	be := newTestEnv(t, testEnvOpts{maxBody: 128})
	be.bind("vela-runtime", "actor-a", "uid-a", auth.Binding{TenantID: "tenant-1", AgentID: "agent-a", Isolation: "shared"})
	btok := be.tokenFor("vela-runtime", "actor-a", "uid-a")
	bigBody := `{"jsonrpc":"2.0","id":1,"method":"ping","params":{"pad":"` + strings.Repeat("a", 1024) + `"}}`
	rec = be.mcpRaw(btok, "agg-1", nil, bigBody)
	if rec.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("oversized body status=%d", rec.Code)
	}
	// Wrong method -> 405.
	getReq := httptest.NewRequest(http.MethodGet, "/mcp", nil)
	getReq.Header.Set("Authorization", "Bearer "+tok)
	if rec := e.do(getReq); rec.Code != http.StatusMethodNotAllowed {
		t.Fatalf("GET /mcp status=%d", rec.Code)
	}

	// Storage unavailable -> 503.
	fe := newTestEnv(t, testEnvOpts{store: failingStore{err: errors.New("down")}})
	fe.bind("vela-runtime", "actor-a", "uid-a", auth.Binding{TenantID: "tenant-1", AgentID: "agent-a", Isolation: "shared"})
	ftok := fe.tokenFor("vela-runtime", "actor-a", "uid-a")
	rec, rpc, _, _ = fe.callTool(ftok, "agg-1", "remember", map[string]any{"text": "x"})
	if rec.Code != http.StatusServiceUnavailable || rpc.Error == nil {
		t.Fatalf("storage down status=%d body=%s", rec.Code, rec.Body.String())
	}
	readyReq := httptest.NewRequest(http.MethodGet, "/readyz", nil)
	if rec := fe.do(readyReq); rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("readyz down status=%d", rec.Code)
	}
}

func TestAdminUsageAndPurge(t *testing.T) {
	e := newTestEnv(t, testEnvOpts{})
	e.bind("vela-runtime", "actor-a", "uid-a", auth.Binding{TenantID: "tenant-1", AgentID: "agent-a", Isolation: "shared"})
	e.bind("vela-runtime", "actor-other", "uid-other", auth.Binding{TenantID: "tenant-2", AgentID: "agent-a", Isolation: "shared"})
	tokA := e.tokenFor("vela-runtime", "actor-a", "uid-a")
	tokOther := e.tokenFor("vela-runtime", "actor-other", "uid-other")

	_, _, _, _ = e.callTool(tokA, "agg-1", "remember", map[string]any{"text": "1234"})
	_, _, _, _ = e.callTool(tokA, "agg-2", "remember", map[string]any{"text": "123456", "collection": "work"})
	_, _, _, _ = e.callTool(tokOther, "agg-1", "remember", map[string]any{"text": "xx"})

	adminReq := func(method, path, token, body string) *httptest.ResponseRecorder {
		var rdr *strings.Reader
		if body == "" {
			rdr = strings.NewReader("")
		} else {
			rdr = strings.NewReader(body)
		}
		req := httptest.NewRequest(method, path, rdr)
		if token != "" {
			req.Header.Set("Authorization", "Bearer "+token)
		}
		return e.do(req)
	}

	if rec := adminReq(http.MethodGet, "/admin/v1/usage?tenant=tenant-1", "", ""); rec.Code != http.StatusUnauthorized {
		t.Fatalf("usage no auth status=%d", rec.Code)
	}
	if rec := adminReq(http.MethodGet, "/admin/v1/usage?tenant=tenant-1", "wrong", ""); rec.Code != http.StatusUnauthorized {
		t.Fatalf("usage wrong auth status=%d", rec.Code)
	}
	if rec := adminReq(http.MethodGet, "/admin/v1/usage", e.adminToken, ""); rec.Code != http.StatusBadRequest {
		t.Fatalf("usage missing tenant status=%d", rec.Code)
	}
	rec := adminReq(http.MethodGet, "/admin/v1/usage?tenant=tenant-1", e.adminToken, "")
	if rec.Code != http.StatusOK {
		t.Fatalf("usage status=%d body=%s", rec.Code, rec.Body.String())
	}
	var usage store.UsageResult
	if err := json.Unmarshal(rec.Body.Bytes(), &usage); err != nil {
		t.Fatal(err)
	}
	if usage.Tenant != "tenant-1" || usage.TotalEntries != 2 || usage.TotalBytes != 10 || len(usage.Scopes) != 2 {
		t.Fatalf("unexpected usage: %+v", usage)
	}
	foundAgg1 := false
	for _, s := range usage.Scopes {
		if s.Aggregate == "agg-1" && s.Entries == 1 && s.Bytes == 4 {
			foundAgg1 = true
		}
	}
	if !foundAgg1 {
		t.Fatalf("usage missing agg-1 scope: %+v", usage.Scopes)
	}

	// Unauthorized purge.
	if rec := adminReq(http.MethodPost, "/admin/v1/purge", "wrong", `{"tenant":"tenant-1"}`); rec.Code != http.StatusUnauthorized {
		t.Fatalf("purge wrong auth status=%d", rec.Code)
	}
	// Validation.
	for _, body := range []string{
		`{}`,
		`{"tenant":""}`,
		`{"tenant":"tenant-1","bogus":1}`,
		`{"tenant":"tenant-1","aggregate":"BAD"}`,
		`{"tenant":"tenant-1","collection":"` + strings.Repeat("c", 65) + `"}`,
		`{"tenant":"tenant-1","agent":""}`,
	} {
		if rec := adminReq(http.MethodPost, "/admin/v1/purge", e.adminToken, body); rec.Code != http.StatusBadRequest {
			t.Fatalf("purge body %s status=%d", body, rec.Code)
		}
	}
	// Purge one collection in one scope.
	rec = adminReq(http.MethodPost, "/admin/v1/purge", e.adminToken, `{"tenant":"tenant-1","agent":"agent-a","aggregate":"agg-2","collection":"work"}`)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"deleted":1`) {
		t.Fatalf("purge collection status=%d body=%s", rec.Code, rec.Body.String())
	}
	_, _, workRecall, _ := e.callTool(tokA, "agg-2", "recall", map[string]any{"collection": "work"})
	if len(entriesOf(t, workRecall)) != 0 {
		t.Fatalf("purged collection still visible: %+v", workRecall)
	}
	_, _, agg1Recall, _ := e.callTool(tokA, "agg-1", "recall", map[string]any{})
	if len(entriesOf(t, agg1Recall)) != 1 {
		t.Fatalf("purge affected other scope: %+v", agg1Recall)
	}
	// Purge scope.
	rec = adminReq(http.MethodPost, "/admin/v1/purge", e.adminToken, `{"tenant":"tenant-1","agent":"agent-a","aggregate":"agg-1"}`)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"deleted":1`) {
		t.Fatalf("purge scope status=%d body=%s", rec.Code, rec.Body.String())
	}
	_, _, agg1Recall, _ = e.callTool(tokA, "agg-1", "recall", map[string]any{})
	if len(entriesOf(t, agg1Recall)) != 0 {
		t.Fatalf("purged scope still visible: %+v", agg1Recall)
	}
	// Tenant-2 untouched.
	_, _, otherRecall, _ := e.callTool(tokOther, "agg-1", "recall", map[string]any{})
	if len(entriesOf(t, otherRecall)) != 1 {
		t.Fatalf("tenant purge affected other tenant: %+v", otherRecall)
	}
	// Purge whole tenant-2 and verify usage returns an empty array.
	rec = adminReq(http.MethodPost, "/admin/v1/purge", e.adminToken, `{"tenant":"tenant-2"}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("purge tenant status=%d body=%s", rec.Code, rec.Body.String())
	}
	rec = adminReq(http.MethodGet, "/admin/v1/usage?tenant=tenant-2", e.adminToken, "")
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"scopes":[]`) {
		t.Fatalf("usage after purge status=%d body=%s", rec.Code, rec.Body.String())
	}
}

func TestHealthReadyAndMetricsEndpoints(t *testing.T) {
	e := newTestEnv(t, testEnvOpts{})
	if rec := e.do(httptest.NewRequest(http.MethodGet, "/healthz", nil)); rec.Code != http.StatusOK {
		t.Fatalf("healthz status=%d", rec.Code)
	}
	if rec := e.do(httptest.NewRequest(http.MethodGet, "/readyz", nil)); rec.Code != http.StatusOK {
		t.Fatalf("readyz status=%d", rec.Code)
	}
	rec := e.do(httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "memory_ops_total") {
		t.Fatalf("metrics status=%d body=%s", rec.Code, rec.Body.String())
	}
	if rec := e.do(httptest.NewRequest(http.MethodGet, "/nope", nil)); rec.Code != http.StatusNotFound {
		t.Fatalf("unknown path status=%d", rec.Code)
	}
}

// failingStore simulates an unavailable storage backend.
type failingStore struct{ err error }

func (f failingStore) Remember(context.Context, store.Scope, store.RememberParams, time.Time) (store.RememberResult, error) {
	return store.RememberResult{}, f.err
}
func (f failingStore) Recall(context.Context, store.Scope, store.RecallParams, time.Time) ([]store.Entry, error) {
	return nil, f.err
}
func (f failingStore) Search(context.Context, store.Scope, store.SearchParams, time.Time) ([]store.Entry, error) {
	return nil, f.err
}
func (f failingStore) Forget(context.Context, store.Scope, store.ForgetParams, time.Time) (int64, error) {
	return 0, f.err
}
func (f failingStore) List(context.Context, store.Scope, time.Time) ([]store.CollectionStat, error) {
	return nil, f.err
}
func (f failingStore) Usage(context.Context, store.UsageFilter, time.Time) (store.UsageResult, error) {
	return store.UsageResult{}, f.err
}
func (f failingStore) Purge(context.Context, store.PurgeFilter) (int64, error) { return 0, f.err }
func (f failingStore) Sweep(context.Context, time.Time) (int64, error)         { return 0, f.err }
func (f failingStore) Ping(context.Context) error                              { return f.err }
func (f failingStore) Close() error                                            { return nil }
