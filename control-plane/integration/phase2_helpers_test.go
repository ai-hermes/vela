//go:build integration

package integration

import (
	"bufio"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"io"
	"log/slog"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/actor"
	"github.com/ai-hermes/vela/control-plane/internal/api"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/ai-hermes/vela/control-plane/internal/provision"
	"github.com/ai-hermes/vela/control-plane/internal/store"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

type phase2PKI struct {
	routerTLS *actor.RouterTLS
	server    *tls.Config
}

func writePhase2File(t *testing.T, path string, data []byte) {
	t.Helper()
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatal(err)
	}
}

func newPhase2PKI(t *testing.T) *phase2PKI {
	t.Helper()
	dir := t.TempDir()
	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	caTemplate := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "phase2-test-ca"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, caTemplate, caTemplate, &caKey.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	caPath := filepath.Join(dir, "trust-bundle.pem")
	writePhase2File(t, caPath, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: caDER}))
	caCert, err := x509.ParseCertificate(caDER)
	if err != nil {
		t.Fatal(err)
	}
	issue := func(template *x509.Certificate) (*ecdsa.PrivateKey, []byte) {
		key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
		if err != nil {
			t.Fatal(err)
		}
		der, err := x509.CreateCertificate(rand.Reader, template, caCert, &key.PublicKey, caKey)
		if err != nil {
			t.Fatal(err)
		}
		return key, der
	}
	serverKey, serverDER := issue(&x509.Certificate{
		SerialNumber: big.NewInt(2),
		Subject:      pkix.Name{CommonName: "atenet-router.ate-system.svc"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		DNSNames:     []string{"atenet-router.ate-system.svc"},
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
	})
	server := &tls.Config{
		MinVersion:   tls.VersionTLS12,
		Certificates: []tls.Certificate{{Certificate: [][]byte{serverDER, caDER}, PrivateKey: serverKey}},
		ClientAuth:   tls.RequireAnyClientCert,
	}
	identity, err := url.Parse("spiffe://cluster.local/ns/vela-control-plane/sa/vela-control-plane")
	if err != nil {
		t.Fatal(err)
	}
	clientKey, clientDER := issue(&x509.Certificate{
		SerialNumber: big.NewInt(3),
		Subject:      pkix.Name{CommonName: "vela-control-plane"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
		URIs:         []*url.URL{identity},
	})
	keyDER, err := x509.MarshalPKCS8PrivateKey(clientKey)
	if err != nil {
		t.Fatal(err)
	}
	bundle := pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER})
	bundle = append(bundle, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: clientDER})...)
	bundle = append(bundle, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: caDER})...)
	bundlePath := filepath.Join(dir, "credential-bundle.pem")
	writePhase2File(t, bundlePath, bundle)
	material, err := actor.LoadRouterTLS(bundlePath, caPath)
	if err != nil {
		t.Fatal(err)
	}
	return &phase2PKI{routerTLS: material, server: server}
}

// startPhase2Router terminates mTLS CONNECT and forwards to the actor stub.
func startPhase2Router(t *testing.T, pki *phase2PKI, backend string) string {
	t.Helper()
	raw, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	listener := tls.NewListener(raw, pki.server)
	t.Cleanup(func() { _ = listener.Close() })
	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			go func() {
				defer conn.Close()
				reader := bufio.NewReader(conn)
				req, err := http.ReadRequest(reader)
				if err != nil {
					return
				}
				if req.Method != http.MethodConnect || req.Header.Get("ate-target-actor") == "" {
					return
				}
				upstream, err := net.Dial("tcp", backend)
				if err != nil {
					return
				}
				defer upstream.Close()
				_, _ = fmt.Fprint(conn, "HTTP/1.1 200 Connection Established\r\n\r\n")
				done := make(chan struct{})
				go func() {
					_, _ = io.Copy(upstream, reader)
					_ = upstream.Close()
					close(done)
				}()
				_, _ = io.Copy(conn, upstream)
				_ = conn.Close()
				<-done
			}()
		}
	}()
	return raw.Addr().String()
}

type stubSubmission struct {
	requestID string
	tenantID  string
	agentID   string
	status    string
	state     string
	pending   []map[string]any
	inputs    []actor.InputRequest
	usage     json.RawMessage
}

type stubRequestBehavior struct {
	status       string
	state        string
	pending      []map[string]any
	afterStatus  string
	afterState   string
	ignoreCancel bool
	usage        json.RawMessage
}

type phase2ActorStub struct {
	mu            sync.Mutex
	server        *httptest.Server
	atespace      string
	token         string
	prepareStatus int
	prepareCalls  int
	readyCalls    int
	queryCalls    int
	queryStatus   int
	submitCalls   int
	postBeforeGet int
	suspended     bool
	toolCalls     int
	toolPages     map[int64]actor.ToolCallPage
	events        []string
	nextID        int64
	submissions   map[int64]*stubSubmission
	behaviors     map[string]stubRequestBehavior
	uids          map[string]string
	configModes   map[string]string
}

func newPhase2ActorStub(t *testing.T, atespace, token string) *phase2ActorStub {
	t.Helper()
	stub := &phase2ActorStub{
		atespace: atespace, token: token, prepareStatus: http.StatusOK,
		submissions: make(map[int64]*stubSubmission),
		behaviors:   make(map[string]stubRequestBehavior),
		toolPages:   make(map[int64]actor.ToolCallPage),
	}
	stub.server = httptest.NewServer(http.HandlerFunc(stub.serveHTTP))
	t.Cleanup(stub.server.Close)
	return stub
}

func (s *phase2ActorStub) setRequestBehavior(requestID string, behavior stubRequestBehavior) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if behavior.status == "" {
		behavior.status = "placed"
	}
	if behavior.afterStatus == "" {
		behavior.afterStatus = "done"
	}
	s.behaviors[requestID] = behavior
}

func (s *phase2ActorStub) inputCallCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	total := 0
	for _, submission := range s.submissions {
		total += len(submission.inputs)
	}
	return total
}

func (s *phase2ActorStub) submissionInputs(requestID string) []actor.InputRequest {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, submission := range s.submissions {
		if submission.requestID == requestID {
			return append([]actor.InputRequest(nil), submission.inputs...)
		}
	}
	return nil
}

func (s *phase2ActorStub) URL() string { return s.server.URL }

func (s *phase2ActorStub) setPrepareStatus(status int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.prepareStatus = status
}

func (s *phase2ActorStub) readyCallCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.readyCalls
}

func (s *phase2ActorStub) queryCallCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.queryCalls
}

func (s *phase2ActorStub) setQueryStatus(status int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.queryStatus = status
}

// setActorSuspended models a suspended Actor whose runtime cannot be read or
// written until ResumeActor brings it back.
func (s *phase2ActorStub) setActorSuspended(suspended bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.suspended = suspended
}

func (s *phase2ActorStub) postBeforeQueryCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.postBeforeGet
}

func (s *phase2ActorStub) prepareCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.prepareCalls
}

func (s *phase2ActorStub) setToolPage(submissionID int64, page actor.ToolCallPage) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.toolPages[submissionID] = page
}

func (s *phase2ActorStub) eventLog() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.events...)
}

func (s *phase2ActorStub) setUID(name, uid string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.uids == nil {
		s.uids = make(map[string]string)
	}
	s.uids[name] = uid
}

func (s *phase2ActorStub) uidFor(name string) string {
	s.mu.Lock()
	defer s.mu.Unlock()
	if uid := s.uids[name]; uid != "" {
		return uid
	}
	return "uid-" + name
}

func (s *phase2ActorStub) actorNameFromHost(host string) string {
	if name, _, err := net.SplitHostPort(host); err == nil {
		return name
	}
	return host
}

func (s *phase2ActorStub) health(name string) map[string]any {
	return map[string]any{
		"state":     "ready",
		"harnessId": "test:" + s.atespace + "/" + name,
		"identity": map[string]string{
			"atespace": s.atespace, "name": name, "uid": s.uidFor(name),
		},
	}
}

func (s *phase2ActorStub) serveHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Header.Get("Authorization") != "Bearer "+s.token {
		w.WriteHeader(http.StatusUnauthorized)
		return
	}
	actorName := s.actorNameFromHost(r.Host)
	path := r.URL.Path
	switch {
	case r.Method == http.MethodGet && path == "/readyz":
		s.mu.Lock()
		s.readyCalls++
		s.mu.Unlock()
		_ = json.NewEncoder(w).Encode(s.health(actorName))
	case r.Method == http.MethodGet && path == "/health":
		if r.URL.Query().Get("controlPlane") == "1" {
			_ = json.NewEncoder(w).Encode(s.health(actorName))
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]string{
			"state": "ready", "harnessId": "test:" + s.atespace + "/" + actorName,
		})
	case r.Method == http.MethodGet && path == "/capabilities":
		features := map[string]any{"cancel": "cooperative"}
		s.mu.Lock()
		if mode := s.configModes[actorName]; mode != "" {
			features["configRevision"] = mode
		}
		s.mu.Unlock()
		_ = json.NewEncoder(w).Encode(map[string]any{
			"protocolVersion": "2",
			"harness":         domain.HarnessAdapterPiDurable,
			"features":        features,
		})
	case r.Method == http.MethodPost && path == "/prepare-sleep":
		s.mu.Lock()
		s.prepareCalls++
		s.events = append(s.events, "prepare-sleep")
		status := s.prepareStatus
		s.mu.Unlock()
		if status == 0 {
			status = http.StatusOK
		}
		w.WriteHeader(status)
		if status == http.StatusOK {
			_, _ = io.WriteString(w, `{"state":"sleeping"}`)
		} else {
			_, _ = io.WriteString(w, `{"error":"Work remains"}`)
		}
	case r.Method == http.MethodGet && strings.HasSuffix(path, "/tools"):
		id := parseSubmissionID(strings.TrimSuffix(strings.TrimPrefix(path, "/submissions/"), "/tools"))
		s.mu.Lock()
		s.toolCalls++
		s.events = append(s.events, "tools")
		page := s.toolPages[id]
		s.mu.Unlock()
		_ = json.NewEncoder(w).Encode(page)
	case r.Method == http.MethodPost && path == "/submissions":
		var input struct {
			RequestID   string `json:"requestId"`
			AggregateID string `json:"aggregateId"`
			TenantID    string `json:"tenantId"`
			AgentID     string `json:"agentId"`
		}
		if err := json.NewDecoder(r.Body).Decode(&input); err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		s.mu.Lock()
		s.submitCalls++
		if s.queryCalls == 0 {
			s.postBeforeGet++
		}
		for id, sub := range s.submissions {
			if sub.requestID == input.RequestID && sub.tenantID == input.TenantID && sub.agentID == input.AgentID {
				s.mu.Unlock()
				w.WriteHeader(http.StatusAccepted)
				_ = json.NewEncoder(w).Encode(map[string]any{"submissionId": id, "requestId": input.RequestID})
				return
			}
		}
		s.nextID++
		id := s.nextID
		submission := &stubSubmission{requestID: input.RequestID, tenantID: input.TenantID, agentID: input.AgentID, status: "done"}
		if behavior, ok := s.behaviors[input.RequestID]; ok {
			submission.status = behavior.status
			submission.state = behavior.state
			submission.usage = behavior.usage
			for _, pending := range behavior.pending {
				copied := make(map[string]any, len(pending))
				for k, v := range pending {
					copied[k] = v
				}
				submission.pending = append(submission.pending, copied)
			}
		}
		s.submissions[id] = submission
		s.mu.Unlock()
		w.WriteHeader(http.StatusAccepted)
		_ = json.NewEncoder(w).Encode(map[string]any{"submissionId": id, "requestId": input.RequestID})
	case r.Method == http.MethodGet && strings.HasPrefix(path, "/submissions/") && !strings.HasSuffix(path, "/stream"):
		idText := strings.TrimPrefix(path, "/submissions/")
		id := parseSubmissionID(idText)
		s.mu.Lock()
		s.queryCalls++
		if s.suspended {
			s.mu.Unlock()
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = io.WriteString(w, `{"error":"actor is suspended"}`)
			return
		}
		if s.queryStatus != 0 {
			status := s.queryStatus
			s.mu.Unlock()
			w.WriteHeader(status)
			return
		}
		submission, ok := s.submissions[id]
		if !ok {
			s.mu.Unlock()
			w.WriteHeader(http.StatusNotFound)
			return
		}
		body := map[string]any{"status": submission.status}
		if submission.status != "done" && submission.status != "failed" && submission.status != "unanswered" {
			if submission.state != "" {
				body["state"] = submission.state
			}
			if len(submission.pending) > 0 {
				body["pendingInputs"] = submission.pending
			}
		} else if submission.status == "done" {
			body["answerEntry"] = map[string]any{"model": []any{}}
			if len(submission.usage) > 0 {
				body["usage"] = submission.usage
			}
		}
		s.mu.Unlock()
		_ = json.NewEncoder(w).Encode(body)
	case r.Method == http.MethodPost && strings.HasPrefix(path, "/submissions/") && strings.HasSuffix(path, "/input"):
		idText := strings.TrimSuffix(strings.TrimPrefix(path, "/submissions/"), "/input")
		id := parseSubmissionID(idText)
		var input actor.InputRequest
		if err := json.NewDecoder(r.Body).Decode(&input); err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		s.mu.Lock()
		submission, ok := s.submissions[id]
		if !ok {
			s.mu.Unlock()
			w.WriteHeader(http.StatusNotFound)
			_, _ = io.WriteString(w, `{"error":"submission not found"}`)
			return
		}
		if input.Target != "" {
			found := -1
			for i, pending := range submission.pending {
				if pendingID, _ := pending["id"].(string); pendingID == input.Target {
					found = i
					break
				}
			}
			if found < 0 {
				s.mu.Unlock()
				w.WriteHeader(http.StatusNotFound)
				_, _ = io.WriteString(w, `{"error":"pending input not found"}`)
				return
			}
			submission.pending = append(submission.pending[:found], submission.pending[found+1:]...)
		}
		submission.inputs = append(submission.inputs, input)
		if len(submission.pending) == 0 {
			if behavior, ok := s.behaviors[submission.requestID]; ok {
				if behavior.afterStatus != "" {
					submission.status = behavior.afterStatus
					submission.state = behavior.afterState
				}
			} else {
				submission.status = "done"
				submission.state = ""
			}
		}
		s.mu.Unlock()
		w.WriteHeader(http.StatusAccepted)
		_ = json.NewEncoder(w).Encode(map[string]any{
			"submissionId": id, "inputId": "input-" + input.Target + "-" + input.IdempotencyKey, "accepted": true,
		})
	case r.Method == http.MethodPost && strings.HasPrefix(path, "/submissions/") && strings.HasSuffix(path, "/cancel"):
		idText := strings.TrimSuffix(strings.TrimPrefix(path, "/submissions/"), "/cancel")
		id := parseSubmissionID(idText)
		s.mu.Lock()
		submission, ok := s.submissions[id]
		if !ok {
			s.mu.Unlock()
			w.WriteHeader(http.StatusNotFound)
			return
		}
		if !s.behaviors[submission.requestID].ignoreCancel {
			submission.status = "failed"
			submission.state = ""
			submission.pending = nil
		}
		s.mu.Unlock()
		w.WriteHeader(http.StatusOK)
		_ = json.NewEncoder(w).Encode(map[string]any{
			"submissionId": id, "cancel": map[string]string{"state": "aborted"},
		})
	default:
		w.WriteHeader(http.StatusNotFound)
	}
}

func parseSubmissionID(text string) int64 {
	var id int64
	_, _ = fmt.Sscan(text, &id)
	return id
}

func phase2EgressRules(host string) []actor.EgressRule {
	return []actor.EgressRule{{
		TlsPassthrough: &actor.TlsPassthroughRule{
			Hostnames: []string{host},
			Ports:     actor.EgressPorts{Numbers: []int32{5432}},
		},
	}}
}

type stubProber struct{ stub *phase2ActorStub }

func (p stubProber) Probe(_ context.Context, in domain.Registration) (domain.Binding, error) {
	uid := "uid-" + in.ActorName
	if p.stub != nil {
		uid = p.stub.uidFor(in.ActorName)
	}
	return domain.Binding{
		ClusterID: in.ClusterID, Atespace: in.Atespace, ActorName: in.ActorName,
		ActorUID: uid, HarnessID: "test:" + in.Atespace + "/" + in.ActorName,
		CredentialRef: in.CredentialRef,
	}, nil
}

type phase2Env struct {
	ctx         context.Context
	db          *store.Store
	server      *httptest.Server
	ate         *fakeDedicatedAte
	actorStub   *phase2ActorStub
	resolver    *actor.Resolver
	profiles    map[string]actor.Profile
	provisioner *provision.Provisioner
	logger      *slog.Logger
	routerTLS   *actor.RouterTLS
}

func newPhase2Env(t *testing.T, maxAggregates int) *phase2Env {
	return newPhase2EnvWithAudit(t, maxAggregates, false)
}

func newPhase2EnvWithAudit(t *testing.T, maxAggregates int, auditEnabled bool) *phase2Env {
	t.Helper()
	t.Setenv("TEST_ACTOR_TOKEN", "safe-test-actor-token")
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	t.Cleanup(cancel)
	resetInfrastructure(t, ctx)
	db, err := store.Open(ctx, testDatabaseURL, store.WithBusinessAudit(auditEnabled))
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

	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	ate := &fakeDedicatedAte{}
	stub := newPhase2ActorStub(t, "test", "safe-test-actor-token")
	pki := newPhase2PKI(t)
	routerAddr := startPhase2Router(t, pki, strings.TrimPrefix(stub.URL(), "http://"))
	profiles := map[string]actor.Profile{
		"substrate": {
			RouterAddr:    routerAddr,
			Port:          8787,
			Atespaces:     []string{"test", "vela-runtime"},
			CredentialEnv: map[string]string{"vela": "TEST_ACTOR_TOKEN"},
			ActorTemplate: "runtime-template",
			EgressRules:   phase2EgressRules("pg-direct-tls.vela-runtime.svc.cluster.local"),
		},
	}
	exemptions, err := actor.NewCredentialEnvExemptions([]actor.CredentialEnvExemption{
		{Profile: "substrate", Keys: []string{"vela"}, ExpiresAt: "2099-01-01T00:00:00Z"},
	})
	if err != nil {
		t.Fatal(err)
	}
	resolver, err := actor.NewResolver(db, profiles, 2*time.Second, pki.routerTLS, actor.WithCredentialEnvExemptions(exemptions))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(resolver.Close)
	provisioner := &provision.Provisioner{
		Store: db, Ate: ate, Prober: stubProber{stub: stub}, Resolver: resolver, Profiles: profiles,
		Logger: logger, Lease: time.Minute, WaitPoll: 5 * time.Millisecond,
		MaxAggregatesPerAgent: maxAggregates,
		RetryBase:             30 * time.Second,
		RetryMax:              10 * time.Minute,
	}
	t.Cleanup(provisioner.Close)
	server := httptest.NewServer(api.API{
		Store: db, Health: db, AdminToken: adminToken, Prober: fakeProber{},
		AuditEventsEnabled: auditEnabled,
		Provisioner:        provisioner, ProvisionTimeout: 5 * time.Second,
		EventPollInterval: 10 * time.Millisecond, Logger: logger,
	}.Router())
	t.Cleanup(server.Close)
	return &phase2Env{
		ctx: ctx, db: db, server: server, ate: ate, actorStub: stub,
		resolver: resolver, profiles: profiles, provisioner: provisioner,
		logger: logger, routerTLS: pki.routerTLS,
	}
}

func (e *phase2Env) registerDedicated(t *testing.T, name string) domain.RegisteredAgent {
	t.Helper()
	return registerAgentWithPolicy(t, e.server.URL, "integration", name, "dedicated")
}

func (e *phase2Env) createRequest(t *testing.T, agent domain.RegisteredAgent, requestID, aggregateID string) domain.Request {
	t.Helper()
	var result struct {
		Request domain.Request `json:"request"`
		Created bool           `json:"created"`
	}
	call(t, e.server.URL, "POST", "/v1/agents/"+agent.Agent.ID.String()+"/requests", testAPIToken,
		map[string]string{"requestId": requestID, "prompt": "hello", "aggregateId": aggregateID}, 202, &result)
	return result.Request
}

func (e *phase2Env) exec(t *testing.T, sql string, args ...any) {
	t.Helper()
	conn, err := pgx.Connect(e.ctx, testDatabaseURL)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(e.ctx)
	if _, err := conn.Exec(e.ctx, sql, args...); err != nil {
		t.Fatal(err)
	}
}

func (e *phase2Env) aggregateRecord(t *testing.T, agentID uuid.UUID, aggregateID string) domain.AggregateBindingRecord {
	t.Helper()
	record, err := e.db.GetAggregateBinding(e.ctx, "integration", agentID, aggregateID)
	if err != nil {
		t.Fatal(err)
	}
	return record
}

func (e *phase2Env) completeRequest(t *testing.T, requestID uuid.UUID) {
	t.Helper()
	e.exec(t, `UPDATE vela.agent_requests SET status='completed', updated_at=clock_timestamp() WHERE id=$1`, requestID)
}

func (e *phase2Env) ageAggregate(t *testing.T, agentID uuid.UUID, aggregateID string, age time.Duration) {
	t.Helper()
	e.exec(t, `UPDATE vela.aggregate_bindings
SET last_activity_at = clock_timestamp() - ($3::bigint * interval '1 microsecond')
WHERE tenant_id='integration' AND agent_id=$1 AND aggregate_id=$2`, agentID, aggregateID, age.Microseconds())
}

func (e *phase2Env) actorName(agentID uuid.UUID, aggregateID string) string {
	return domain.DedicatedActorName("substrate", "test", "integration", agentID, aggregateID)
}

func (e *phase2Env) maintainer(idle time.Duration) *provision.Maintainer {
	return &provision.Maintainer{
		Store: e.db, Provisioner: e.provisioner, Resolver: e.resolver, Logger: e.logger,
		IdleSuspendAfter: idle, RetryMaxAttempts: 5,
		PrepareTimeout: time.Second, OperationTimeout: 5 * time.Second,
		ProvisionTimeout: 5 * time.Second,
	}
}
