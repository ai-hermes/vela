package api

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/google/uuid"
)

type authQueryCountStore struct {
	RequestStore
	request           domain.Request
	credentialCalls   int
	authenticateCalls int
}

func (s *authQueryCountStore) Authenticate(context.Context, string) (string, error) {
	s.authenticateCalls++
	return s.request.TenantID, nil
}

func (s *authQueryCountStore) AuthenticateCredential(context.Context, string) (domain.TenantCredential, error) {
	s.credentialCalls++
	return domain.TenantCredential{TenantID: s.request.TenantID, APIKeyID: uuid.New()}, nil
}

func (s *authQueryCountStore) GetRequest(_ context.Context, tenantID string, id uuid.UUID) (domain.Request, error) {
	if tenantID != s.request.TenantID || id != s.request.ID {
		return domain.Request{}, errors.New("not found")
	}
	return s.request, nil
}

func TestBearerAuthReusesSingleCredentialQuery(t *testing.T) {
	now := time.Now().UTC()
	request := domain.Request{
		ID: uuid.New(), TenantID: "tenant-1", AgentID: uuid.New(), RequestID: "req-1",
		Status: "admitted", CreatedAt: now, UpdatedAt: now,
	}
	store := &authQueryCountStore{request: request}
	server := httptest.NewServer(API{Store: store}.Router())
	defer server.Close()

	req, err := http.NewRequest(http.MethodGet, server.URL+"/v1/requests/"+request.ID.String(), nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer tenant-key")
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_ = res.Body.Close()
	if res.StatusCode != http.StatusOK {
		t.Fatalf("status=%d, want 200", res.StatusCode)
	}
	if store.credentialCalls != 1 || store.authenticateCalls != 0 {
		t.Fatalf("credential queries=%d authenticate queries=%d, want 1/0",
			store.credentialCalls, store.authenticateCalls)
	}
}

type sseWaitPollStore struct {
	RequestStore
	mu        sync.Mutex
	request   domain.Request
	waitCalls int
}

func (s *sseWaitPollStore) Authenticate(context.Context, string) (string, error) {
	return s.request.TenantID, nil
}

func (s *sseWaitPollStore) GetRequest(_ context.Context, tenantID string, id uuid.UUID) (domain.Request, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if tenantID != s.request.TenantID || id != s.request.ID {
		return domain.Request{}, errors.New("not found")
	}
	return s.request, nil
}

func (s *sseWaitPollStore) GetRequestWaitView(context.Context, string, uuid.UUID) (domain.RequestWaitView, error) {
	s.mu.Lock()
	s.waitCalls++
	s.mu.Unlock()
	return domain.RequestWaitView{}, nil
}

func (s *sseWaitPollStore) ListRequestWaiting(context.Context, string, []uuid.UUID) (map[uuid.UUID]bool, error) {
	return map[uuid.UUID]bool{}, nil
}

func (s *sseWaitPollStore) update(change func(*domain.Request)) {
	s.mu.Lock()
	defer s.mu.Unlock()
	change(&s.request)
}

func (s *sseWaitPollStore) calls() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.waitCalls
}

func TestSSEPollsOnlyQueryWaitsWhenVersionChanges(t *testing.T) {
	now := time.Date(2026, 12, 22, 1, 0, 0, 0, time.UTC)
	request := domain.Request{
		ID: uuid.New(), TenantID: "tenant-1", AgentID: uuid.New(), RequestID: "req-1",
		Status: "admitted", CreatedAt: now, UpdatedAt: now,
	}
	store := &sseWaitPollStore{request: request}
	server := httptest.NewServer(API{
		Store: store, EventPollInterval: 5 * time.Millisecond, HeartbeatInterval: time.Hour,
	}.Router())
	defer server.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet,
		server.URL+"/v1/requests/"+request.ID.String()+"/events", nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer token")
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		t.Fatalf("SSE status=%d", res.StatusCode)
	}
	lines := readLines(t, res)
	for i := 0; i < 4; i++ {
		awaitLine(t, lines)
	}
	// Several fallback polls with an unchanged request version must not query
	// waits again.
	time.Sleep(60 * time.Millisecond)
	if calls := store.calls(); calls != 1 {
		t.Fatalf("wait view queries after unchanged polls=%d, want 1", calls)
	}
	store.update(func(r *domain.Request) {
		r.Status = "completed"
		r.Result = json.RawMessage(`{"status":"done","answerEntry":{"model":[]}}`)
		r.UpdatedAt = r.UpdatedAt.Add(time.Millisecond)
	})
	rest := drainLines(t, lines)
	joined := strings.Join(rest, "\n")
	if !strings.Contains(joined, `"status":"completed"`) {
		t.Fatalf("terminal frame missing: %s", joined)
	}
	if calls := store.calls(); calls != 2 {
		t.Fatalf("wait view queries after version change=%d, want 2", calls)
	}
}
