package api

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

type actorLookupStore struct {
	RequestStore
	lookup domain.ActorBindingLookup
	err    error
}

func (s *actorLookupStore) LookupActorBinding(_ context.Context, _ string, _ string, _ string) (domain.ActorBindingLookup, error) {
	return s.lookup, s.err
}

func actorLookupServer(store *actorLookupStore) *httptest.Server {
	const adminToken = "admin-token-0123456789abcdef0123456789"
	return httptest.NewServer(API{Store: store, AdminToken: adminToken}.Router())
}

func getActorLookup(t *testing.T, base, token, query string) (int, []byte) {
	t.Helper()
	req, err := http.NewRequest(http.MethodGet, base+"/admin/v1/actor-bindings/lookup?"+query, nil)
	if err != nil {
		t.Fatal(err)
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	body, err := io.ReadAll(res.Body)
	if err != nil {
		t.Fatal(err)
	}
	return res.StatusCode, body
}

func TestActorBindingLookupShared(t *testing.T) {
	agentID := uuid.New()
	store := &actorLookupStore{lookup: domain.ActorBindingLookup{
		TenantID: "integration", AgentID: agentID, Isolation: "shared",
	}}
	server := actorLookupServer(store)
	defer server.Close()

	uid := uuid.NewString()
	status, body := getActorLookup(t, server.URL, "admin-token-0123456789abcdef0123456789",
		"atespace=test&name=actor-a&uid="+uid)
	if status != http.StatusOK {
		t.Fatalf("status=%d body=%s", status, body)
	}
	var decoded map[string]any
	if err := json.Unmarshal(body, &decoded); err != nil {
		t.Fatal(err)
	}
	if decoded["tenantId"] != "integration" || decoded["agentId"] != agentID.String() || decoded["isolation"] != "shared" {
		t.Fatalf("unexpected shared response: %s", body)
	}
	if _, present := decoded["aggregateId"]; present {
		t.Fatalf("shared response leaked aggregateId: %s", body)
	}
	if _, present := decoded["generation"]; present {
		t.Fatalf("shared response leaked generation: %s", body)
	}
}

func TestActorBindingLookupDedicated(t *testing.T) {
	agentID := uuid.New()
	store := &actorLookupStore{lookup: domain.ActorBindingLookup{
		TenantID: "integration", AgentID: agentID, Isolation: "dedicated",
		AggregateID: "mem-1", Generation: 3,
	}}
	server := actorLookupServer(store)
	defer server.Close()

	uid := uuid.NewString()
	status, body := getActorLookup(t, server.URL, "admin-token-0123456789abcdef0123456789",
		"atespace=vela-runtime&name=agg-abc123&uid="+uid)
	if status != http.StatusOK {
		t.Fatalf("status=%d body=%s", status, body)
	}
	var decoded map[string]any
	if err := json.Unmarshal(body, &decoded); err != nil {
		t.Fatal(err)
	}
	if decoded["isolation"] != "dedicated" || decoded["aggregateId"] != "mem-1" {
		t.Fatalf("unexpected dedicated response: %s", body)
	}
	if generation, ok := decoded["generation"].(float64); !ok || int(generation) != 3 {
		t.Fatalf("unexpected generation: %s", body)
	}
	if _, present := decoded["credentialRef"]; present {
		t.Fatalf("response leaked a secret/credential field: %s", body)
	}
}

func TestActorBindingLookupNotFoundAndValidation(t *testing.T) {
	uid := uuid.NewString()
	cases := []struct {
		name   string
		query  string
		status int
	}{
		{"uid mismatch or missing", "atespace=test&name=actor-a&uid=" + uuid.NewString(), http.StatusNotFound},
		{"missing atespace", "name=actor-a&uid=" + uid, http.StatusBadRequest},
		{"missing name", "atespace=test&uid=" + uid, http.StatusBadRequest},
		{"missing uid", "atespace=test&name=actor-a", http.StatusBadRequest},
		{"invalid uid", "atespace=test&name=actor-a&uid=not-a-uuid", http.StatusBadRequest},
		{"invalid atespace", "atespace=Bad_Space&name=actor-a&uid=" + uid, http.StatusBadRequest},
		{"uppercase atespace", "atespace=Test&name=actor-a&uid=" + uid, http.StatusBadRequest},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			store := &actorLookupStore{err: pgx.ErrNoRows}
			server := actorLookupServer(store)
			defer server.Close()
			status, _ := getActorLookup(t, server.URL, "admin-token-0123456789abcdef0123456789", tc.query)
			if status != tc.status {
				t.Fatalf("status=%d, want %d", status, tc.status)
			}
		})
	}
}

func TestActorBindingLookupRejectsNonAdmin(t *testing.T) {
	store := &actorLookupStore{}
	server := actorLookupServer(store)
	defer server.Close()
	uid := uuid.NewString()
	for _, tc := range []struct {
		name  string
		token string
	}{
		{"tenant token", "tenant-token-0123456789abcdef0123456789"},
		{"no token", ""},
		{"wrong admin token", "wrong-admin-token"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			status, body := getActorLookup(t, server.URL, tc.token, "atespace=test&name=actor-a&uid="+uid)
			if status != http.StatusUnauthorized {
				t.Fatalf("status=%d body=%q; want 401", status, body)
			}
		})
	}
}
