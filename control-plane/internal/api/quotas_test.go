package api

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/jackc/pgx/v5"
)

const quotaAdminToken = "quota-admin-token-0123456789abcdef"

type quotaStubStore struct {
	RequestStore
	tenant     domain.Tenant
	quota      domain.TenantQuota
	patch      domain.TenantQuotaPatch
	updatedBy  string
	updateErr  error
	updateCall int
}

func (s *quotaStubStore) Authenticate(context.Context, string) (string, error) {
	return "tenant-a", nil
}

func (s *quotaStubStore) GetTenant(_ context.Context, id string) (domain.Tenant, error) {
	if s.tenant.ID == "" || id != s.tenant.ID {
		return domain.Tenant{}, pgx.ErrNoRows
	}
	return s.tenant, nil
}

func (s *quotaStubStore) TenantQuota(context.Context, string) (domain.TenantQuota, error) {
	return s.quota, nil
}

func (s *quotaStubStore) UpdateTenantQuota(_ context.Context, _ string, patch domain.TenantQuotaPatch, updatedBy string) (domain.TenantQuota, error) {
	s.updateCall++
	if s.updateErr != nil {
		return domain.TenantQuota{}, s.updateErr
	}
	s.patch = patch
	s.updatedBy = updatedBy
	return s.quota, nil
}

func newQuotaTestServer(t *testing.T) (*httptest.Server, *quotaStubStore, *bytes.Buffer) {
	t.Helper()
	store := &quotaStubStore{
		tenant: domain.Tenant{ID: "tenant-a"},
		quota: domain.TenantQuota{
			Effective: domain.TenantQuotaLimits{MaxConcurrent: 16, RPM: 60, DailyTokens: 10_000_000},
			Usage:     domain.TenantQuotaUsage{Concurrent: 3, RPM: 7, DailyTokens: 1520033, Day: "2026-12-26"},
		},
	}
	var logs bytes.Buffer
	server := httptest.NewServer(API{
		Store: store, AdminToken: quotaAdminToken,
		Logger: slog.New(slog.NewJSONHandler(&logs, nil)),
	}.Router())
	t.Cleanup(server.Close)
	return server, store, &logs
}

func quotaRequest(t *testing.T, method, url, token, body string) (int, []byte) {
	t.Helper()
	req, err := http.NewRequest(method, url, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	raw := new(bytes.Buffer)
	if _, err := raw.ReadFrom(res.Body); err != nil {
		t.Fatal(err)
	}
	return res.StatusCode, raw.Bytes()
}

func TestAdminQuotaGetReturnsEffectiveOverridesAndUsage(t *testing.T) {
	server, _, _ := newQuotaTestServer(t)
	status, raw := quotaRequest(t, http.MethodGet, server.URL+"/admin/v1/tenants/tenant-a/quota", quotaAdminToken, "")
	if status != http.StatusOK {
		t.Fatalf("status = %d body=%s", status, raw)
	}
	var response struct {
		Effective struct {
			MaxConcurrent int   `json:"maxConcurrent"`
			RPM           int   `json:"rpm"`
			DailyTokens   int64 `json:"dailyTokens"`
		} `json:"effective"`
		Overrides map[string]any `json:"overrides"`
		Usage     struct {
			Concurrent  int64  `json:"concurrent"`
			RPM         int64  `json:"rpm"`
			DailyTokens int64  `json:"dailyTokens"`
			Day         string `json:"day"`
		} `json:"usage"`
	}
	if err := json.Unmarshal(raw, &response); err != nil {
		t.Fatal(err)
	}
	if response.Effective.MaxConcurrent != 16 || response.Effective.RPM != 60 ||
		response.Effective.DailyTokens != 10_000_000 {
		t.Fatalf("effective = %+v", response.Effective)
	}
	if len(response.Overrides) != 3 {
		t.Fatalf("overrides = %#v, want three keys", response.Overrides)
	}
	for _, field := range []string{"maxConcurrent", "rpm", "dailyTokens"} {
		if value, ok := response.Overrides[field]; !ok || value != nil {
			t.Fatalf("overrides[%s] = %#v, want null", field, value)
		}
	}
	if response.Usage.Concurrent != 3 || response.Usage.RPM != 7 ||
		response.Usage.DailyTokens != 1520033 || response.Usage.Day != "2026-12-26" {
		t.Fatalf("usage = %+v", response.Usage)
	}
}

func TestTenantQuotaGetOmitsOverrides(t *testing.T) {
	server, _, _ := newQuotaTestServer(t)
	status, raw := quotaRequest(t, http.MethodGet, server.URL+"/v1/quota", "tenant-key", "")
	if status != http.StatusOK {
		t.Fatalf("status = %d body=%s", status, raw)
	}
	var response map[string]any
	if err := json.Unmarshal(raw, &response); err != nil {
		t.Fatal(err)
	}
	if _, ok := response["overrides"]; ok {
		t.Fatalf("tenant quota leaked overrides: %s", raw)
	}
	if _, ok := response["effective"]; !ok {
		t.Fatalf("tenant quota missing effective: %s", raw)
	}
	if _, ok := response["usage"]; !ok {
		t.Fatalf("tenant quota missing usage: %s", raw)
	}
}

func TestAdminQuotaPutPartialUpdateSemantics(t *testing.T) {
	tests := []struct {
		name   string
		body   string
		verify func(*testing.T, domain.TenantQuotaPatch)
	}{
		{
			name: "one field",
			body: `{"rpm":120}`,
			verify: func(t *testing.T, patch domain.TenantQuotaPatch) {
				if !patch.RPM.Set || patch.RPM.Value == nil || *patch.RPM.Value != 120 {
					t.Fatalf("rpm patch = %+v", patch.RPM)
				}
				if patch.MaxConcurrent.Set || patch.DailyTokens.Set {
					t.Fatalf("absent fields changed: %+v", patch)
				}
			},
		},
		{
			name: "explicit null resets",
			body: `{"maxConcurrent":null}`,
			verify: func(t *testing.T, patch domain.TenantQuotaPatch) {
				if !patch.MaxConcurrent.Set || patch.MaxConcurrent.Value != nil {
					t.Fatalf("maxConcurrent patch = %+v, want set with nil value", patch.MaxConcurrent)
				}
			},
		},
		{
			name: "empty object changes nothing",
			body: `{}`,
			verify: func(t *testing.T, patch domain.TenantQuotaPatch) {
				if patch.MaxConcurrent.Set || patch.RPM.Set || patch.DailyTokens.Set {
					t.Fatalf("empty patch changed fields: %+v", patch)
				}
			},
		},
		{
			name: "all fields",
			body: `{"maxConcurrent":0,"rpm":5,"dailyTokens":9007199254740993}`,
			verify: func(t *testing.T, patch domain.TenantQuotaPatch) {
				if !patch.MaxConcurrent.Set || *patch.MaxConcurrent.Value != 0 ||
					!patch.RPM.Set || *patch.RPM.Value != 5 ||
					!patch.DailyTokens.Set || *patch.DailyTokens.Value != 9007199254740993 {
					t.Fatalf("patch = %+v", patch)
				}
			},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			server, store, logs := newQuotaTestServer(t)
			status, raw := quotaRequest(t, http.MethodPut,
				server.URL+"/admin/v1/tenants/tenant-a/quota", quotaAdminToken, test.body)
			if status != http.StatusOK {
				t.Fatalf("status = %d body=%s", status, raw)
			}
			test.verify(t, store.patch)
			if store.updatedBy == "" {
				t.Fatal("updated_by was not recorded")
			}
			if !strings.Contains(logs.String(), `"audit_event":"tenant_quota.update"`) ||
				!strings.Contains(logs.String(), `"audit_result":"success"`) {
				t.Fatalf("missing success audit: %s", logs.String())
			}
		})
	}
}

func TestAdminQuotaPutRejectsInvalidBodies(t *testing.T) {
	for _, body := range []string{
		``,
		`{`,
		`{"unknown":1}`,
		`{"rpm":-1}`,
		`{"rpm":1.5}`,
		`{"rpm":"5"}`,
		`{"maxConcurrent":2147483648}`,
		`{"dailyTokens":-1}`,
		`{"dailyTokens":9223372036854775808}`,
		`{"rpm":1} {}`,
	} {
		server, store, _ := newQuotaTestServer(t)
		status, raw := quotaRequest(t, http.MethodPut,
			server.URL+"/admin/v1/tenants/tenant-a/quota", quotaAdminToken, body)
		if status != http.StatusBadRequest {
			t.Fatalf("body %q status = %d body=%s, want 400", body, status, raw)
		}
		if store.updateCall != 0 {
			t.Fatalf("body %q reached the store", body)
		}
	}
}

func TestAdminQuotaUnknownTenantAndStoreFailure(t *testing.T) {
	server, store, logs := newQuotaTestServer(t)
	status, raw := quotaRequest(t, http.MethodGet,
		server.URL+"/admin/v1/tenants/missing/quota", quotaAdminToken, "")
	if status != http.StatusNotFound {
		t.Fatalf("missing tenant GET status = %d body=%s", status, raw)
	}
	status, raw = quotaRequest(t, http.MethodPut,
		server.URL+"/admin/v1/tenants/missing/quota", quotaAdminToken, `{"rpm":1}`)
	if status != http.StatusNotFound {
		t.Fatalf("missing tenant PUT status = %d body=%s", status, raw)
	}
	if store.updateCall != 0 {
		t.Fatal("PUT for a missing tenant reached the store")
	}

	store.updateErr = errors.New("database exploded")
	status, raw = quotaRequest(t, http.MethodPut,
		server.URL+"/admin/v1/tenants/tenant-a/quota", quotaAdminToken, `{"rpm":1}`)
	if status != http.StatusServiceUnavailable {
		t.Fatalf("store failure status = %d body=%s", status, raw)
	}
	if !strings.Contains(logs.String(), `"audit_event":"tenant_quota.update"`) ||
		!strings.Contains(logs.String(), `"audit_result":"failure"`) {
		t.Fatalf("missing failure audit: %s", logs.String())
	}
}

func TestAdminQuotaRequiresAdminCredentials(t *testing.T) {
	server, _, _ := newQuotaTestServer(t)
	status, raw := quotaRequest(t, http.MethodGet,
		server.URL+"/admin/v1/tenants/tenant-a/quota", "tenant-key", "")
	if status != http.StatusUnauthorized {
		t.Fatalf("tenant token on admin quota status = %d body=%s", status, raw)
	}
}
