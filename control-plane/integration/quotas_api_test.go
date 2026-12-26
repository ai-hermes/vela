//go:build integration

package integration

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/ai-hermes/vela/control-plane/internal/api"
)

func TestTenantQuotaAPI(t *testing.T) {
	ctx, db, conn := setupNotifyTest(t)
	server := httptest.NewServer(api.API{
		Store: db, Health: db, AdminToken: adminToken,
	}.Router())
	t.Cleanup(server.Close)
	base := server.URL

	type quotaResponse struct {
		Effective struct {
			MaxConcurrent int   `json:"maxConcurrent"`
			RPM           int   `json:"rpm"`
			DailyTokens   int64 `json:"dailyTokens"`
		} `json:"effective"`
		Overrides struct {
			MaxConcurrent *int   `json:"maxConcurrent"`
			RPM           *int   `json:"rpm"`
			DailyTokens   *int64 `json:"dailyTokens"`
		} `json:"overrides"`
		Usage struct {
			Concurrent  int64  `json:"concurrent"`
			RPM         int64  `json:"rpm"`
			DailyTokens int64  `json:"dailyTokens"`
			Day         string `json:"day"`
		} `json:"usage"`
	}
	var admin quotaResponse
	call(t, base, http.MethodPut, "/admin/v1/tenants/integration/quota", adminToken,
		map[string]any{"rpm": 120}, http.StatusOK, &admin)
	if admin.Effective.RPM != 120 || admin.Overrides.RPM == nil || *admin.Overrides.RPM != 120 {
		t.Fatalf("admin quota after rpm override = %+v", admin)
	}
	if admin.Effective.MaxConcurrent != 16 || admin.Effective.DailyTokens != 10_000_000 {
		t.Fatalf("admin effective defaults = %+v", admin.Effective)
	}

	// Explicit null resets the override and persists as SQL NULL.
	call(t, base, http.MethodPut, "/admin/v1/tenants/integration/quota", adminToken,
		map[string]any{"rpm": nil}, http.StatusOK, &admin)
	if admin.Overrides.RPM != nil || admin.Effective.RPM != 60 {
		t.Fatalf("admin quota after null reset = %+v", admin)
	}
	var isNull bool
	if err := conn.QueryRow(ctx,
		`SELECT rpm IS NULL FROM vela.tenant_quotas WHERE tenant_id='integration'`).Scan(&isNull); err != nil {
		t.Fatal(err)
	}
	if !isNull {
		t.Fatal("null rpm override did not persist as SQL NULL")
	}

	var tenantQuota struct {
		Effective struct {
			MaxConcurrent int `json:"maxConcurrent"`
			RPM           int `json:"rpm"`
		} `json:"effective"`
		Usage struct {
			Concurrent int64 `json:"concurrent"`
		} `json:"usage"`
	}
	call(t, base, http.MethodGet, "/v1/quota", testAPIToken, nil, http.StatusOK, &tenantQuota)
	if tenantQuota.Effective.MaxConcurrent != 16 || tenantQuota.Effective.RPM != 60 {
		t.Fatalf("tenant effective = %+v", tenantQuota.Effective)
	}

	var raw map[string]any
	call(t, base, http.MethodGet, "/v1/quota", testAPIToken, nil, http.StatusOK, &raw)
	if _, ok := raw["overrides"]; ok {
		t.Fatalf("tenant quota response contains overrides: %#v", raw)
	}

	call(t, base, http.MethodGet, "/admin/v1/tenants/missing/quota", adminToken, nil, http.StatusNotFound, nil)
	call(t, base, http.MethodPut, "/admin/v1/tenants/missing/quota", adminToken,
		map[string]any{"rpm": 1}, http.StatusNotFound, nil)
	call(t, base, http.MethodGet, "/admin/v1/tenants/integration/quota", testAPIToken, nil, http.StatusUnauthorized, nil)
	call(t, base, http.MethodPut, "/admin/v1/tenants/integration/quota", adminToken,
		map[string]any{"unknown": 1}, http.StatusBadRequest, nil)
}
