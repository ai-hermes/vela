package api

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"math"
	"net/http"

	"github.com/ai-hermes/vela/control-plane/internal/audit"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/gin-gonic/gin"
)

const auditEventTenantQuotaUpdate = "tenant_quota.update"

type tenantQuotaStore interface {
	TenantQuota(context.Context, string) (domain.TenantQuota, error)
	UpdateTenantQuota(context.Context, string, domain.TenantQuotaPatch, string) (domain.TenantQuota, error)
}

type quotaLimitsJSON struct {
	MaxConcurrent int   `json:"maxConcurrent"`
	RPM           int   `json:"rpm"`
	DailyTokens   int64 `json:"dailyTokens"`
}

type quotaOverridesJSON struct {
	MaxConcurrent *int   `json:"maxConcurrent"`
	RPM           *int   `json:"rpm"`
	DailyTokens   *int64 `json:"dailyTokens"`
}

type quotaUsageJSON struct {
	Concurrent  int64  `json:"concurrent"`
	RPM         int64  `json:"rpm"`
	DailyTokens int64  `json:"dailyTokens"`
	Day         string `json:"day"`
}

type adminQuotaResponse struct {
	Effective quotaLimitsJSON    `json:"effective"`
	Overrides quotaOverridesJSON `json:"overrides"`
	Usage     quotaUsageJSON     `json:"usage"`
}

type tenantQuotaResponse struct {
	Effective quotaLimitsJSON `json:"effective"`
	Usage     quotaUsageJSON  `json:"usage"`
}

func quotaLimitsFromDomain(limits domain.TenantQuotaLimits) quotaLimitsJSON {
	return quotaLimitsJSON{
		MaxConcurrent: limits.MaxConcurrent,
		RPM:           limits.RPM,
		DailyTokens:   limits.DailyTokens,
	}
}

func quotaOverridesFromDomain(overrides domain.TenantQuotaOverrides) quotaOverridesJSON {
	return quotaOverridesJSON{
		MaxConcurrent: overrides.MaxConcurrent,
		RPM:           overrides.RPM,
		DailyTokens:   overrides.DailyTokens,
	}
}

func quotaUsageFromDomain(usage domain.TenantQuotaUsage) quotaUsageJSON {
	return quotaUsageJSON{
		Concurrent:  usage.Concurrent,
		RPM:         usage.RPM,
		DailyTokens: usage.DailyTokens,
		Day:         usage.Day,
	}
}

func (a API) getAdminQuota(c *gin.Context) {
	tenantID := c.Param("tenantId")
	if !a.requireTenantExists(c, tenantID) {
		return
	}
	quota, ok := a.loadTenantQuota(c, tenantID)
	if !ok {
		return
	}
	c.JSON(http.StatusOK, adminQuotaResponse{
		Effective: quotaLimitsFromDomain(quota.Effective),
		Overrides: quotaOverridesFromDomain(quota.Overrides),
		Usage:     quotaUsageFromDomain(quota.Usage),
	})
}

func (a API) putAdminQuota(c *gin.Context) {
	tenantID := c.Param("tenantId")
	patch, ok := decodeTenantQuotaPatch(c)
	if !ok {
		return
	}
	if !a.requireTenantExists(c, tenantID) {
		return
	}
	quotaStore, ok := a.Store.(tenantQuotaStore)
	if !ok {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "tenant quotas are unavailable"})
		return
	}
	updatedBy := adminPrincipal(c)
	if updatedBy == "" {
		updatedBy = "admin"
	}
	updated, err := quotaStore.UpdateTenantQuota(c.Request.Context(), tenantID, patch, updatedBy)
	if err != nil {
		a.recordAdminAuditFailure(c, tenantID, auditEventTenantQuotaUpdate, updatedBy, nil)
		a.logAudit(c, auditEventTenantQuotaUpdate, audit.ResultFailure, tenantID, "error", audit.Error(err))
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "tenant quota unavailable"})
		return
	}
	a.logAudit(c, auditEventTenantQuotaUpdate, audit.ResultSuccess, tenantID, "updated_by", updatedBy)
	c.JSON(http.StatusOK, adminQuotaResponse{
		Effective: quotaLimitsFromDomain(updated.Effective),
		Overrides: quotaOverridesFromDomain(updated.Overrides),
		Usage:     quotaUsageFromDomain(updated.Usage),
	})
}

func (a API) getTenantQuota(c *gin.Context) {
	quota, ok := a.loadTenantQuota(c, tenant(c))
	if !ok {
		return
	}
	c.JSON(http.StatusOK, tenantQuotaResponse{
		Effective: quotaLimitsFromDomain(quota.Effective),
		Usage:     quotaUsageFromDomain(quota.Usage),
	})
}

func (a API) requireTenantExists(c *gin.Context, tenantID string) bool {
	if _, err := a.Store.GetTenant(c.Request.Context(), tenantID); err != nil {
		return writeRegistryError(c, err)
	}
	return true
}

func (a API) loadTenantQuota(c *gin.Context, tenantID string) (domain.TenantQuota, bool) {
	quotaStore, ok := a.Store.(tenantQuotaStore)
	if !ok {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "tenant quotas are unavailable"})
		return domain.TenantQuota{}, false
	}
	quota, err := quotaStore.TenantQuota(c.Request.Context(), tenantID)
	if err != nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "tenant quota unavailable"})
		return domain.TenantQuota{}, false
	}
	return quota, true
}

// decodeTenantQuotaPatch parses strict JSON where every field is optional and
// null resets that override to the global default. Unknown fields, non-integer
// values, negative values, and out-of-range values are rejected.
func decodeTenantQuotaPatch(c *gin.Context) (domain.TenantQuotaPatch, bool) {
	var raw map[string]json.RawMessage
	decoder := json.NewDecoder(c.Request.Body)
	if err := decoder.Decode(&raw); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid JSON"})
		return domain.TenantQuotaPatch{}, false
	}
	if err := decoder.Decode(new(any)); err != io.EOF {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid JSON"})
		return domain.TenantQuotaPatch{}, false
	}
	var patch domain.TenantQuotaPatch
	for field, value := range raw {
		maximum := int64(math.MaxInt64)
		switch field {
		case "maxConcurrent", "rpm":
			maximum = math.MaxInt32
		case "dailyTokens":
		default:
			c.JSON(http.StatusBadRequest, gin.H{"error": "invalid JSON"})
			return domain.TenantQuotaPatch{}, false
		}
		parsed, ok := parseQuotaOverride(value, maximum)
		if !ok {
			c.JSON(http.StatusBadRequest, gin.H{"error": "invalid " + field})
			return domain.TenantQuotaPatch{}, false
		}
		switch field {
		case "maxConcurrent":
			patch.MaxConcurrent = parsed
		case "rpm":
			patch.RPM = parsed
		case "dailyTokens":
			patch.DailyTokens = parsed
		}
	}
	return patch, true
}

func parseQuotaOverride(raw json.RawMessage, maximum int64) (domain.TenantQuotaOverridePatch, bool) {
	value := bytes.TrimSpace(raw)
	if bytes.Equal(value, []byte("null")) {
		return domain.TenantQuotaOverridePatch{Set: true}, true
	}
	var parsed int64
	if err := json.Unmarshal(value, &parsed); err != nil || parsed < 0 || parsed > maximum {
		return domain.TenantQuotaOverridePatch{}, false
	}
	return domain.TenantQuotaOverridePatch{Set: true, Value: &parsed}, true
}
