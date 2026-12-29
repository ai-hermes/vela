package api

import (
	"context"
	"net/http"
	"strings"
	"unicode/utf8"

	"github.com/ai-hermes/vela/control-plane/internal/audit"
	"github.com/ai-hermes/vela/control-plane/internal/store"
	"github.com/gin-gonic/gin"
)

type emergencySwitchStore interface {
	SetEmergencySwitch(context.Context, string, bool, string, string) (store.EmergencySwitch, error)
}

func (a API) emergencySwitch(c *gin.Context, action string) {
	type reasonBody struct {
		Reason string `json:"reason"`
	}
	var input reasonBody
	tenantID := c.Param("tenantId")
	enabled := action == "tenant.suspend"
	if tenantID == "" {
		var global struct {
			reasonBody
			Enabled *bool `json:"enabled"`
		}
		if err := decode(c, &global); err != nil || global.Enabled == nil {
			c.JSON(http.StatusBadRequest, gin.H{"error": "expected enabled and reason"})
			return
		}
		input = global.reasonBody
		enabled = *global.Enabled
		action = "global.resume"
		if enabled {
			action = "global.suspend"
		}
	} else if err := decode(c, &input); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid JSON"})
		return
	}
	reason := strings.TrimSpace(input.Reason)
	if reason == "" || utf8.RuneCountInString(reason) > 200 {
		c.JSON(http.StatusBadRequest, gin.H{"error": "reason must be 1 to 200 characters"})
		return
	}
	operator := adminPrincipal(c)
	if operator == "" {
		c.JSON(http.StatusForbidden, gin.H{"error": "admin principal is unavailable"})
		return
	}
	switches, ok := a.Store.(emergencySwitchStore)
	if !ok {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "emergency switch is unavailable"})
		return
	}
	result, err := switches.SetEmergencySwitch(c.Request.Context(), tenantID, enabled, reason, operator)
	outcome := audit.ResultSuccess
	if err != nil {
		outcome = audit.ResultFailure
	}
	audit.Log(a.logger(), action, outcome, "tenant_id", tenantID, "actor", operator,
		"reason", reason, "affected_requests", result.AffectedRequests, "changed", result.Changed)
	if writeRegistryError(c, err) {
		c.JSON(http.StatusOK, result)
	}
}

func (a API) registerEmergencyRoutes(admin *gin.RouterGroup) {
	admin.POST("/tenants/:tenantId/suspend", func(c *gin.Context) { a.emergencySwitch(c, "tenant.suspend") })
	admin.POST("/tenants/:tenantId/resume", func(c *gin.Context) { a.emergencySwitch(c, "tenant.resume") })
	admin.POST("/kill-switch", func(c *gin.Context) { a.emergencySwitch(c, "") })
}
