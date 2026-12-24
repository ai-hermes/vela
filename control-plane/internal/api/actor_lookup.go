package api

import (
	"errors"
	"net/http"
	"regexp"
	"strings"

	"github.com/ai-hermes/vela/control-plane/internal/audit"
	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

// atespacePattern matches a Kubernetes DNS-1123 label, mirroring the identity
// coordinate an Actor JWT carries (for example "vela-runtime").
var atespacePattern = regexp.MustCompile(`^[a-z0-9]([-a-z0-9]{0,61}[a-z0-9])?$`)

// lookupActorBinding implements GET /admin/v1/actor-bindings/lookup, the
// admin-only reverse lookup used by external sample services (see
// docs/reference-samples.md §3). It maps the actor coordinates injected by the
// egress gateway back to a tenant/agent identity and never mutates anything.
func (a API) lookupActorBinding(c *gin.Context) {
	atespace := strings.TrimSpace(c.Query("atespace"))
	name := strings.TrimSpace(c.Query("name"))
	uid := strings.TrimSpace(c.Query("uid"))
	if atespace == "" || name == "" || uid == "" {
		c.JSON(http.StatusBadRequest, gin.H{"error": "atespace, name and uid query parameters are required"})
		return
	}
	if !atespacePattern.MatchString(atespace) {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid atespace"})
		return
	}
	if len(name) > 200 {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid name"})
		return
	}
	if _, err := uuid.Parse(uid); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid uid"})
		return
	}
	lookup, err := a.Store.LookupActorBinding(c.Request.Context(), atespace, name, uid)
	if errors.Is(err, pgx.ErrNoRows) {
		// Both "no binding" and "uid mismatch" are indistinguishable to a
		// caller and must not reveal whether an actor name exists.
		c.JSON(http.StatusNotFound, gin.H{"error": "actor binding not found"})
		return
	}
	if err != nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "operation unavailable"})
		return
	}
	audit.Log(a.logger(), "actor_binding.lookup", audit.ResultSuccess,
		"tenant_id", lookup.TenantID, "agent_id", lookup.AgentID.String(), "isolation", lookup.Isolation)
	c.JSON(http.StatusOK, lookup)
}
