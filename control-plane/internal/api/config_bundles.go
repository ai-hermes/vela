package api

import (
	"context"
	"errors"
	"net/http"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/audit"
	"github.com/ai-hermes/vela/control-plane/internal/configbundle/registry"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
)

type ConfigBundleActivation struct {
	Publisher *registry.Publisher
	Clusters  []string
	Timeout   time.Duration
}

type configBundleActivationStore interface {
	AgentNeedsConfigBundle(context.Context, string, uuid.UUID, []string) (bool, error)
}

func (a API) writeBundleActivationError(c *gin.Context, revision domain.ConfigRevision, err error) {
	audit.Log(a.logger(), "config_revision.activate", audit.ResultFailure,
		"tenant_id", revision.TenantID, "agent_id", revision.AgentID.String(), "revision_id", revision.RevisionID,
		"digest", revision.Digest, "error", audit.Error(err))
	status, message := skillErrorResponse(err)
	switch {
	case errors.Is(err, domain.ErrInvalidConfig):
		status, message = http.StatusBadRequest, "invalid config revision"
	case errors.Is(err, domain.ErrConfigConflict):
		status, message = http.StatusConflict, "config bundle content conflict"
	case status == http.StatusServiceUnavailable:
		message = "config bundle materialization failed"
	}
	c.JSON(status, gin.H{"error": message})
}
