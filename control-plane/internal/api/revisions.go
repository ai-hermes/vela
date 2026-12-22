package api

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"

	"github.com/ai-hermes/vela/control-plane/internal/audit"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

type configRevisionStore interface {
	CreateConfigRevision(context.Context, string, uuid.UUID, string, json.RawMessage, string, bool) (domain.ConfigRevision, error)
	GetConfigRevision(context.Context, string, uuid.UUID, string) (domain.ConfigRevision, error)
	GetActiveConfigRevision(context.Context, string, uuid.UUID) (domain.ConfigRevision, error)
	ListConfigRevisions(context.Context, string, uuid.UUID) ([]domain.ConfigRevision, error)
	ActivateConfigRevision(context.Context, string, uuid.UUID, string, *domain.ConfigMaterialization) (domain.ConfigRevision, error)
	RejectConfigRevision(context.Context, string, uuid.UUID, string, string) (domain.ConfigRevision, error)
	ArchiveConfigRevision(context.Context, string, uuid.UUID, string) (domain.ConfigRevision, error)
	ListSubagentAliases(context.Context, string, uuid.UUID, string) ([]domain.SubagentAlias, error)
}

func (a API) configRevisions() (configRevisionStore, bool) {
	store, ok := a.Store.(configRevisionStore)
	return store, ok
}

func revisionIDParam(c *gin.Context) (string, bool) {
	revisionID := c.Param("revisionId")
	if !domain.ValidRevisionID(revisionID) {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid revisionId"})
		return "", false
	}
	return revisionID, true
}

func (a API) createConfigRevision(c *gin.Context) {
	store, ok := a.configRevisions()
	if !ok {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "operation unavailable"})
		return
	}
	agentID, ok := pathUUID(c, "agentId")
	if !ok {
		return
	}
	tenantID := c.Param("tenantId")
	var input struct {
		RevisionID      string          `json:"revisionId"`
		Config          json.RawMessage `json:"config"`
		RequireApproval bool            `json:"requireApproval"`
	}
	if decode(c, &input) != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid JSON"})
		return
	}
	createdBy := "admin"
	if c.GetString(ctxAuthMode) == authModeCookie {
		createdBy = "admin-session"
	}
	revision, err := store.CreateConfigRevision(c.Request.Context(), tenantID, agentID, input.RevisionID, input.Config, createdBy, input.RequireApproval)
	if !a.writeConfigRevisionError(c, err) {
		audit.Log(a.logger(), "config_revision.create", audit.ResultFailure,
			"tenant_id", tenantID, "agent_id", agentID.String(), "revision_id", input.RevisionID,
			"error", audit.Error(err))
		return
	}
	audit.Log(a.logger(), "config_revision.create", audit.ResultSuccess,
		"tenant_id", tenantID, "agent_id", agentID.String(), "revision_id", revision.RevisionID,
		"digest", revision.Digest, "status", revision.Status, "created_by", revision.CreatedBy)
	c.JSON(http.StatusCreated, gin.H{"revision": revision})
}

func (a API) listConfigRevisions(c *gin.Context) {
	store, ok := a.configRevisions()
	if !ok {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "operation unavailable"})
		return
	}
	agentID, ok := pathUUID(c, "agentId")
	if !ok {
		return
	}
	revisions, err := store.ListConfigRevisions(c.Request.Context(), c.Param("tenantId"), agentID)
	if !a.writeConfigRevisionError(c, err) {
		return
	}
	c.JSON(http.StatusOK, gin.H{"revisions": revisions})
}

func (a API) getConfigRevision(c *gin.Context) {
	store, ok := a.configRevisions()
	if !ok {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "operation unavailable"})
		return
	}
	agentID, ok := pathUUID(c, "agentId")
	if !ok {
		return
	}
	revisionID, ok := revisionIDParam(c)
	if !ok {
		return
	}
	revision, err := store.GetConfigRevision(c.Request.Context(), c.Param("tenantId"), agentID, revisionID)
	if !a.writeConfigRevisionError(c, err) {
		return
	}
	c.JSON(http.StatusOK, gin.H{"revision": revision})
}

func (a API) getActiveAdminConfigRevision(c *gin.Context) {
	store, ok := a.configRevisions()
	if !ok {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "operation unavailable"})
		return
	}
	agentID, ok := pathUUID(c, "agentId")
	if !ok {
		return
	}
	revision, err := store.GetActiveConfigRevision(c.Request.Context(), c.Param("tenantId"), agentID)
	if !a.writeConfigRevisionError(c, err) {
		return
	}
	c.JSON(http.StatusOK, gin.H{"revision": revision})
}

func (a API) getActiveTenantConfigRevision(c *gin.Context) {
	store, ok := a.configRevisions()
	if !ok {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "operation unavailable"})
		return
	}
	agentID, ok := pathUUID(c, "agentId")
	if !ok {
		return
	}
	revision, err := store.GetActiveConfigRevision(c.Request.Context(), tenant(c), agentID)
	if !a.writeConfigRevisionError(c, err) {
		return
	}
	revision.MaterializedPath = nil
	revision.MaterializedAt = nil
	revision.MaterializedSkills = nil
	c.JSON(http.StatusOK, gin.H{"revision": revision})
}

func (a API) listConfigRevisionAliases(c *gin.Context) {
	store, ok := a.configRevisions()
	if !ok {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "operation unavailable"})
		return
	}
	agentID, ok := pathUUID(c, "agentId")
	if !ok {
		return
	}
	revisionID, ok := revisionIDParam(c)
	if !ok {
		return
	}
	tenantID := c.Param("tenantId")
	if _, err := store.GetConfigRevision(c.Request.Context(), tenantID, agentID, revisionID); !a.writeConfigRevisionError(c, err) {
		return
	}
	aliases, err := store.ListSubagentAliases(c.Request.Context(), tenantID, agentID, revisionID)
	if !a.writeConfigRevisionError(c, err) {
		return
	}
	c.JSON(http.StatusOK, gin.H{"aliases": aliases})
}

func (a API) activateConfigRevision(c *gin.Context) {
	store, ok := a.configRevisions()
	if !ok {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "operation unavailable"})
		return
	}
	agentID, ok := pathUUID(c, "agentId")
	if !ok {
		return
	}
	revisionID, ok := revisionIDParam(c)
	if !ok {
		return
	}
	tenantID := c.Param("tenantId")
	current, err := store.GetConfigRevision(c.Request.Context(), tenantID, agentID, revisionID)
	if !a.writeConfigRevisionError(c, err) {
		return
	}
	if current.Status != domain.ConfigRevisionStatusDraft && current.Status != domain.ConfigRevisionStatusPendingApproval {
		err := errors.New("revision is not activatable in its current status")
		audit.Log(a.logger(), "config_revision.activate", audit.ResultFailure,
			"tenant_id", tenantID, "agent_id", agentID.String(), "revision_id", revisionID,
			"status", current.Status, "error", audit.Error(err))
		c.JSON(http.StatusConflict, gin.H{"error": "invalid config revision status transition"})
		return
	}
	config, err := domain.DecodeAgentConfig(current.Config)
	if err != nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "stored config revision is invalid"})
		return
	}
	var materialized *domain.ConfigMaterialization
	if len(config.Skills) > 0 {
		if a.Skills == nil {
			audit.Log(a.logger(), "config_revision.activate", audit.ResultFailure,
				"tenant_id", tenantID, "agent_id", agentID.String(), "revision_id", revisionID,
				"error", "skill materializer is unavailable")
			c.JSON(http.StatusServiceUnavailable, gin.H{"error": "skill materialization is unavailable"})
			return
		}
		result, materializeErr := a.Skills.Materialize(c.Request.Context(), tenantID, agentID, config.Skills)
		if materializeErr != nil {
			audit.Log(a.logger(), "config_revision.activate", audit.ResultFailure,
				"tenant_id", tenantID, "agent_id", agentID.String(), "revision_id", revisionID,
				"digest", current.Digest, "error", audit.Error(materializeErr))
			a.writeSkillError(c, materializeErr)
			return
		}
		materialized = &result
	}
	revision, err := store.ActivateConfigRevision(c.Request.Context(), tenantID, agentID, revisionID, materialized)
	if !a.writeConfigRevisionError(c, err) {
		audit.Log(a.logger(), "config_revision.activate", audit.ResultFailure,
			"tenant_id", tenantID, "agent_id", agentID.String(), "revision_id", revisionID,
			"digest", current.Digest, "error", audit.Error(err))
		return
	}
	skillCount := 0
	if materialized != nil {
		skillCount = len(materialized.Skills)
	}
	audit.Log(a.logger(), "config_revision.activate", audit.ResultSuccess,
		"tenant_id", tenantID, "agent_id", agentID.String(), "revision_id", revisionID,
		"digest", revision.Digest, "status", revision.Status, "materialized_skills", skillCount)
	c.JSON(http.StatusOK, gin.H{"revision": revision})
}

func (a API) rejectConfigRevision(c *gin.Context) {
	store, ok := a.configRevisions()
	if !ok {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "operation unavailable"})
		return
	}
	agentID, ok := pathUUID(c, "agentId")
	if !ok {
		return
	}
	revisionID, ok := revisionIDParam(c)
	if !ok {
		return
	}
	var input struct {
		Reason string `json:"reason"`
	}
	body, err := io.ReadAll(c.Request.Body)
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid JSON"})
		return
	}
	if len(bytes.TrimSpace(body)) > 0 {
		decoder := json.NewDecoder(bytes.NewReader(body))
		decoder.DisallowUnknownFields()
		if decoder.Decode(&input) != nil {
			c.JSON(http.StatusBadRequest, gin.H{"error": "invalid JSON"})
			return
		}
		if decoder.Decode(new(any)) != io.EOF {
			c.JSON(http.StatusBadRequest, gin.H{"error": "invalid JSON"})
			return
		}
	}
	tenantID := c.Param("tenantId")
	revision, err := store.RejectConfigRevision(c.Request.Context(), tenantID, agentID, revisionID, input.Reason)
	if !a.writeConfigRevisionError(c, err) {
		audit.Log(a.logger(), "config_revision.reject", audit.ResultFailure,
			"tenant_id", tenantID, "agent_id", agentID.String(), "revision_id", revisionID,
			"reason_length", len(input.Reason), "error", audit.Error(err))
		return
	}
	audit.Log(a.logger(), "config_revision.reject", audit.ResultSuccess,
		"tenant_id", tenantID, "agent_id", agentID.String(), "revision_id", revisionID,
		"digest", revision.Digest, "status", revision.Status, "reason_length", len(input.Reason))
	c.JSON(http.StatusOK, gin.H{"revision": revision})
}

func (a API) archiveConfigRevision(c *gin.Context) {
	store, ok := a.configRevisions()
	if !ok {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "operation unavailable"})
		return
	}
	agentID, ok := pathUUID(c, "agentId")
	if !ok {
		return
	}
	revisionID, ok := revisionIDParam(c)
	if !ok {
		return
	}
	tenantID := c.Param("tenantId")
	revision, err := store.ArchiveConfigRevision(c.Request.Context(), tenantID, agentID, revisionID)
	if !a.writeConfigRevisionError(c, err) {
		audit.Log(a.logger(), "config_revision.archive", audit.ResultFailure,
			"tenant_id", tenantID, "agent_id", agentID.String(), "revision_id", revisionID,
			"error", audit.Error(err))
		return
	}
	audit.Log(a.logger(), "config_revision.archive", audit.ResultSuccess,
		"tenant_id", tenantID, "agent_id", agentID.String(), "revision_id", revisionID,
		"digest", revision.Digest, "status", revision.Status)
	c.JSON(http.StatusOK, gin.H{"revision": revision})
}

func (a API) writeSkillError(c *gin.Context, err error) {
	switch {
	case errors.Is(err, domain.ErrSkillCredentialUnavailable):
		c.JSON(http.StatusBadRequest, gin.H{"error": "skill credential is unavailable"})
	case errors.Is(err, domain.ErrSkillDigestMismatch),
		errors.Is(err, domain.ErrSkillSizeLimit),
		errors.Is(err, domain.ErrSkillUnsafeArchive),
		errors.Is(err, domain.ErrSkillInvalidArtifact),
		errors.Is(err, domain.ErrInvalidSkillReference):
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid skill artifact"})
	default:
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "skill materialization failed"})
	}
}

func (a API) writeConfigRevisionError(c *gin.Context, err error) bool {
	switch {
	case err == nil:
		return true
	case errors.Is(err, pgx.ErrNoRows):
		c.JSON(http.StatusNotFound, gin.H{"error": "resource not found"})
	case errors.Is(err, domain.ErrConfigConflict), errors.Is(err, domain.ErrConfigTransition),
		errors.Is(err, domain.ErrSkillsNotMaterialized):
		c.JSON(http.StatusConflict, gin.H{"error": err.Error()})
	case errors.Is(err, domain.ErrInvalidConfig), errors.Is(err, domain.ErrInvalidRevisionID),
		errors.Is(err, domain.ErrInvalidAlias):
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
	default:
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "operation unavailable"})
	}
	return false
}
