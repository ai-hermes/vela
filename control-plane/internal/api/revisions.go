package api

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/audit"
	"github.com/ai-hermes/vela/control-plane/internal/configbundle/registry"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/ai-hermes/vela/control-plane/internal/store"
	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

type revisionBudgetFailureRecorder interface {
	RecordRunBudgetFailure(context.Context, string, uuid.UUID, string, string, json.RawMessage)
}

type configRevisionStore interface {
	CreateConfigRevision(context.Context, string, uuid.UUID, string, json.RawMessage, string, bool) (domain.ConfigRevision, error)
	GetConfigRevision(context.Context, string, uuid.UUID, string) (domain.ConfigRevision, error)
	GetActiveConfigRevision(context.Context, string, uuid.UUID) (domain.ConfigRevision, error)
	ListConfigRevisions(context.Context, string, uuid.UUID, domain.ConfigRevisionFilter, int) ([]domain.ConfigRevision, error)
	ActivateConfigRevision(context.Context, string, uuid.UUID, string, string, *domain.ConfigMaterialization) (domain.ConfigRevision, error)
	RejectConfigRevision(context.Context, string, uuid.UUID, string, string, ...string) (domain.ConfigRevision, error)
	ArchiveConfigRevision(context.Context, string, uuid.UUID, string, ...string) (domain.ConfigRevision, error)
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

type configRevisionJSON struct {
	RestoredFrom       string                     `json:"restoredFrom,omitempty"`
	TenantID           string                     `json:"tenantId"`
	AgentID            uuid.UUID                  `json:"agentId"`
	RevisionID         string                     `json:"revisionId"`
	Digest             string                     `json:"digest"`
	Status             string                     `json:"status"`
	CreatedBy          string                     `json:"createdBy"`
	CreatedAt          time.Time                  `json:"createdAt"`
	UpdatedAt          time.Time                  `json:"updatedAt"`
	ActivatedAt        *time.Time                 `json:"activatedAt,omitempty"`
	RejectedReason     *string                    `json:"rejectedReason,omitempty"`
	RejectedAt         *time.Time                 `json:"rejectedAt,omitempty"`
	ArchivedAt         *time.Time                 `json:"archivedAt,omitempty"`
	MaterializedAt     *time.Time                 `json:"materializedAt,omitempty"`
	MaterializedSkills []domain.MaterializedSkill `json:"materializedSkills,omitempty"`
	Aliases            []domain.SubagentAlias     `json:"aliases,omitempty"`
}

// marshalRevisionObject embeds the stored canonical config bytes verbatim.
// encoding/json would re-escape HTML-sensitive characters (and U+2028/U+2029)
// inside json.RawMessage, which would break sha256(returned config) == digest.
func marshalRevisionObject(revision domain.ConfigRevision) ([]byte, error) {
	if len(revision.Config) == 0 {
		return nil, errors.New("stored config is empty")
	}
	meta, err := json.Marshal(configRevisionJSON{
		RestoredFrom: revision.RestoredFrom,
		TenantID:     revision.TenantID, AgentID: revision.AgentID, RevisionID: revision.RevisionID,
		Digest: revision.Digest, Status: revision.Status, CreatedBy: revision.CreatedBy,
		CreatedAt: revision.CreatedAt, UpdatedAt: revision.UpdatedAt,
		ActivatedAt: revision.ActivatedAt, RejectedReason: revision.RejectedReason,
		RejectedAt: revision.RejectedAt, ArchivedAt: revision.ArchivedAt,
		MaterializedAt: revision.MaterializedAt, MaterializedSkills: revision.MaterializedSkills,
		Aliases: revision.Aliases,
	})
	if err != nil {
		return nil, err
	}
	var buffer bytes.Buffer
	buffer.WriteString(`{"config":`)
	buffer.Write(revision.Config)
	if len(meta) > 2 {
		buffer.WriteByte(',')
		buffer.Write(meta[1:])
	} else {
		buffer.WriteByte('}')
	}
	return buffer.Bytes(), nil
}

func marshalRevisionResponse(revision domain.ConfigRevision) ([]byte, error) {
	object, err := marshalRevisionObject(revision)
	if err != nil {
		return nil, err
	}
	var buffer bytes.Buffer
	buffer.WriteString(`{"revision":`)
	buffer.Write(object)
	buffer.WriteByte('}')
	return buffer.Bytes(), nil
}

func marshalRevisionList(revisions []domain.ConfigRevision, nextCursor *string) ([]byte, error) {
	var buffer bytes.Buffer
	buffer.WriteString(`{"revisions":[`)
	for i, revision := range revisions {
		if i > 0 {
			buffer.WriteByte(',')
		}
		object, err := marshalRevisionObject(revision)
		if err != nil {
			return nil, err
		}
		buffer.Write(object)
	}
	buffer.WriteString(`],"nextCursor":`)
	cursorJSON, err := json.Marshal(nextCursor)
	if err != nil {
		return nil, err
	}
	buffer.Write(cursorJSON)
	buffer.WriteByte('}')
	return buffer.Bytes(), nil
}

func writeRevisionResponse(c *gin.Context, status int, revision domain.ConfigRevision) {
	payload, err := marshalRevisionResponse(revision)
	if err != nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "operation unavailable"})
		return
	}
	c.Data(status, "application/json; charset=utf-8", payload)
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
	createdBy := adminPrincipal(c)
	if createdBy == "" {
		c.JSON(http.StatusForbidden, gin.H{"error": "admin principal is unavailable"})
		return
	}
	revision, err := store.CreateConfigRevision(c.Request.Context(), tenantID, agentID, input.RevisionID, input.Config, createdBy, input.RequireApproval)
	if !a.writeConfigRevisionError(c, err) {
		var invalidModelParams *domain.InvalidModelParamsError
		reason := "create_failed"
		switch {
		case errors.Is(err, domain.ErrInvalidMCPServers):
			reason = "invalid_mcp_servers"
		case errors.As(err, &invalidModelParams):
			reason = "invalid_model_params"
		case errors.Is(err, domain.ErrInvalidConfig), errors.Is(err, domain.ErrInvalidAlias):
			reason = "invalid_config"
		}
		audit.Log(a.logger(), "config_revision.create", audit.ResultFailure,
			"tenant_id", tenantID, "agent_id", agentID.String(), "reason", reason)
		return
	}
	audit.Log(a.logger(), "config_revision.create", audit.ResultSuccess,
		"tenant_id", tenantID, "agent_id", agentID.String(), "revision_id", revision.RevisionID,
		"digest", revision.Digest, "status", revision.Status, "created_by", revision.CreatedBy)
	writeRevisionResponse(c, http.StatusCreated, revision)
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
	limit := 20
	var filter domain.ConfigRevisionFilter
	if raw, present := c.GetQuery("limit"); present {
		value, err := strconv.Atoi(raw)
		if err != nil || value < 1 || value > 100 {
			invalidQuery(c)
			return
		}
		limit = value
	}
	if raw, present := c.GetQuery("cursor"); present {
		createdAt, id, err := decodeCursor(raw)
		if err != nil {
			invalidQuery(c)
			return
		}
		filter.CursorTime = &createdAt
		filter.CursorID = &id
	}
	revisions, err := store.ListConfigRevisions(c.Request.Context(), c.Param("tenantId"), agentID, filter, limit+1)
	if !a.writeConfigRevisionError(c, err) {
		return
	}
	var nextCursor *string
	if len(revisions) > limit {
		revisions = revisions[:limit]
		last := revisions[len(revisions)-1]
		cursor, err := encodeCursor(last.CreatedAt, last.ID)
		if err != nil {
			c.JSON(http.StatusServiceUnavailable, gin.H{"error": "operation unavailable"})
			return
		}
		nextCursor = &cursor
	}
	if revisions == nil {
		revisions = []domain.ConfigRevision{}
	}
	payload, err := marshalRevisionList(revisions, nextCursor)
	if err != nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "operation unavailable"})
		return
	}
	c.Data(http.StatusOK, "application/json; charset=utf-8", payload)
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
	writeRevisionResponse(c, http.StatusOK, revision)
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
	writeRevisionResponse(c, http.StatusOK, revision)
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
	revision.MaterializedAt = nil
	revision.MaterializedSkills = nil
	writeRevisionResponse(c, http.StatusOK, revision)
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
	revisions, ok := a.configRevisions()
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
	current, err := revisions.GetConfigRevision(c.Request.Context(), tenantID, agentID, revisionID)
	if !a.writeConfigRevisionError(c, err) {
		return
	}
	approver := adminPrincipal(c)
	recordFailure := func() {
		a.recordAdminAuditFailure(c, tenantID, "config_revision.activate", approver,
			map[string]any{"agentId": agentID, "revisionId": revisionID})
		if a.AuditEventsEnabled {
			if recorder, ok := a.Store.(revisionBudgetFailureRecorder); ok {
				recorder.RecordRunBudgetFailure(c.Request.Context(), tenantID, agentID, revisionID, approver, current.Config)
			}
		}
	}
	bundleFailure := func(err error) {
		recordFailure()
		a.writeBundleActivationError(c, current, err)
	}
	if current.Status != domain.ConfigRevisionStatusDraft && current.Status != domain.ConfigRevisionStatusPendingApproval {
		err := errors.New("revision is not activatable in its current status")
		recordFailure()
		audit.Log(a.logger(), "config_revision.activate", audit.ResultFailure,
			"tenant_id", tenantID, "agent_id", agentID.String(), "revision_id", revisionID,
			"status", current.Status, "error", audit.Error(err))
		c.JSON(http.StatusConflict, gin.H{"error": "invalid config revision status transition"})
		return
	}
	if approver == "" {
		recordFailure()
		audit.Log(a.logger(), "config_revision.activate", audit.ResultFailure,
			"tenant_id", tenantID, "agent_id", agentID.String(), "revision_id", revisionID,
			"status", current.Status, "error", "admin principal is unavailable")
		c.JSON(http.StatusForbidden, gin.H{"error": "admin principal is unavailable"})
		return
	}
	if current.Status == domain.ConfigRevisionStatusPendingApproval && approver == current.CreatedBy {
		recordFailure()
		audit.Log(a.logger(), "config_revision.activate", audit.ResultFailure,
			"tenant_id", tenantID, "agent_id", agentID.String(), "revision_id", revisionID,
			"status", current.Status, "error", audit.Error(domain.ErrApprovalPrincipal))
		c.JSON(http.StatusForbidden, gin.H{"error": domain.ErrApprovalPrincipal.Error()})
		return
	}
	config, err := domain.DecodeAgentConfig(current.Config)
	if err != nil {
		recordFailure()
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "stored config revision is invalid"})
		return
	}
	if len(config.RunBudget) != 0 {
		err := fmt.Errorf("%w: harness does not support run budgets", domain.ErrInvalidConfig)
		recordFailure()
		audit.Log(a.logger(), "config_revision.activate", audit.ResultFailure,
			"tenant_id", tenantID, "agent_id", agentID.String(), "revision_id", revisionID,
			"digest", current.Digest, "error", audit.Error(err))
		a.writeConfigRevisionError(c, err)
		return
	}
	ctx := c.Request.Context()
	publish := false
	var authorization registry.SkillAuthorization
	if a.ConfigBundles != nil {
		if a.ConfigBundles.Publisher == nil {
			bundleFailure(errors.New("config bundle publisher unavailable"))
			return
		}
		candidate, ok := revisions.(configBundleActivationStore)
		if !ok {
			bundleFailure(errors.New("config bundle activation store unavailable"))
			return
		}
		needed, err := candidate.AgentNeedsConfigBundle(ctx, tenantID, agentID, a.ConfigBundles.Clusters)
		if err != nil {
			bundleFailure(err)
			return
		}
		if needed {
			publish = true
			work, cancel := context.WithTimeout(ctx, a.ConfigBundles.Timeout)
			defer cancel()
			ctx = work
		}
		if publish || a.ConfigBundles.Publisher.EnforcesSkillLicense() {
			authorization, err = a.ConfigBundles.Publisher.AuthorizeSkills(ctx, a.Skills, tenantID, agentID,
				domain.ConfigReference{RevisionID: revisionID, Digest: current.Digest}, config.Skills)
			if err != nil {
				bundleFailure(err)
				return
			}
		}
	}
	var materialized *domain.ConfigMaterialization
	if len(config.Skills) > 0 {
		if a.Skills == nil {
			if publish {
				bundleFailure(errors.New("skill materializer unavailable"))
				return
			}
			recordFailure()
			audit.Log(a.logger(), "config_revision.activate", audit.ResultFailure,
				"tenant_id", tenantID, "agent_id", agentID.String(), "revision_id", revisionID,
				"error", "skill materializer is unavailable")
			c.JSON(http.StatusServiceUnavailable, gin.H{"error": "skill materialization is unavailable"})
			return
		}
		result, materializeErr := a.Skills.Materialize(ctx, tenantID, agentID, config.Skills)
		if materializeErr != nil {
			if publish {
				bundleFailure(materializeErr)
				return
			}
			recordFailure()
			audit.Log(a.logger(), "config_revision.activate", audit.ResultFailure,
				"tenant_id", tenantID, "agent_id", agentID.String(), "revision_id", revisionID,
				"digest", current.Digest, "error", audit.Error(materializeErr))
			a.writeSkillError(c, materializeErr)
			return
		}
		materialized = &result
	}
	if publish {
		if materialized == nil {
			materialized = &domain.ConfigMaterialization{}
		}
		bundle, publishErr := a.ConfigBundles.Publisher.Publish(ctx, tenantID, current.Config, current.Digest, *materialized, authorization)
		if publishErr != nil || ctx.Err() != nil {
			bundleFailure(errors.Join(publishErr, ctx.Err()))
			return
		}
		materialized.ReadyBundle = &domain.ConfigBundleReference{ContentKey: bundle.ContentKey, DiffID: bundle.DiffID}
	}
	revision, err := revisions.ActivateConfigRevision(c.Request.Context(), tenantID, agentID, revisionID, approver, materialized)
	if errors.Is(err, store.ErrConfigBundleNotReady) {
		bundleFailure(err)
		return
	}
	if err != nil {
		recordFailure()
		a.writeConfigRevisionError(c, err)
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
	writeRevisionResponse(c, http.StatusOK, revision)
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
	principal := adminPrincipal(c)
	revision, err := store.RejectConfigRevision(c.Request.Context(), tenantID, agentID, revisionID, input.Reason, principal)
	if !a.writeConfigRevisionError(c, err) {
		audit.Log(a.logger(), "config_revision.reject", audit.ResultFailure,
			"tenant_id", tenantID, "agent_id", agentID.String(), "revision_id", revisionID,
			"reason_length", len(input.Reason), "error", audit.Error(err))
		return
	}
	audit.Log(a.logger(), "config_revision.reject", audit.ResultSuccess,
		"tenant_id", tenantID, "agent_id", agentID.String(), "revision_id", revisionID,
		"digest", revision.Digest, "status", revision.Status, "reason_length", len(input.Reason))
	writeRevisionResponse(c, http.StatusOK, revision)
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
	principal := adminPrincipal(c)
	revision, err := store.ArchiveConfigRevision(c.Request.Context(), tenantID, agentID, revisionID, principal)
	if !a.writeConfigRevisionError(c, err) {
		audit.Log(a.logger(), "config_revision.archive", audit.ResultFailure,
			"tenant_id", tenantID, "agent_id", agentID.String(), "revision_id", revisionID,
			"error", audit.Error(err))
		return
	}
	audit.Log(a.logger(), "config_revision.archive", audit.ResultSuccess,
		"tenant_id", tenantID, "agent_id", agentID.String(), "revision_id", revisionID,
		"digest", revision.Digest, "status", revision.Status)
	writeRevisionResponse(c, http.StatusOK, revision)
}

func (a API) writeSkillError(c *gin.Context, err error) {
	status, message := skillErrorResponse(err)
	c.JSON(status, gin.H{"error": message})
}

func skillErrorResponse(err error) (int, string) {
	switch {
	case errors.Is(err, domain.ErrSkillCredentialUnavailable):
		return http.StatusBadRequest, "skill credential is unavailable"
	case errors.Is(err, domain.ErrSkillDigestMismatch),
		errors.Is(err, domain.ErrSkillSizeLimit),
		errors.Is(err, domain.ErrSkillUnsafeArchive),
		errors.Is(err, domain.ErrSkillInvalidArtifact),
		errors.Is(err, domain.ErrInvalidSkillReference),
		errors.Is(err, domain.ErrSkillRegistryForbidden):
		return http.StatusBadRequest, "invalid skill artifact"
	default:
		return http.StatusServiceUnavailable, "skill materialization failed"
	}
}

func (a API) writeConfigRevisionError(c *gin.Context, err error) bool {
	var invalidModelParams *domain.InvalidModelParamsError
	switch {
	case err == nil:
		return true
	case errors.As(err, &invalidModelParams):
		c.JSON(http.StatusBadRequest, gin.H{"error": invalidModelParams.Error()})
	case errors.Is(err, pgx.ErrNoRows):
		c.JSON(http.StatusNotFound, gin.H{"error": "resource not found"})
	case errors.Is(err, domain.ErrApprovalPrincipal):
		c.JSON(http.StatusForbidden, gin.H{"error": err.Error()})
	case errors.Is(err, domain.ErrConfigConflict), errors.Is(err, domain.ErrConfigTransition),
		errors.Is(err, domain.ErrRestoreSource), errors.Is(err, domain.ErrRestoreConflict),
		errors.Is(err, domain.ErrSkillsNotMaterialized):
		c.JSON(http.StatusConflict, gin.H{"error": err.Error()})
	case errors.Is(err, domain.ErrInvalidMCPServers):
		c.JSON(http.StatusBadRequest, gin.H{"error": domain.ErrInvalidMCPServers.Error()})
	case errors.Is(err, domain.ErrInvalidConfig), errors.Is(err, domain.ErrInvalidRevisionID),
		errors.Is(err, domain.ErrInvalidAlias):
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
	default:
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "operation unavailable"})
	}
	return false
}

type revisionRestorer interface {
	RestoreConfigRevision(context.Context, string, uuid.UUID, string, string, uuid.UUID) (domain.ConfigRevision, bool, error)
}

func (a API) restoreConfigRevision(c *gin.Context) {
	agent, ok := pathUUID(c, "agentId")
	if !ok {
		return
	}
	source, ok := revisionIDParam(c)
	if !ok {
		return
	}
	principal := adminPrincipal(c)
	if principal == "" {
		c.JSON(http.StatusForbidden, gin.H{"error": "admin principal is unavailable"})
		return
	}
	raw := c.GetHeader("Idempotency-Key")
	key, err := uuid.Parse(raw)
	if len(c.Request.Header.Values("Idempotency-Key")) != 1 || err != nil || key.String() != raw || key.Version() != 4 || key.Variant() != uuid.RFC4122 {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid idempotency key"})
		return
	}
	body, err := io.ReadAll(c.Request.Body)
	var obj map[string]json.RawMessage
	if err != nil || len(body) > 0 && (json.Unmarshal(body, &obj) != nil || obj == nil || len(obj) != 0) {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid JSON"})
		return
	}
	restorer, ok := a.Store.(revisionRestorer)
	if !ok {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "operation unavailable"})
		return
	}
	tenant := c.Param("tenantId")
	copy, created, err := restorer.RestoreConfigRevision(c.Request.Context(), tenant, agent, source, principal, key)
	if !a.writeConfigRevisionError(c, err) {
		if !errors.Is(err, pgx.ErrNoRows) {
			audit.Log(a.logger(), "config_revision.restore", audit.ResultFailure,
				"tenant_id", tenant, "agent_id", agent.String(), "restored_from", source, "principal", principal)
		}
		return
	}
	status := http.StatusOK
	if created {
		status = http.StatusCreated
		audit.Log(a.logger(), "config_revision.restore", audit.ResultSuccess,
			"tenant_id", tenant, "agent_id", agent.String(), "revision_id", copy.RevisionID,
			"restored_from", source, "created_by", principal)
	}
	c.Header("Location", fmt.Sprintf("/admin/v1/tenants/%s/agents/%s/config-revisions/%s", url.PathEscape(tenant), agent, copy.RevisionID))
	writeRevisionResponse(c, status, copy)
}
