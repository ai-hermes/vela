package api

import (
	"errors"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/artifacts"
	"github.com/ai-hermes/vela/control-plane/internal/audit"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
)

func (a API) artifactService(c *gin.Context, operation string) (*artifacts.Service, bool) {
	if a.Artifacts == nil || !a.Artifacts.Available() {
		a.recordArtifactMetric(operation, "error")
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "artifact service is unavailable"})
		return nil, false
	}
	return a.Artifacts, true
}

func (a API) recordArtifactMetric(operation, result string) {
	a.metrics().ArtifactOperations.WithLabelValues(operation, result).Inc()
}

func (a API) auditArtifact(c *gin.Context, event, result, tenantID string, artifactID uuid.UUID, extra ...any) {
	attrs := make([]any, 0, 8+len(extra))
	if tenantID != "" {
		attrs = append(attrs, "tenant_id", tenantID)
	}
	if artifactID != uuid.Nil {
		attrs = append(attrs, "artifact_id", artifactID.String())
	}
	attrs = append(attrs, extra...)
	audit.Log(a.logger(), event, result, attrs...)
}

func (a API) artifactCreator(c *gin.Context) string {
	resolved := c.GetString(ctxResolvedBy)
	if resolved == "" {
		return "tenant:" + tenant(c)
	}
	if c.GetString(ctxAuthMode) == authModeCookie {
		return "session:" + resolved
	}
	return "key:" + resolved
}

func (a API) createArtifact(c *gin.Context) {
	service, ok := a.artifactService(c, "create")
	if !ok {
		return
	}
	var input artifacts.CreateInput
	if decode(c, &input) != nil {
		a.recordArtifactMetric("create", "error")
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid JSON"})
		return
	}
	intent, err := service.CreateUploadIntent(c.Request.Context(), tenant(c), a.artifactCreator(c), input)
	if err != nil {
		result := "error"
		var inputErr *artifacts.InputError
		if errors.As(err, &inputErr) {
			c.JSON(http.StatusBadRequest, gin.H{"error": inputErr.Message})
		} else {
			c.JSON(http.StatusServiceUnavailable, gin.H{"error": "artifact service is unavailable"})
		}
		a.recordArtifactMetric("create", result)
		a.auditArtifact(c, "artifact.create", audit.ResultFailure, tenant(c), uuid.Nil, "error", artifactErrorCode(err))
		return
	}
	a.recordArtifactMetric("create", "success")
	a.auditArtifact(c, "artifact.create", audit.ResultSuccess, tenant(c), intent.Artifact.ID,
		"state", intent.Artifact.State, "media_type", intent.Artifact.MediaType,
		"size", intent.Artifact.Size, "digest", intent.Artifact.Digest)
	c.JSON(http.StatusCreated, gin.H{
		"artifact": intent.Artifact,
		"upload": gin.H{
			"url": intent.URL, "method": http.MethodPut, "expiresAt": intent.ExpiresAt,
		},
	})
}

func (a API) uploadArtifact(c *gin.Context) {
	if a.Artifacts == nil || !a.Artifacts.Available() {
		a.recordArtifactMetric("upload", "error")
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "artifact service is unavailable"})
		return
	}
	artifact, err := a.Artifacts.Upload(c.Request.Context(), c.Param("token"), c.Request.Body, c.Request.ContentLength)
	if err != nil {
		a.writeArtifactUploadError(c, err)
		return
	}
	a.recordArtifactMetric("upload", "success")
	a.auditArtifact(c, "artifact.upload", audit.ResultSuccess, artifact.TenantID, artifact.ID,
		"state", artifact.State, "size", artifact.Size, "digest", artifact.Digest)
	c.JSON(http.StatusOK, gin.H{"artifact": artifact})
}

func (a API) writeArtifactUploadError(c *gin.Context, err error) {
	switch {
	case errors.Is(err, artifacts.ErrSigningUnavailable), errors.Is(err, artifacts.ErrStorageUnavailable):
		a.recordArtifactMetric("upload", "error")
		a.auditArtifact(c, "artifact.upload", audit.ResultFailure, "", uuid.Nil, "error", artifactErrorCode(err))
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "artifact storage is unavailable"})
	case errors.Is(err, artifacts.ErrInvalidToken), errors.Is(err, artifacts.ErrTokenExpired):
		a.recordArtifactMetric("upload", "denied")
		a.auditArtifact(c, "artifact.upload", audit.ResultDenied, "", uuid.Nil, "error", "invalid_token")
		c.JSON(http.StatusUnauthorized, gin.H{"error": "invalid or expired artifact token"})
	case errors.Is(err, domain.ErrArtifactNotFound):
		a.recordArtifactMetric("upload", "error")
		a.auditArtifact(c, "artifact.upload", audit.ResultFailure, "", uuid.Nil, "error", "not_found")
		c.JSON(http.StatusNotFound, gin.H{"error": "artifact not found"})
	case errors.Is(err, domain.ErrArtifactAlreadyUploaded):
		a.recordArtifactMetric("upload", "conflict")
		a.auditArtifact(c, "artifact.upload", audit.ResultFailure, "", uuid.Nil, "error", "already_uploaded")
		c.JSON(http.StatusConflict, gin.H{"error": "artifact already uploaded"})
	case errors.Is(err, domain.ErrArtifactExpired):
		a.recordArtifactMetric("upload", "expired")
		a.auditArtifact(c, "artifact.upload", audit.ResultFailure, "", uuid.Nil, "error", "expired")
		c.JSON(http.StatusGone, gin.H{"error": "artifact upload expired"})
	case errors.Is(err, artifacts.ErrBlobTooLarge):
		a.recordArtifactMetric("upload", "error")
		a.auditArtifact(c, "artifact.upload", audit.ResultFailure, "", uuid.Nil, "error", "too_large")
		c.JSON(http.StatusRequestEntityTooLarge, gin.H{"error": "artifact exceeds maximum size"})
	case errors.Is(err, domain.ErrArtifactEmpty):
		a.recordArtifactMetric("upload", "error")
		a.auditArtifact(c, "artifact.upload", audit.ResultFailure, "", uuid.Nil, "error", "empty")
		c.JSON(http.StatusBadRequest, gin.H{"error": "artifact is empty"})
	case errors.Is(err, domain.ErrArtifactSizeMismatch):
		a.recordArtifactMetric("upload", "error")
		a.auditArtifact(c, "artifact.upload", audit.ResultFailure, "", uuid.Nil, "error", "size_mismatch")
		c.JSON(http.StatusBadRequest, gin.H{"error": "artifact size does not match declared size"})
	case errors.Is(err, domain.ErrArtifactDigestMismatch):
		a.recordArtifactMetric("upload", "error")
		a.auditArtifact(c, "artifact.upload", audit.ResultFailure, "", uuid.Nil, "error", "digest_mismatch")
		c.JSON(http.StatusBadRequest, gin.H{"error": "artifact digest does not match declared digest"})
	default:
		a.recordArtifactMetric("upload", "error")
		a.auditArtifact(c, "artifact.upload", audit.ResultFailure, "", uuid.Nil, "error", artifactErrorCode(err))
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "artifact upload failed"})
	}
}

func (a API) getArtifact(c *gin.Context) {
	service, ok := a.artifactService(c, "get")
	if !ok {
		return
	}
	id, ok := pathUUID(c, "id")
	if !ok {
		return
	}
	artifact, err := service.Get(c.Request.Context(), tenant(c), id)
	if err != nil {
		a.writeArtifactReadError(c, err)
		return
	}
	c.JSON(http.StatusOK, gin.H{"artifact": artifact})
}

func (a API) listArtifacts(c *gin.Context) {
	service, ok := a.artifactService(c, "list")
	if !ok {
		return
	}
	limit := 20
	if raw, present := c.GetQuery("limit"); present {
		value, err := strconv.Atoi(raw)
		if err != nil || value < 1 || value > 100 {
			invalidQuery(c)
			return
		}
		limit = value
	}
	var cursorTime *time.Time
	var cursorID *uuid.UUID
	if raw, present := c.GetQuery("cursor"); present {
		createdAt, id, err := decodeCursor(raw)
		if err != nil {
			invalidQuery(c)
			return
		}
		cursorTime, cursorID = &createdAt, &id
	}
	artifactsList, err := service.List(c.Request.Context(), tenant(c), cursorTime, cursorID, limit+1)
	if err != nil {
		a.writeArtifactReadError(c, err)
		return
	}
	var nextCursor *string
	if len(artifactsList) > limit {
		artifactsList = artifactsList[:limit]
		last := artifactsList[len(artifactsList)-1]
		cursor, err := encodeCursor(last.CreatedAt, last.ID)
		if err != nil {
			c.JSON(http.StatusServiceUnavailable, gin.H{"error": "artifact service is unavailable"})
			return
		}
		nextCursor = &cursor
	}
	if artifactsList == nil {
		artifactsList = []domain.Artifact{}
	}
	c.JSON(http.StatusOK, gin.H{"items": artifactsList, "nextCursor": nextCursor})
}

func (a API) downloadArtifactURL(c *gin.Context) {
	service, ok := a.artifactService(c, "download_url")
	if !ok {
		return
	}
	id, ok := pathUUID(c, "id")
	if !ok {
		return
	}
	intent, err := service.DownloadIntent(c.Request.Context(), tenant(c), id)
	if err != nil {
		switch {
		case errors.Is(err, domain.ErrArtifactNotFound):
			a.recordArtifactMetric("download_url", "error")
			a.auditArtifact(c, "artifact.download_url", audit.ResultFailure, tenant(c), id, "error", "not_found")
			c.JSON(http.StatusNotFound, gin.H{"error": "artifact not found"})
		case errors.Is(err, domain.ErrArtifactExpired):
			a.recordArtifactMetric("download_url", "expired")
			a.auditArtifact(c, "artifact.download_url", audit.ResultFailure, tenant(c), id, "error", "expired")
			c.JSON(http.StatusGone, gin.H{"error": "artifact has expired"})
		case errors.Is(err, domain.ErrArtifactNotUploaded):
			a.recordArtifactMetric("download_url", "conflict")
			a.auditArtifact(c, "artifact.download_url", audit.ResultFailure, tenant(c), id, "error", "not_uploaded")
			c.JSON(http.StatusConflict, gin.H{"error": "artifact is not uploaded"})
		default:
			a.recordArtifactMetric("download_url", "error")
			a.auditArtifact(c, "artifact.download_url", audit.ResultFailure, tenant(c), id, "error", artifactErrorCode(err))
			c.JSON(http.StatusServiceUnavailable, gin.H{"error": "artifact service is unavailable"})
		}
		return
	}
	a.recordArtifactMetric("download_url", "success")
	a.auditArtifact(c, "artifact.download_url", audit.ResultSuccess, tenant(c), id, "state", intent.Artifact.State)
	c.JSON(http.StatusOK, gin.H{
		"artifact": intent.Artifact,
		"download": gin.H{
			"url": intent.URL, "method": http.MethodGet, "expiresAt": intent.ExpiresAt,
		},
	})
}

func (a API) deleteArtifact(c *gin.Context) {
	service, ok := a.artifactService(c, "delete")
	if !ok {
		return
	}
	id, ok := pathUUID(c, "id")
	if !ok {
		return
	}
	artifact, changed, cleanupErr := service.Delete(c.Request.Context(), tenant(c), id)
	if errors.Is(cleanupErr, artifacts.ErrSigningUnavailable) || errors.Is(cleanupErr, artifacts.ErrStorageUnavailable) {
		cleanupErr = artifacts.ErrStorageUnavailable
	}
	if artifact.ID == uuid.Nil {
		if errors.Is(cleanupErr, domain.ErrArtifactNotFound) {
			a.recordArtifactMetric("delete", "error")
			a.auditArtifact(c, "artifact.delete", audit.ResultFailure, tenant(c), id, "error", "not_found")
			c.JSON(http.StatusNotFound, gin.H{"error": "artifact not found"})
			return
		}
		a.recordArtifactMetric("delete", "error")
		a.auditArtifact(c, "artifact.delete", audit.ResultFailure, tenant(c), id, "error", artifactErrorCode(cleanupErr))
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "artifact service is unavailable"})
		return
	}
	if cleanupErr != nil {
		a.logger().Warn("artifact object cleanup failed", "tenant_id", tenant(c), "artifact_id", id.String())
	}
	a.recordArtifactMetric("delete", "success")
	a.auditArtifact(c, "artifact.delete", audit.ResultSuccess, tenant(c), id, "state", artifact.State, "changed", changed)
	c.Status(http.StatusNoContent)
}

func (a API) downloadArtifact(c *gin.Context) {
	if a.Artifacts == nil || !a.Artifacts.Available() {
		a.recordArtifactMetric("download", "error")
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "artifact service is unavailable"})
		return
	}
	artifact, reader, size, err := a.Artifacts.OpenDownload(c.Request.Context(), c.Param("token"))
	if err != nil {
		a.writeArtifactDownloadError(c, err)
		return
	}
	defer func() { _ = reader.Close() }()
	contentType := artifact.MediaType
	if contentType == "" {
		contentType = "application/octet-stream"
	}
	c.Header("Content-Type", contentType)
	c.Header("Content-Length", strconv.FormatInt(size, 10))
	c.Header("Content-Disposition", safeContentDisposition(artifact.Name, artifact.ID.String()))
	c.Header("Cache-Control", "private, no-store")
	if c.Request.Method == http.MethodHead {
		a.recordArtifactMetric("download", "success")
		a.auditArtifact(c, "artifact.download", audit.ResultSuccess, artifact.TenantID, artifact.ID, "size", size)
		c.Status(http.StatusOK)
		return
	}
	c.Status(http.StatusOK)
	if _, err := io.Copy(c.Writer, reader); err != nil {
		a.recordArtifactMetric("download", "error")
		a.auditArtifact(c, "artifact.download", audit.ResultFailure, artifact.TenantID, artifact.ID, "error", "stream_failed")
		return
	}
	a.recordArtifactMetric("download", "success")
	a.auditArtifact(c, "artifact.download", audit.ResultSuccess, artifact.TenantID, artifact.ID, "size", size)
}

func (a API) writeArtifactDownloadError(c *gin.Context, err error) {
	switch {
	case errors.Is(err, artifacts.ErrInvalidToken), errors.Is(err, artifacts.ErrTokenExpired):
		a.recordArtifactMetric("download", "denied")
		a.auditArtifact(c, "artifact.download", audit.ResultDenied, "", uuid.Nil, "error", "invalid_token")
		c.JSON(http.StatusUnauthorized, gin.H{"error": "invalid or expired artifact token"})
	case errors.Is(err, domain.ErrArtifactNotFound):
		a.recordArtifactMetric("download", "error")
		a.auditArtifact(c, "artifact.download", audit.ResultFailure, "", uuid.Nil, "error", "not_found")
		c.JSON(http.StatusNotFound, gin.H{"error": "artifact not found"})
	case errors.Is(err, domain.ErrArtifactExpired):
		a.recordArtifactMetric("download", "expired")
		a.auditArtifact(c, "artifact.download", audit.ResultFailure, "", uuid.Nil, "error", "expired")
		c.JSON(http.StatusGone, gin.H{"error": "artifact has expired"})
	case errors.Is(err, domain.ErrArtifactNotUploaded):
		a.recordArtifactMetric("download", "conflict")
		a.auditArtifact(c, "artifact.download", audit.ResultFailure, "", uuid.Nil, "error", "not_available")
		c.JSON(http.StatusConflict, gin.H{"error": "artifact is not available"})
	default:
		a.recordArtifactMetric("download", "error")
		a.auditArtifact(c, "artifact.download", audit.ResultFailure, "", uuid.Nil, "error", artifactErrorCode(err))
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "artifact storage is unavailable"})
	}
}

func (a API) writeArtifactReadError(c *gin.Context, err error) {
	switch {
	case errors.Is(err, domain.ErrArtifactNotFound):
		c.JSON(http.StatusNotFound, gin.H{"error": "artifact not found"})
	case errors.Is(err, domain.ErrArtifactExpired):
		c.JSON(http.StatusGone, gin.H{"error": "artifact has expired"})
	default:
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "artifact service is unavailable"})
	}
}

func artifactErrorCode(err error) string {
	switch {
	case err == nil:
		return ""
	case errors.Is(err, artifacts.ErrSigningUnavailable):
		return "signing_unavailable"
	case errors.Is(err, artifacts.ErrStorageUnavailable), errors.Is(err, artifacts.ErrBlobNotFound):
		return "storage_unavailable"
	case errors.Is(err, artifacts.ErrInvalidToken), errors.Is(err, artifacts.ErrTokenExpired):
		return "invalid_token"
	case errors.Is(err, domain.ErrArtifactNotFound):
		return "not_found"
	case errors.Is(err, domain.ErrArtifactAlreadyUploaded):
		return "already_uploaded"
	case errors.Is(err, domain.ErrArtifactExpired):
		return "expired"
	case errors.Is(err, artifacts.ErrBlobTooLarge):
		return "too_large"
	case errors.Is(err, domain.ErrArtifactEmpty):
		return "empty"
	case errors.Is(err, domain.ErrArtifactSizeMismatch):
		return "size_mismatch"
	case errors.Is(err, domain.ErrArtifactDigestMismatch):
		return "digest_mismatch"
	case errors.Is(err, domain.ErrArtifactNotUploaded):
		return "not_uploaded"
	default:
		return "unavailable"
	}
}

func safeContentDisposition(name, fallback string) string {
	raw := name
	if raw == "" {
		raw = fallback
	}
	var ascii strings.Builder
	for _, r := range raw {
		if r >= 0x20 && r <= 0x7e && r != '"' && r != '\\' && r != ';' {
			ascii.WriteRune(r)
		} else {
			ascii.WriteByte('_')
		}
		if ascii.Len() >= 120 {
			break
		}
	}
	fallbackName := ascii.String()
	if fallbackName == "" {
		fallbackName = "artifact"
	}
	encoded := url.PathEscape(raw)
	return `attachment; filename="` + fallbackName + `"; filename*=UTF-8''` + encoded
}
