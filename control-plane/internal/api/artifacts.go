package api

import (
	"errors"
	"io"
	"mime"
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

type artifactView struct {
	Artifact domain.Artifact       `json:"artifact"`
	Ref      artifacts.ArtifactRef `json:"ref"`
}

func artifactViewFor(artifact domain.Artifact) artifactView {
	return artifactView{Artifact: artifact, Ref: artifacts.RefFor(artifact)}
}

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
		var inputErr *artifacts.InputError
		if errors.As(err, &inputErr) {
			c.JSON(http.StatusBadRequest, gin.H{"error": inputErr.Message})
		} else {
			c.JSON(http.StatusServiceUnavailable, gin.H{"error": "artifact service is unavailable"})
		}
		a.recordArtifactMetric("create", "error")
		a.auditArtifact(c, "artifact.create", audit.ResultFailure, tenant(c), uuid.Nil, "error", artifactErrorCode(err))
		return
	}
	a.recordArtifactMetric("create", "success")
	a.auditArtifact(c, "artifact.create", audit.ResultSuccess, tenant(c), intent.Artifact.ID,
		"state", intent.Artifact.State, "media_type", intent.Artifact.MediaType,
		"size", intent.Artifact.Size, "digest", intent.Artifact.Digest)
	c.JSON(http.StatusCreated, gin.H{
		"artifact": intent.Artifact,
		"ref":      artifacts.RefFor(intent.Artifact),
		"upload": gin.H{
			"url": intent.URL, "method": http.MethodPut, "expiresAt": intent.ExpiresAt,
		},
	})
}

func (a API) uploadArtifact(c *gin.Context) {
	service, ok := a.artifactService(c, "upload")
	if !ok {
		return
	}
	artifact, err := service.Upload(c.Request.Context(), c.Param("token"), c.Request.Body, c.Request.ContentLength)
	if err != nil {
		a.writeArtifactUploadError(c, err)
		return
	}
	a.recordArtifactMetric("upload", "success")
	a.auditArtifact(c, "artifact.upload", audit.ResultSuccess, artifact.TenantID, artifact.ID,
		"state", artifact.State, "size", artifact.Size, "digest", artifact.Digest)
	c.JSON(http.StatusOK, artifactViewFor(artifact))
}

func (a API) writeArtifactUploadError(c *gin.Context, err error) {
	a.writeArtifactTokenError(c, "upload", "artifact.upload", err, artifactUploadMessage)
}

func (a API) writeArtifactDownloadError(c *gin.Context, err error) {
	a.writeArtifactTokenError(c, "download", "artifact.download", err, artifactDownloadMessage)
}

func (a API) writeArtifactTokenError(c *gin.Context, operation, event string, err error, message func(artifactErrorInfo) string) {
	info := classifyArtifactError(err)
	tenantID, artifactID, _ := artifacts.OperationContext(err)
	a.recordArtifactMetric(operation, info.Result)
	a.auditArtifact(c, event, info.AuditResult, tenantID, artifactID, "error", info.Code)
	c.JSON(info.Status, gin.H{"error": message(info)})
}

func artifactUploadMessage(info artifactErrorInfo) string {
	if info.Code == "expired" {
		return "artifact upload expired"
	}
	return info.Message
}

func artifactDownloadMessage(info artifactErrorInfo) string {
	switch info.Code {
	case "expired":
		return "artifact has expired"
	case "not_uploaded":
		return "artifact is not available"
	default:
		return info.Message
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
	c.JSON(http.StatusOK, artifactViewFor(artifact))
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
	filter := domain.ArtifactFilter{}
	if raw, present := c.GetQuery("source"); present {
		if raw != domain.ArtifactSourceAgent && raw != domain.ArtifactSourceUpload {
			invalidQuery(c)
			return
		}
		filter.Source = raw
	}
	if raw, present := c.GetQuery("requestId"); present {
		requestID, err := uuid.Parse(raw)
		if err != nil {
			invalidQuery(c)
			return
		}
		filter.RequestID = &requestID
	}
	artifactsList, err := service.List(c.Request.Context(), tenant(c), filter, cursorTime, cursorID, limit+1)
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
	items := make([]artifactView, 0, len(artifactsList))
	for _, artifact := range artifactsList {
		items = append(items, artifactViewFor(artifact))
	}
	c.JSON(http.StatusOK, gin.H{"items": items, "nextCursor": nextCursor})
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
		info := classifyArtifactError(err)
		a.recordArtifactMetric("download_url", info.Result)
		a.auditArtifact(c, "artifact.download_url", info.AuditResult, tenant(c), id, "error", info.Code)
		message := info.Message
		switch info.Code {
		case "expired":
			message = "artifact has expired"
		case "not_uploaded":
			message = "artifact is not uploaded"
		}
		c.JSON(info.Status, gin.H{"error": message})
		return
	}
	a.recordArtifactMetric("download_url", "success")
	a.auditArtifact(c, "artifact.download_url", audit.ResultSuccess, tenant(c), id, "state", intent.Artifact.State)
	c.JSON(http.StatusOK, gin.H{
		"artifact": intent.Artifact,
		"ref":      artifacts.RefFor(intent.Artifact),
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
	service, ok := a.artifactService(c, "download")
	if !ok {
		return
	}
	artifact, reader, size, err := service.OpenDownload(c.Request.Context(), c.Param("token"))
	if err != nil {
		a.writeArtifactDownloadError(c, err)
		return
	}
	defer func() { _ = reader.Close() }()
	c.Header("Content-Type", safeDownloadContentType(artifact.MediaType))
	c.Header("Content-Length", strconv.FormatInt(size, 10))
	c.Header("Content-Disposition", safeContentDisposition(artifact.Name, artifact.ID.String()))
	c.Header("Cache-Control", "private, no-store")
	c.Header("X-Content-Type-Options", "nosniff")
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

func (a API) writeArtifactReadError(c *gin.Context, err error) {
	info := classifyArtifactError(err)
	c.JSON(info.Status, gin.H{"error": info.Message})
}

type artifactErrorInfo struct {
	Status      int
	Result      string
	AuditResult string
	Code        string
	Message     string
}

// classifyArtifactError is the single error -> HTTP/metric/audit/code mapping
// shared by upload, download and metadata endpoints.
func classifyArtifactError(err error) artifactErrorInfo {
	switch {
	case err == nil:
		return artifactErrorInfo{Status: http.StatusOK, Code: ""}
	case errors.Is(err, artifacts.ErrSigningUnavailable):
		return artifactErrorInfo{Status: http.StatusServiceUnavailable, Result: "error", AuditResult: audit.ResultFailure,
			Code: "signing_unavailable", Message: "artifact service is unavailable"}
	case errors.Is(err, artifacts.ErrStorageUnavailable), errors.Is(err, artifacts.ErrBlobNotFound):
		return artifactErrorInfo{Status: http.StatusServiceUnavailable, Result: "error", AuditResult: audit.ResultFailure,
			Code: "storage_unavailable", Message: "artifact storage is unavailable"}
	case errors.Is(err, artifacts.ErrInvalidToken), errors.Is(err, artifacts.ErrTokenExpired):
		return artifactErrorInfo{Status: http.StatusUnauthorized, Result: "denied", AuditResult: audit.ResultDenied,
			Code: "invalid_token", Message: "invalid or expired artifact token"}
	case errors.Is(err, domain.ErrArtifactNotFound):
		return artifactErrorInfo{Status: http.StatusNotFound, Result: "error", AuditResult: audit.ResultFailure,
			Code: "not_found", Message: "artifact not found"}
	case errors.Is(err, domain.ErrArtifactAlreadyUploaded):
		return artifactErrorInfo{Status: http.StatusConflict, Result: "conflict", AuditResult: audit.ResultFailure,
			Code: "already_uploaded", Message: "artifact already uploaded"}
	case errors.Is(err, domain.ErrArtifactExpired):
		return artifactErrorInfo{Status: http.StatusGone, Result: "expired", AuditResult: audit.ResultFailure,
			Code: "expired", Message: "artifact has expired"}
	case errors.Is(err, artifacts.ErrBlobTooLarge):
		return artifactErrorInfo{Status: http.StatusRequestEntityTooLarge, Result: "error", AuditResult: audit.ResultFailure,
			Code: "too_large", Message: "artifact exceeds maximum size"}
	case errors.Is(err, domain.ErrArtifactEmpty):
		return artifactErrorInfo{Status: http.StatusBadRequest, Result: "error", AuditResult: audit.ResultFailure,
			Code: "empty", Message: "artifact is empty"}
	case errors.Is(err, domain.ErrArtifactSizeMismatch):
		return artifactErrorInfo{Status: http.StatusBadRequest, Result: "error", AuditResult: audit.ResultFailure,
			Code: "size_mismatch", Message: "artifact size does not match declared size"}
	case errors.Is(err, domain.ErrArtifactDigestMismatch):
		return artifactErrorInfo{Status: http.StatusBadRequest, Result: "error", AuditResult: audit.ResultFailure,
			Code: "digest_mismatch", Message: "artifact digest does not match declared digest"}
	case errors.Is(err, domain.ErrArtifactNotUploaded):
		return artifactErrorInfo{Status: http.StatusConflict, Result: "conflict", AuditResult: audit.ResultFailure,
			Code: "not_uploaded", Message: "artifact is not uploaded"}
	default:
		return artifactErrorInfo{Status: http.StatusServiceUnavailable, Result: "error", AuditResult: audit.ResultFailure,
			Code: "unavailable", Message: "artifact service is unavailable"}
	}
}

func artifactErrorCode(err error) string {
	return classifyArtifactError(err).Code
}

// safeDownloadMediaTypes is an allowlist of inert media types safe to echo in
// a download Content-Type. Anything else falls back to application/octet-stream
// (always combined with Content-Disposition: attachment and nosniff).
var safeDownloadMediaTypes = map[string]bool{
	"application/json":         true,
	"application/octet-stream": true,
	"application/pdf":          true,
	"application/zip":          true,
	"application/gzip":         true,
	"image/gif":                true,
	"image/jpeg":               true,
	"image/png":                true,
	"image/webp":               true,
	"text/csv":                 true,
	"text/plain":               true,
}

func safeDownloadContentType(mediaType string) string {
	if mediaType == "" {
		return "application/octet-stream"
	}
	parsed, _, err := mime.ParseMediaType(mediaType)
	if err != nil || !safeDownloadMediaTypes[parsed] {
		return "application/octet-stream"
	}
	return parsed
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
