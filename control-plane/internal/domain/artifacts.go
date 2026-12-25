package domain

import (
	"errors"
	"time"

	"github.com/google/uuid"
)

const (
	ArtifactStatePending  = "pending"
	ArtifactStateUploaded = "uploaded"
	ArtifactStateExpired  = "expired"
	ArtifactStateDeleting = "deleting"
	ArtifactStateDeleted  = "deleted"

	ArtifactSourceUpload = "upload"
	ArtifactSourceAgent  = "agent"
)

// Artifact is the tenant-facing metadata for an uploaded or pending object.
// StorageKey is an internal opaque locator (never a filesystem path) and is
// never serialized to API responses or audit logs.
type Artifact struct {
	ID        uuid.UUID  `json:"id"`
	TenantID  string     `json:"tenantId"`
	Name      string     `json:"name,omitempty"`
	MediaType string     `json:"mediaType,omitempty"`
	Size      *int64     `json:"size,omitempty"`
	Digest    string     `json:"digest,omitempty"`
	URI       string     `json:"uri"`
	State     string     `json:"state"`
	Source    string     `json:"source"`
	RequestID *uuid.UUID `json:"requestId,omitempty"`
	// RuntimeArtifactID is the producer-local id and part of the import
	// idempotency key. It is internal and never exposed to tenants.
	RuntimeArtifactID string `json:"-"`
	// ExpiresAt is nil for tenant uploads and for agent imports configured
	// with no expiry. It is otherwise the control-plane TTL deadline.
	ExpiresAt       *time.Time `json:"expiresAt,omitempty"`
	StorageKey      string     `json:"-"`
	CreatedBy       string     `json:"-"`
	CreatedAt       time.Time  `json:"createdAt"`
	UpdatedAt       time.Time  `json:"updatedAt"`
	UploadExpiresAt time.Time  `json:"uploadExpiresAt"`
	UploadedAt      *time.Time `json:"uploadedAt,omitempty"`
	DeletedAt       *time.Time `json:"deletedAt,omitempty"`
}

var (
	ErrArtifactNotFound        = errors.New("artifact not found")
	ErrArtifactNotPending      = errors.New("artifact is not pending")
	ErrArtifactAlreadyUploaded = errors.New("artifact already uploaded")
	ErrArtifactExpired         = errors.New("artifact upload expired")
	ErrArtifactSizeMismatch    = errors.New("artifact size does not match declared size")
	ErrArtifactDigestMismatch  = errors.New("artifact digest does not match declared digest")
	ErrArtifactEmpty           = errors.New("artifact is empty")
	ErrArtifactNotUploaded     = errors.New("artifact is not uploaded")
	ErrArtifactAlreadyImported = errors.New("artifact already imported")
)

// ArtifactRef is the canonical Runtime Protocol v2 §7.2 artifact reference
// shape shared by control-plane artifacts and subagent orchestration.
type ArtifactRef struct {
	URI       string `json:"uri"`
	MediaType string `json:"mediaType,omitempty"`
	Name      string `json:"name,omitempty"`
	Size      *int64 `json:"size,omitempty"`
	Digest    string `json:"digest,omitempty"`
}

// ArtifactFilter narrows a tenant artifact list. An empty Source matches both
// tenant uploads and agent imports; RequestID selects one request's imports.
type ArtifactFilter struct {
	Source    string
	RequestID *uuid.UUID
}
