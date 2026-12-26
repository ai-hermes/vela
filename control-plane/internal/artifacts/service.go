package artifacts

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/url"
	"regexp"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/google/uuid"
)

const (
	DefaultMaxBytes            int64 = 64 << 20
	DefaultURLTTL                    = 15 * time.Minute
	MaxArtifactRefBytes              = 2048
	DefaultMaintenanceBatch          = 100
	DefaultMaintenanceInterval       = time.Minute
	DefaultStaleTempAge              = time.Hour
	// DefaultAgentArtifactTTL keeps imported Agent output for 30 days
	// (agent-artifacts.md §5.3). Zero disables expiry.
	DefaultAgentArtifactTTL = 720 * time.Hour
)

var sha256DigestPattern = regexp.MustCompile(`^sha256:[0-9a-f]{64}$`)

// Store is the persistence surface required by the artifact service. The
// control-plane store implements it. Mutating calls receive the service clock
// so expiry, signing and state transitions agree.
type Store interface {
	CreateArtifact(context.Context, domain.Artifact) (domain.Artifact, error)
	GetArtifact(context.Context, string, uuid.UUID) (domain.Artifact, error)
	ListArtifacts(context.Context, string, domain.ArtifactFilter, *time.Time, *uuid.UUID, int) ([]domain.Artifact, error)
	ExpireArtifact(context.Context, string, uuid.UUID, time.Time) (domain.Artifact, error)
	ExpirePendingArtifacts(context.Context, time.Time, int) (int, error)
	MarkDueAgentArtifactsDeleting(context.Context, time.Time, int) ([]domain.Artifact, error)
	GetAgentArtifact(context.Context, uuid.UUID, string) (domain.Artifact, bool, error)
	ListRequestArtifacts(context.Context, string, uuid.UUID) ([]domain.Artifact, error)
	CreateAgentArtifact(context.Context, domain.Artifact, func() error) (domain.Artifact, error)
	CompensateFailedAgentImport(context.Context, string, uuid.UUID, string, func() error) (bool, error)
	CompleteArtifactUpload(context.Context, string, uuid.UUID, int64, string, time.Time, func() error) (domain.Artifact, error)
	CompensateFailedUploadCommit(context.Context, string, uuid.UUID, string, func() error) (bool, error)
	MarkArtifactDeleting(context.Context, string, uuid.UUID, time.Time) (domain.Artifact, bool, error)
	FinalizeArtifactDeleted(context.Context, string, uuid.UUID, time.Time) (domain.Artifact, error)
	ListDeletingArtifacts(context.Context, int) ([]domain.Artifact, error)
}

// Service coordinates artifact metadata, presigned tokens and blob storage.
type Service struct {
	Store            Store
	Blobs            BlobStore
	Keys             *KeyRing
	MaxBytes         int64
	URLTTL           time.Duration
	Now              func() time.Time
	Logger           *slog.Logger
	TempMaxAge       time.Duration
	MaintenanceBatch int
	AgentArtifactTTL time.Duration
}

// OperationError attaches verified token scope to an artifact operation error
// so API failure audits can include tenant and artifact context without
// re-parsing or trusting the token again.
type OperationError struct {
	TenantID   string
	ArtifactID uuid.UUID
	Err        error
}

func (e *OperationError) Error() string { return e.Err.Error() }
func (e *OperationError) Unwrap() error { return e.Err }

func OperationContext(err error) (string, uuid.UUID, bool) {
	var operationErr *OperationError
	if errors.As(err, &operationErr) {
		return operationErr.TenantID, operationErr.ArtifactID, true
	}
	return "", uuid.Nil, false
}

func (s *Service) now() time.Time {
	if s != nil && s.Now != nil {
		return s.Now().UTC()
	}
	return time.Now().UTC()
}

func (s *Service) maxBytes() int64 {
	if s != nil && s.MaxBytes > 0 {
		return s.MaxBytes
	}
	return DefaultMaxBytes
}

func (s *Service) urlTTL() time.Duration {
	if s != nil && s.URLTTL > 0 {
		return s.URLTTL
	}
	return DefaultURLTTL
}

func (s *Service) maintenanceBatch() int {
	if s != nil && s.MaintenanceBatch > 0 {
		return s.MaintenanceBatch
	}
	return DefaultMaintenanceBatch
}

func (s *Service) tempMaxAge() time.Duration {
	if s != nil && s.TempMaxAge > 0 {
		return s.TempMaxAge
	}
	return DefaultStaleTempAge
}

func (s *Service) Available() bool {
	return s != nil && s.Store != nil && s.Blobs != nil && s.Keys != nil
}

// InputError is a client-validation failure with a safe message.
type InputError struct{ Message string }

func (e *InputError) Error() string { return e.Message }

type CreateInput struct {
	Name      *string `json:"name"`
	MediaType *string `json:"mediaType"`
	Size      *int64  `json:"size"`
	Digest    *string `json:"digest"`
}

// ArtifactIntent is a signed upload or download URL for one artifact.
type ArtifactIntent struct {
	Artifact  domain.Artifact
	URL       string
	ExpiresAt time.Time
}

// ArtifactURI returns the stable opaque artifact reference URI. It contains
// only the (escaped) tenant and artifact id, never a presigned token or
// storage path.
func ArtifactURI(tenantID string, id uuid.UUID) string {
	return "vela-artifact://artifacts/" + url.PathEscape(tenantID) + "/" + id.String()
}

// ArtifactRef is the shared Runtime Protocol v2 §7.2 reference shape from the
// domain package; the alias keeps existing artifacts call sites concise while
// avoiding a second incompatible definition for subagent orchestration.
type ArtifactRef = domain.ArtifactRef

func RefFor(artifact domain.Artifact) ArtifactRef {
	return ArtifactRef{
		URI: artifact.URI, MediaType: artifact.MediaType, Name: artifact.Name,
		Size: artifact.Size, Digest: artifact.Digest,
	}
}

// ValidateArtifactRef enforces the §7.2 per-item bounds before a ref can be
// returned to clients (which may forward it into `/input`).
func ValidateArtifactRef(ref ArtifactRef) error {
	if strings.TrimSpace(ref.URI) == "" || len(ref.URI) > 2048 {
		return &InputError{Message: "invalid artifact reference uri"}
	}
	if ref.Name != "" && (utf8.RuneCountInString(ref.Name) > 255 || !utf8.ValidString(ref.Name)) {
		return &InputError{Message: "invalid artifact reference name"}
	}
	if ref.MediaType != "" && len(ref.MediaType) > 255 {
		return &InputError{Message: "invalid artifact reference mediaType"}
	}
	if ref.Digest != "" && len(ref.Digest) > 255 {
		return &InputError{Message: "invalid artifact reference digest"}
	}
	if ref.Size != nil && *ref.Size < 0 {
		return &InputError{Message: "invalid artifact reference size"}
	}
	raw, err := json.Marshal(ref)
	if err != nil || len(raw) > MaxArtifactRefBytes {
		return &InputError{Message: "artifact reference exceeds 2 KiB"}
	}
	return nil
}

func StorageKey(tenantID string, id uuid.UUID) string {
	sum := sha256.Sum256([]byte(tenantID))
	return hex.EncodeToString(sum[:]) + "/" + id.String()
}

type validatedCreateInput struct {
	Name      string
	MediaType string
	Digest    string
	Size      *int64
}

func validateCreateInput(input CreateInput, maxBytes int64) (validatedCreateInput, error) {
	var out validatedCreateInput
	if input.Name != nil {
		value := *input.Name
		if !validArtifactName(value) {
			return out, &InputError{Message: "invalid name"}
		}
		out.Name = value
	}
	if input.MediaType != nil {
		value := *input.MediaType
		if !validArtifactMediaType(value) {
			return out, &InputError{Message: "invalid mediaType"}
		}
		out.MediaType = value
	}
	if input.Size != nil {
		value := *input.Size
		if value <= 0 || value > maxBytes {
			return out, &InputError{Message: "invalid size"}
		}
		out.Size = &value
	}
	if input.Digest != nil {
		value := *input.Digest
		if !sha256DigestPattern.MatchString(value) {
			return out, &InputError{Message: "invalid digest"}
		}
		out.Digest = value
	}
	return out, nil
}

func validArtifactName(value string) bool {
	if !utf8.ValidString(value) || strings.TrimSpace(value) == "" || utf8.RuneCountInString(value) > 255 {
		return false
	}
	for _, r := range value {
		if r < 0x20 || r == 0x7f {
			return false
		}
	}
	return true
}

func validArtifactMediaType(value string) bool {
	if value == "" || len(value) > 255 || strings.TrimSpace(value) != value {
		return false
	}
	for i := 0; i < len(value); i++ {
		if value[i] < 0x20 || value[i] > 0x7e {
			return false
		}
	}
	slash := strings.IndexByte(value, '/')
	return slash > 0 && slash < len(value)-1
}

// CreateUploadIntent persists a pending artifact and signs a short-lived PUT
// URL. Metadata is tenant-scoped; no agent binding is required.
func (s *Service) CreateUploadIntent(ctx context.Context, tenantID, createdBy string, input CreateInput) (ArtifactIntent, error) {
	if !s.Available() {
		return ArtifactIntent{}, ErrSigningUnavailable
	}
	validated, err := validateCreateInput(input, s.maxBytes())
	if err != nil {
		return ArtifactIntent{}, err
	}
	now := s.now()
	expiresAt := now.Add(s.urlTTL()).UTC().Truncate(time.Second)
	id := uuid.New()
	artifact := domain.Artifact{
		ID: id, TenantID: tenantID, Name: validated.Name, MediaType: validated.MediaType,
		Size: validated.Size, Digest: validated.Digest, URI: ArtifactURI(tenantID, id),
		State: domain.ArtifactStatePending, StorageKey: StorageKey(tenantID, id),
		CreatedBy: createdBy, CreatedAt: now, UpdatedAt: now,
		UploadExpiresAt: expiresAt,
	}
	if err := ValidateArtifactRef(RefFor(artifact)); err != nil {
		return ArtifactIntent{}, err
	}
	token, err := s.Keys.Sign(TokenOpUpload, tenantID, id, expiresAt)
	if err != nil {
		return ArtifactIntent{}, err
	}
	created, err := s.Store.CreateArtifact(ctx, artifact)
	if err != nil {
		return ArtifactIntent{}, err
	}
	return ArtifactIntent{Artifact: created, URL: "/v1/artifacts/upload/" + token, ExpiresAt: expiresAt}, nil
}

var agentArtifactIDPattern = regexp.MustCompile(`^[A-Za-z0-9_-]{1,64}$`)

// AgentArtifactImportInput is one runtime-published artifact streamed into the
// control-plane blob store during request harvest. Content is read once and
// must match the declared size and digest.
type AgentArtifactImportInput struct {
	TenantID          string
	RequestID         uuid.UUID
	RuntimeArtifactID string
	Name              string
	MediaType         string
	Size              int64
	Digest            string
	Content           io.Reader
}

// ImportAvailable reports whether agent imports have both metadata and blob
// storage. Signing keys are not required for the internal import path.
func (s *Service) ImportAvailable() bool {
	return s != nil && s.Store != nil && s.Blobs != nil
}

func (s *Service) agentArtifactTTL() time.Duration {
	// Zero explicitly disables expiry (agent-artifacts.md §5.3). Production
	// wiring sets the configured default, DefaultAgentArtifactTTL.
	if s == nil {
		return DefaultAgentArtifactTTL
	}
	return s.AgentArtifactTTL
}

// AgentArtifactImported reports whether a request/runtime pair already has an
// import row. Any state counts, so a retry never resurrects a deleted artifact.
func (s *Service) AgentArtifactImported(ctx context.Context, requestID uuid.UUID, runtimeArtifactID string) (bool, error) {
	if s == nil || s.Store == nil {
		return false, ErrStorageUnavailable
	}
	_, imported, err := s.Store.GetAgentArtifact(ctx, requestID, runtimeArtifactID)
	return imported, err
}

// ListRequestArtifacts returns one request's agent imports. Ordering by the
// terminal runtime result is applied by the API presenter, because the
// artifact rows themselves do not carry a publication ordinal.
func (s *Service) ListRequestArtifacts(ctx context.Context, tenantID string, requestID uuid.UUID) ([]domain.Artifact, error) {
	if s == nil || s.Store == nil {
		return nil, ErrStorageUnavailable
	}
	return s.Store.ListRequestArtifacts(ctx, tenantID, requestID)
}

func boundAgentArtifactRef(artifact domain.Artifact) (domain.Artifact, error) {
	if err := ValidateArtifactRef(RefFor(artifact)); err == nil {
		return artifact, nil
	}
	artifact.Name = ""
	if err := ValidateArtifactRef(RefFor(artifact)); err == nil {
		return artifact, nil
	}
	artifact.MediaType = ""
	if err := ValidateArtifactRef(RefFor(artifact)); err != nil {
		return domain.Artifact{}, err
	}
	return artifact, nil
}

// ImportAgentArtifact stages the streamed bytes, verifies the declared size and
// digest, then inserts the uploaded agent row and finalizes the blob in one
// transaction. A retry or concurrent import of the same request/runtime pair
// aborts its staged blob and returns the existing row.
func (s *Service) ImportAgentArtifact(ctx context.Context, input AgentArtifactImportInput) (domain.Artifact, error) {
	if !s.ImportAvailable() {
		return domain.Artifact{}, ErrStorageUnavailable
	}
	if !agentArtifactIDPattern.MatchString(input.RuntimeArtifactID) {
		return domain.Artifact{}, &InputError{Message: "invalid runtime artifact id"}
	}
	if input.Size < 0 || input.Size > s.maxBytes() {
		return domain.Artifact{}, &InputError{Message: "invalid artifact size"}
	}
	if !sha256DigestPattern.MatchString(input.Digest) {
		return domain.Artifact{}, &InputError{Message: "invalid artifact digest"}
	}
	name := input.Name
	if !validArtifactName(name) {
		name = ""
	}
	mediaType := input.MediaType
	if !validArtifactMediaType(mediaType) {
		mediaType = ""
	}
	now := s.now()
	id := uuid.New()
	storageKey := StorageKey(input.TenantID, id)
	var staged StagedBlob
	var err error
	if input.Size == 0 {
		emptyStager, ok := s.Blobs.(EmptyBlobStager)
		if !ok {
			return domain.Artifact{}, ErrStorageUnavailable
		}
		staged, err = emptyStager.StageEmpty(ctx, storageKey, input.Content)
	} else {
		staged, err = s.Blobs.Stage(ctx, storageKey, input.Content, input.Size)
	}
	if err != nil {
		if errors.Is(err, ErrBlobNotEmpty) {
			return domain.Artifact{}, domain.ErrArtifactSizeMismatch
		}
		if errors.Is(err, ErrBlobTooLarge) {
			return domain.Artifact{}, domain.ErrArtifactSizeMismatch
		}
		if errors.Is(err, ErrBlobEmpty) {
			return domain.Artifact{}, domain.ErrArtifactEmpty
		}
		return domain.Artifact{}, err
	}
	defer func() { _ = staged.Abort() }()
	actualDigest := "sha256:" + staged.SHA256()
	if staged.Size() != input.Size {
		return domain.Artifact{}, domain.ErrArtifactSizeMismatch
	}
	if actualDigest != input.Digest {
		return domain.Artifact{}, domain.ErrArtifactDigestMismatch
	}
	var expiresAt *time.Time
	if ttl := s.agentArtifactTTL(); ttl > 0 {
		deadline := now.Add(ttl).UTC()
		expiresAt = &deadline
	}
	artifact := domain.Artifact{
		ID: id, TenantID: input.TenantID, Name: name, MediaType: mediaType,
		Size: &input.Size, Digest: actualDigest, URI: ArtifactURI(input.TenantID, id),
		Source: "agent", State: domain.ArtifactStateUploaded, StorageKey: storageKey,
		RequestID: &input.RequestID, RuntimeArtifactID: input.RuntimeArtifactID,
		ExpiresAt: expiresAt, CreatedBy: "request:" + input.RequestID.String(),
		CreatedAt: now, UpdatedAt: now, UploadExpiresAt: now, UploadedAt: &now,
	}
	artifact, err = boundAgentArtifactRef(artifact)
	if err != nil {
		return domain.Artifact{}, err
	}
	created, err := s.Store.CreateAgentArtifact(ctx, artifact, staged.Commit)
	if err != nil {
		if errors.Is(err, domain.ErrArtifactAlreadyImported) {
			_ = staged.Abort()
			existing, _, getErr := s.Store.GetAgentArtifact(ctx, input.RequestID, input.RuntimeArtifactID)
			if getErr != nil {
				return domain.Artifact{}, getErr
			}
			return existing, nil
		}
		// The blob may have reached its final path before the metadata commit
		// failed. Remove it only when this artifact's row is absent.
		cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		_, cleanupErr := s.Store.CompensateFailedAgentImport(cleanupCtx, input.TenantID, id, storageKey, func() error {
			if deleteErr := s.Blobs.Delete(cleanupCtx, storageKey); deleteErr != nil && !errors.Is(deleteErr, ErrBlobNotFound) {
				return deleteErr
			}
			return nil
		})
		cancel()
		if cleanupErr != nil && s.Logger != nil {
			s.Logger.Warn("agent artifact import compensation failed",
				"artifact_id", id.String(), "error", cleanupErr)
		}
		return domain.Artifact{}, err
	}
	return created, nil
}

// Upload validates the presigned token and streams the body to staged
// storage, verifying size/digest and atomically finalizing the artifact.
func (s *Service) Upload(ctx context.Context, token string, body io.Reader, contentLength int64) (domain.Artifact, error) {
	if !s.Available() {
		return domain.Artifact{}, ErrSigningUnavailable
	}
	now := s.now()
	claims, err := s.Keys.Verify(token, TokenOpUpload, now)
	if err != nil {
		if claims.TenantID != "" {
			return domain.Artifact{}, &OperationError{
				TenantID: claims.TenantID, ArtifactID: claims.Artifact, Err: err,
			}
		}
		return domain.Artifact{}, err
	}
	artifact, err := s.upload(ctx, claims, now, body, contentLength)
	if err != nil {
		return domain.Artifact{}, &OperationError{
			TenantID: claims.TenantID, ArtifactID: claims.Artifact, Err: err,
		}
	}
	return artifact, nil
}

// stateError maps an artifact state to the operation-specific availability
// error. download selects the presigned download/download-intent semantics;
// otherwise upload semantics are returned.
func stateError(state string, download bool) error {
	switch state {
	case domain.ArtifactStatePending:
		if download {
			return domain.ErrArtifactNotUploaded
		}
		return nil
	case domain.ArtifactStateUploaded:
		if download {
			return nil
		}
		return domain.ErrArtifactAlreadyUploaded
	case domain.ArtifactStateExpired:
		return domain.ErrArtifactExpired
	case domain.ArtifactStateDeleting, domain.ArtifactStateDeleted:
		return domain.ErrArtifactNotFound
	default:
		if download {
			return domain.ErrArtifactNotUploaded
		}
		return domain.ErrArtifactNotFound
	}
}

func (s *Service) upload(ctx context.Context, claims TokenClaims, now time.Time, body io.Reader, contentLength int64) (domain.Artifact, error) {
	artifact, err := s.Store.GetArtifact(ctx, claims.TenantID, claims.Artifact)
	if err != nil {
		return domain.Artifact{}, err
	}
	if artifact.TenantID != claims.TenantID || artifact.ID != claims.Artifact {
		return domain.Artifact{}, domain.ErrArtifactNotFound
	}
	if stateErr := stateError(artifact.State, false); stateErr != nil {
		return domain.Artifact{}, stateErr
	}
	if !now.Before(artifact.UploadExpiresAt) {
		if _, expireErr := s.Store.ExpireArtifact(ctx, claims.TenantID, claims.Artifact, now); expireErr != nil {
			return domain.Artifact{}, expireErr
		}
		return domain.Artifact{}, domain.ErrArtifactExpired
	}
	if contentLength > s.maxBytes() {
		return domain.Artifact{}, ErrBlobTooLarge
	}
	if contentLength == 0 {
		return domain.Artifact{}, domain.ErrArtifactEmpty
	}
	if contentLength > 0 && artifact.Size != nil && contentLength != *artifact.Size {
		return domain.Artifact{}, domain.ErrArtifactSizeMismatch
	}
	staged, err := s.Blobs.Stage(ctx, artifact.StorageKey, body, s.maxBytes())
	if err != nil {
		if errors.Is(err, ErrBlobEmpty) {
			return domain.Artifact{}, domain.ErrArtifactEmpty
		}
		return domain.Artifact{}, err
	}
	defer func() { _ = staged.Abort() }()
	actualDigest := "sha256:" + staged.SHA256()
	if artifact.Size != nil && *artifact.Size != staged.Size() {
		return domain.Artifact{}, domain.ErrArtifactSizeMismatch
	}
	if artifact.Digest != "" && artifact.Digest != actualDigest {
		return domain.Artifact{}, domain.ErrArtifactDigestMismatch
	}
	committed := false
	finalize := func() error {
		if err := staged.Commit(); err != nil {
			return err
		}
		committed = true
		return nil
	}
	completed, err := s.Store.CompleteArtifactUpload(ctx, artifact.TenantID, artifact.ID,
		staged.Size(), actualDigest, now, finalize)
	if err != nil {
		if committed {
			// The object reached its final path before the metadata update or
			// transaction commit failed. Compensate in a NEW transaction under
			// FOR UPDATE: delete the blob only if the row is still pending and
			// still owns this storage key. Never delete on read/lock errors and
			// never return a concurrently uploaded row as this upload's success.
			cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
			deleted, cleanupErr := s.Store.CompensateFailedUploadCommit(cleanupCtx, artifact.TenantID, artifact.ID,
				artifact.StorageKey, func() error {
					if deleteErr := s.Blobs.Delete(cleanupCtx, artifact.StorageKey); deleteErr != nil &&
						!errors.Is(deleteErr, ErrBlobNotFound) {
						return deleteErr
					}
					return nil
				})
			cancel()
			if cleanupErr != nil && s.Logger != nil {
				s.Logger.Warn("artifact upload compensation skipped or failed",
					"artifact_id", artifact.ID.String(), "deleted", deleted, "error", cleanupErr)
			}
		}
		return domain.Artifact{}, err
	}
	return completed, nil
}

// getWithExpiry applies lazy, targeted expiry to the requested artifact only.
func (s *Service) getWithExpiry(ctx context.Context, tenantID string, id uuid.UUID, now time.Time) (domain.Artifact, error) {
	artifact, err := s.Store.GetArtifact(ctx, tenantID, id)
	if err != nil {
		return domain.Artifact{}, err
	}
	if artifact.State == domain.ArtifactStatePending && !now.Before(artifact.UploadExpiresAt) {
		expired, expireErr := s.Store.ExpireArtifact(ctx, tenantID, id, now)
		if expireErr != nil {
			return domain.Artifact{}, expireErr
		}
		artifact = expired
	}
	// Agent imports are removed by maintenance, but reads must already answer
	// 410 once their control-plane TTL has passed (agent-artifacts.md §6),
	// including rows the TTL sweeper has already moved to deleting/deleted.
	if agentArtifactExpired(artifact, now) {
		return domain.Artifact{}, domain.ErrArtifactExpired
	}
	return artifact, nil
}

// agentArtifactExpired reports whether an Agent import has passed its
// control-plane TTL. A tenant DELETE that completed before the TTL keeps the
// deleted-row 404 semantics. TTL cleanup, and deletion requested at or after
// the TTL, answer 410 because expiry is already authoritative.
func agentArtifactExpired(artifact domain.Artifact, now time.Time) bool {
	if artifact.Source != domain.ArtifactSourceAgent || artifact.ExpiresAt == nil ||
		now.Before(*artifact.ExpiresAt) {
		return false
	}
	switch artifact.State {
	case domain.ArtifactStateDeleted:
		return artifact.DeletedAt == nil || !artifact.DeletedAt.Before(*artifact.ExpiresAt)
	case domain.ArtifactStateDeleting:
		return !artifact.UpdatedAt.Before(*artifact.ExpiresAt)
	default:
		return true
	}
}

// Get returns tenant-scoped artifact metadata. Deleted/deleting artifacts are
// treated as not found; a pending artifact past its upload deadline is expired
// lazily with a targeted update.
func (s *Service) Get(ctx context.Context, tenantID string, id uuid.UUID) (domain.Artifact, error) {
	if !s.Available() {
		return domain.Artifact{}, ErrSigningUnavailable
	}
	artifact, err := s.getWithExpiry(ctx, tenantID, id, s.now())
	if err != nil {
		return domain.Artifact{}, err
	}
	if artifact.State == domain.ArtifactStateDeleted || artifact.State == domain.ArtifactStateDeleting {
		return domain.Artifact{}, domain.ErrArtifactNotFound
	}
	return artifact, nil
}

func (s *Service) List(ctx context.Context, tenantID string, filter domain.ArtifactFilter, cursorTime *time.Time, cursorID *uuid.UUID, limit int) ([]domain.Artifact, error) {
	if !s.Available() {
		return nil, ErrSigningUnavailable
	}
	artifacts, err := s.Store.ListArtifacts(ctx, tenantID, filter, cursorTime, cursorID, limit)
	if err != nil {
		return nil, err
	}
	now := s.now()
	for i := range artifacts {
		artifact := &artifacts[i]
		if artifact.State != domain.ArtifactStatePending || now.Before(artifact.UploadExpiresAt) {
			continue
		}
		expired, expireErr := s.Store.ExpireArtifact(ctx, tenantID, artifact.ID, now)
		if expireErr != nil {
			if errors.Is(expireErr, domain.ErrArtifactNotFound) {
				artifact.State = domain.ArtifactStateExpired
				artifact.UpdatedAt = now
				continue
			}
			return nil, expireErr
		}
		*artifact = expired
	}
	return artifacts, nil
}

func (s *Service) deleteBlobAndFinalize(ctx context.Context, artifact domain.Artifact, now time.Time) (domain.Artifact, error) {
	if artifact.StorageKey != "" {
		if err := s.Blobs.Delete(ctx, artifact.StorageKey); err != nil && !errors.Is(err, ErrBlobNotFound) {
			return artifact, err
		}
	}
	finalized, err := s.Store.FinalizeArtifactDeleted(ctx, artifact.TenantID, artifact.ID, now)
	if err != nil {
		return artifact, err
	}
	return finalized, nil
}

func (s *Service) Delete(ctx context.Context, tenantID string, id uuid.UUID) (domain.Artifact, bool, error) {
	if !s.Available() {
		return domain.Artifact{}, false, ErrSigningUnavailable
	}
	now := s.now()
	artifact, changed, err := s.Store.MarkArtifactDeleting(ctx, tenantID, id, now)
	if err != nil {
		return domain.Artifact{}, false, err
	}
	if artifact.State == domain.ArtifactStateDeleted {
		return artifact, false, nil
	}
	finalized, cleanupErr := s.deleteBlobAndFinalize(ctx, artifact, now)
	if cleanupErr != nil {
		// The row remains `deleting`, so the object stays tracked for retry/GC.
		return artifact, changed, cleanupErr
	}
	return finalized, changed, nil
}

func (s *Service) DownloadIntent(ctx context.Context, tenantID string, id uuid.UUID) (ArtifactIntent, error) {
	if !s.Available() {
		return ArtifactIntent{}, ErrSigningUnavailable
	}
	now := s.now()
	artifact, err := s.getWithExpiry(ctx, tenantID, id, now)
	if err != nil {
		return ArtifactIntent{}, err
	}
	if stateErr := stateError(artifact.State, true); stateErr != nil {
		return ArtifactIntent{}, stateErr
	}
	expiresAt := now.Add(s.urlTTL()).UTC().Truncate(time.Second)
	token, err := s.Keys.Sign(TokenOpDownload, tenantID, id, expiresAt)
	if err != nil {
		return ArtifactIntent{}, err
	}
	return ArtifactIntent{
		Artifact: artifact, URL: "/v1/artifacts/download/" + token, ExpiresAt: expiresAt,
	}, nil
}

func (s *Service) OpenDownload(ctx context.Context, token string) (domain.Artifact, io.ReadCloser, int64, error) {
	if !s.Available() {
		return domain.Artifact{}, nil, 0, ErrSigningUnavailable
	}
	now := s.now()
	claims, err := s.Keys.Verify(token, TokenOpDownload, now)
	if err != nil {
		if claims.TenantID != "" {
			return domain.Artifact{}, nil, 0, &OperationError{
				TenantID: claims.TenantID, ArtifactID: claims.Artifact, Err: err,
			}
		}
		return domain.Artifact{}, nil, 0, err
	}
	artifact, reader, size, err := s.openDownload(ctx, claims, now)
	if err != nil {
		return domain.Artifact{}, nil, 0, &OperationError{
			TenantID: claims.TenantID, ArtifactID: claims.Artifact, Err: err,
		}
	}
	return artifact, reader, size, nil
}

func (s *Service) openDownload(ctx context.Context, claims TokenClaims, now time.Time) (domain.Artifact, io.ReadCloser, int64, error) {
	artifact, err := s.getWithExpiry(ctx, claims.TenantID, claims.Artifact, now)
	if err != nil {
		return domain.Artifact{}, nil, 0, err
	}
	if artifact.TenantID != claims.TenantID || artifact.ID != claims.Artifact {
		return domain.Artifact{}, nil, 0, domain.ErrArtifactNotFound
	}
	if stateErr := stateError(artifact.State, true); stateErr != nil {
		return domain.Artifact{}, nil, 0, stateErr
	}
	reader, size, err := s.Blobs.Open(ctx, artifact.StorageKey)
	if err != nil {
		if errors.Is(err, ErrBlobNotFound) {
			return domain.Artifact{}, nil, 0, ErrStorageUnavailable
		}
		return domain.Artifact{}, nil, 0, err
	}
	if artifact.Size != nil && size != *artifact.Size {
		_ = reader.Close()
		return domain.Artifact{}, nil, 0, ErrStorageUnavailable
	}
	return artifact, reader, size, nil
}

func (s *Service) cleanupStaleTemps(ctx context.Context, now time.Time) error {
	cleaner, ok := s.Blobs.(StaleTempCleaner)
	if !ok {
		return nil
	}
	_, err := cleaner.CleanupStaleTemps(ctx, s.tempMaxAge(), now)
	if err != nil {
		return fmt.Errorf("cleanup stale artifact temp files: %w", err)
	}
	return nil
}

func (s *Service) SweepExpired(ctx context.Context, limit int) (int, error) {
	affected, err := s.Store.ExpirePendingArtifacts(ctx, s.now(), limit)
	if err != nil {
		return 0, fmt.Errorf("sweep expired artifacts: %w", err)
	}
	return affected, nil
}

// SweepExpiredAgentArtifacts moves due agent imports to deleting and removes
// their bytes through the existing delete/finalize path. A failed object
// delete leaves the row deleting so ReconcileDeleting retries it.
func (s *Service) SweepExpiredAgentArtifacts(ctx context.Context, limit int) (int, error) {
	if s == nil || s.Store == nil || s.Blobs == nil {
		return 0, nil
	}
	items, err := s.Store.MarkDueAgentArtifactsDeleting(ctx, s.now(), limit)
	if err != nil {
		return 0, fmt.Errorf("sweep expired agent artifacts: %w", err)
	}
	now := s.now()
	deleted := 0
	var errs []error
	for _, artifact := range items {
		if _, err := s.deleteBlobAndFinalize(ctx, artifact, now); err != nil {
			errs = append(errs, fmt.Errorf("delete expired agent artifact %s: %w", artifact.ID, err))
			continue
		}
		deleted++
	}
	return deleted, errors.Join(errs...)
}

func (s *Service) ReconcileDeleting(ctx context.Context, limit int) error {
	items, err := s.Store.ListDeletingArtifacts(ctx, limit)
	if err != nil {
		return fmt.Errorf("list deleting artifacts: %w", err)
	}
	now := s.now()
	var errs []error
	for _, artifact := range items {
		if _, err := s.deleteBlobAndFinalize(ctx, artifact, now); err != nil {
			errs = append(errs, fmt.Errorf("reconcile deleting artifact %s: %w", artifact.ID, err))
		}
	}
	return errors.Join(errs...)
}

// Maintain performs one bounded maintenance pass: stale temp cleanup,
// pending-expiry sweep and deleting-artifact reconciliation.
func (s *Service) Maintain(ctx context.Context) error {
	if s == nil || s.Store == nil || s.Blobs == nil {
		return nil
	}
	now := s.now()
	var errs []error
	if err := s.cleanupStaleTemps(ctx, now); err != nil {
		errs = append(errs, err)
	}
	if _, err := s.SweepExpired(ctx, s.maintenanceBatch()); err != nil {
		errs = append(errs, err)
	}
	if _, err := s.SweepExpiredAgentArtifacts(ctx, s.maintenanceBatch()); err != nil {
		errs = append(errs, err)
	}
	if err := s.ReconcileDeleting(ctx, s.maintenanceBatch()); err != nil {
		errs = append(errs, err)
	}
	return errors.Join(errs...)
}

// RunMaintenance runs Maintain immediately and then on the configured interval
// until ctx is cancelled. Errors are logged and retried on the next tick.
func (s *Service) RunMaintenance(ctx context.Context, interval time.Duration) {
	if interval <= 0 {
		interval = DefaultMaintenanceInterval
	}
	logger := s.Logger
	if logger == nil {
		logger = slog.Default()
	}
	runOnce := func() {
		if err := s.Maintain(ctx); err != nil && ctx.Err() == nil {
			logger.Warn("artifact maintenance failed", "error", err)
		}
	}
	runOnce()
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			runOnce()
		}
	}
}
