package artifacts

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net/url"
	"regexp"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/google/uuid"
)

const (
	DefaultMaxBytes     int64 = 64 << 20
	DefaultURLTTL             = 15 * time.Minute
	MaxArtifactRefBytes       = 2048
)

var sha256DigestPattern = regexp.MustCompile(`^sha256:[0-9a-f]{64}$`)

// Store is the persistence surface required by the artifact service. The
// control-plane store implements it.
type Store interface {
	CreateArtifact(context.Context, domain.Artifact) (domain.Artifact, error)
	GetArtifact(context.Context, string, uuid.UUID) (domain.Artifact, error)
	ListArtifacts(context.Context, string, *time.Time, *uuid.UUID, int) ([]domain.Artifact, error)
	ExpirePendingArtifacts(context.Context, string) error
	CompleteArtifactUpload(context.Context, string, uuid.UUID, int64, string, func() error) (domain.Artifact, error)
	MarkArtifactDeleted(context.Context, string, uuid.UUID) (domain.Artifact, bool, error)
}

// Service coordinates artifact metadata, presigned tokens and blob storage.
type Service struct {
	Store    Store
	Blobs    BlobStore
	Keys     *KeyRing
	MaxBytes int64
	URLTTL   time.Duration
	Now      func() time.Time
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

type UploadIntent struct {
	Artifact  domain.Artifact
	URL       string
	ExpiresAt time.Time
}

type DownloadIntent struct {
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

// ArtifactRef is the Runtime Protocol v2 §7.2 reference shape returned by the
// artifact metadata API so clients can pass it in `artifacts[]`.
type ArtifactRef struct {
	URI       string `json:"uri"`
	MediaType string `json:"mediaType,omitempty"`
	Name      string `json:"name,omitempty"`
	Size      *int64 `json:"size,omitempty"`
	Digest    string `json:"digest,omitempty"`
}

func RefFor(artifact domain.Artifact) ArtifactRef {
	return ArtifactRef{
		URI: artifact.URI, MediaType: artifact.MediaType, Name: artifact.Name,
		Size: artifact.Size, Digest: artifact.Digest,
	}
}

func StorageKey(tenantID string, id uuid.UUID) string {
	sum := sha256.Sum256([]byte(tenantID))
	return hex.EncodeToString(sum[:]) + "/" + id.String()
}

func validateCreateInput(input CreateInput, maxBytes int64) (name, mediaType, digest string, size *int64, err error) {
	if input.Name != nil {
		value := *input.Name
		if !utf8.ValidString(value) || strings.TrimSpace(value) == "" || utf8.RuneCountInString(value) > 255 {
			return "", "", "", nil, &InputError{Message: "invalid name"}
		}
		for _, r := range value {
			if r < 0x20 || r == 0x7f {
				return "", "", "", nil, &InputError{Message: "invalid name"}
			}
		}
		name = value
	}
	if input.MediaType != nil {
		value := *input.MediaType
		if value == "" || len(value) > 255 || strings.TrimSpace(value) != value {
			return "", "", "", nil, &InputError{Message: "invalid mediaType"}
		}
		for i := 0; i < len(value); i++ {
			if value[i] < 0x20 || value[i] > 0x7e {
				return "", "", "", nil, &InputError{Message: "invalid mediaType"}
			}
		}
		slash := strings.IndexByte(value, '/')
		if slash <= 0 || slash == len(value)-1 {
			return "", "", "", nil, &InputError{Message: "invalid mediaType"}
		}
		mediaType = value
	}
	if input.Size != nil {
		value := *input.Size
		if value <= 0 || value > maxBytes {
			return "", "", "", nil, &InputError{Message: "invalid size"}
		}
		size = &value
	}
	if input.Digest != nil {
		value := *input.Digest
		if !sha256DigestPattern.MatchString(value) {
			return "", "", "", nil, &InputError{Message: "invalid digest"}
		}
		digest = value
	}
	return name, mediaType, digest, size, nil
}

// CreateUploadIntent persists a pending artifact and signs a short-lived PUT
// URL. Metadata is tenant-scoped; no agent binding is required.
func (s *Service) CreateUploadIntent(ctx context.Context, tenantID, createdBy string, input CreateInput) (UploadIntent, error) {
	if !s.Available() {
		return UploadIntent{}, ErrSigningUnavailable
	}
	name, mediaType, digest, size, err := validateCreateInput(input, s.maxBytes())
	if err != nil {
		return UploadIntent{}, err
	}
	now := s.now()
	expiresAt := now.Add(s.urlTTL()).UTC().Truncate(time.Second)
	id := uuid.New()
	artifact := domain.Artifact{
		ID: id, TenantID: tenantID, Name: name, MediaType: mediaType,
		Size: size, Digest: digest, URI: ArtifactURI(tenantID, id),
		State: domain.ArtifactStatePending, StorageKey: StorageKey(tenantID, id),
		CreatedBy: createdBy, CreatedAt: now, UpdatedAt: now,
		UploadExpiresAt: expiresAt,
	}
	refBytes, marshalErr := json.Marshal(RefFor(artifact))
	if marshalErr != nil || len(refBytes) > MaxArtifactRefBytes {
		return UploadIntent{}, &InputError{Message: "artifact reference exceeds 2 KiB"}
	}
	token, err := s.Keys.Sign(TokenOpUpload, tenantID, id, expiresAt)
	if err != nil {
		return UploadIntent{}, err
	}
	created, err := s.Store.CreateArtifact(ctx, artifact)
	if err != nil {
		return UploadIntent{}, err
	}
	return UploadIntent{Artifact: created, URL: "/v1/artifacts/upload/" + token, ExpiresAt: expiresAt}, nil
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
		return domain.Artifact{}, err
	}
	artifact, err := s.Store.GetArtifact(ctx, claims.TenantID, claims.Artifact)
	if err != nil {
		return domain.Artifact{}, err
	}
	if artifact.TenantID != claims.TenantID || artifact.ID != claims.Artifact {
		return domain.Artifact{}, domain.ErrArtifactNotFound
	}
	switch artifact.State {
	case domain.ArtifactStateDeleted:
		return domain.Artifact{}, domain.ErrArtifactNotFound
	case domain.ArtifactStateUploaded:
		return domain.Artifact{}, domain.ErrArtifactAlreadyUploaded
	case domain.ArtifactStateExpired:
		return domain.Artifact{}, domain.ErrArtifactExpired
	case domain.ArtifactStatePending:
		if !now.Before(artifact.UploadExpiresAt) {
			_ = s.Store.ExpirePendingArtifacts(ctx, claims.TenantID)
			return domain.Artifact{}, domain.ErrArtifactExpired
		}
	default:
		return domain.Artifact{}, domain.ErrArtifactNotFound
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
	completed, err := s.Store.CompleteArtifactUpload(ctx, artifact.TenantID, artifact.ID, staged.Size(), actualDigest, staged.Commit)
	if err != nil {
		return domain.Artifact{}, err
	}
	return completed, nil
}

// Get returns tenant-scoped artifact metadata. Deleted artifacts are treated
// as not found; pending artifacts past their upload deadline are expired.
func (s *Service) Get(ctx context.Context, tenantID string, id uuid.UUID) (domain.Artifact, error) {
	if !s.Available() {
		return domain.Artifact{}, ErrSigningUnavailable
	}
	if err := s.Store.ExpirePendingArtifacts(ctx, tenantID); err != nil {
		return domain.Artifact{}, err
	}
	artifact, err := s.Store.GetArtifact(ctx, tenantID, id)
	if err != nil {
		return domain.Artifact{}, err
	}
	if artifact.State == domain.ArtifactStateDeleted {
		return domain.Artifact{}, domain.ErrArtifactNotFound
	}
	return artifact, nil
}

func (s *Service) List(ctx context.Context, tenantID string, cursorTime *time.Time, cursorID *uuid.UUID, limit int) ([]domain.Artifact, error) {
	if !s.Available() {
		return nil, ErrSigningUnavailable
	}
	if err := s.Store.ExpirePendingArtifacts(ctx, tenantID); err != nil {
		return nil, err
	}
	return s.Store.ListArtifacts(ctx, tenantID, cursorTime, cursorID, limit)
}

func (s *Service) Delete(ctx context.Context, tenantID string, id uuid.UUID) (domain.Artifact, bool, error) {
	if !s.Available() {
		return domain.Artifact{}, false, ErrSigningUnavailable
	}
	artifact, changed, err := s.Store.MarkArtifactDeleted(ctx, tenantID, id)
	if err != nil {
		return domain.Artifact{}, false, err
	}
	var cleanupErr error
	if artifact.StorageKey != "" {
		if deleteErr := s.Blobs.Delete(ctx, artifact.StorageKey); deleteErr != nil && !errors.Is(deleteErr, ErrBlobNotFound) {
			cleanupErr = deleteErr
		}
	}
	return artifact, changed, cleanupErr
}

func (s *Service) DownloadIntent(ctx context.Context, tenantID string, id uuid.UUID) (DownloadIntent, error) {
	if !s.Available() {
		return DownloadIntent{}, ErrSigningUnavailable
	}
	if err := s.Store.ExpirePendingArtifacts(ctx, tenantID); err != nil {
		return DownloadIntent{}, err
	}
	artifact, err := s.Store.GetArtifact(ctx, tenantID, id)
	if err != nil {
		return DownloadIntent{}, err
	}
	switch artifact.State {
	case domain.ArtifactStateDeleted:
		return DownloadIntent{}, domain.ErrArtifactNotFound
	case domain.ArtifactStateExpired:
		return DownloadIntent{}, domain.ErrArtifactExpired
	case domain.ArtifactStatePending:
		return DownloadIntent{}, domain.ErrArtifactNotUploaded
	case domain.ArtifactStateUploaded:
	default:
		return DownloadIntent{}, domain.ErrArtifactNotUploaded
	}
	expiresAt := s.now().Add(s.urlTTL()).UTC().Truncate(time.Second)
	token, err := s.Keys.Sign(TokenOpDownload, tenantID, id, expiresAt)
	if err != nil {
		return DownloadIntent{}, err
	}
	return DownloadIntent{
		Artifact: artifact, URL: "/v1/artifacts/download/" + token, ExpiresAt: expiresAt,
	}, nil
}

func (s *Service) OpenDownload(ctx context.Context, token string) (domain.Artifact, io.ReadCloser, int64, error) {
	if !s.Available() {
		return domain.Artifact{}, nil, 0, ErrSigningUnavailable
	}
	claims, err := s.Keys.Verify(token, TokenOpDownload, s.now())
	if err != nil {
		return domain.Artifact{}, nil, 0, err
	}
	artifact, err := s.Store.GetArtifact(ctx, claims.TenantID, claims.Artifact)
	if err != nil {
		return domain.Artifact{}, nil, 0, err
	}
	if artifact.TenantID != claims.TenantID || artifact.ID != claims.Artifact {
		return domain.Artifact{}, nil, 0, domain.ErrArtifactNotFound
	}
	switch artifact.State {
	case domain.ArtifactStateDeleted:
		return domain.Artifact{}, nil, 0, domain.ErrArtifactNotFound
	case domain.ArtifactStateExpired:
		return domain.Artifact{}, nil, 0, domain.ErrArtifactExpired
	case domain.ArtifactStateUploaded:
	default:
		return domain.Artifact{}, nil, 0, domain.ErrArtifactNotUploaded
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
