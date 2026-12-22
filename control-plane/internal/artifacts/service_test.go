package artifacts

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/google/uuid"
)

type fakeArtifactStore struct {
	items map[uuid.UUID]domain.Artifact
	order []uuid.UUID
	now   func() time.Time
}

func newFakeArtifactStore(now func() time.Time) *fakeArtifactStore {
	return &fakeArtifactStore{items: make(map[uuid.UUID]domain.Artifact), now: now}
}

func (s *fakeArtifactStore) CreateArtifact(_ context.Context, artifact domain.Artifact) (domain.Artifact, error) {
	s.items[artifact.ID] = artifact
	s.order = append(s.order, artifact.ID)
	return artifact, nil
}

func (s *fakeArtifactStore) GetArtifact(_ context.Context, tenantID string, id uuid.UUID) (domain.Artifact, error) {
	artifact, ok := s.items[id]
	if !ok || artifact.TenantID != tenantID {
		return domain.Artifact{}, domain.ErrArtifactNotFound
	}
	return artifact, nil
}

func (s *fakeArtifactStore) ListArtifacts(_ context.Context, tenantID string, cursorTime *time.Time, cursorID *uuid.UUID, limit int) ([]domain.Artifact, error) {
	var result []domain.Artifact
	for _, id := range s.order {
		artifact := s.items[id]
		if artifact.TenantID != tenantID || artifact.State == domain.ArtifactStateDeleted {
			continue
		}
		if cursorTime != nil && cursorID != nil {
			if artifact.CreatedAt.After(*cursorTime) || (artifact.CreatedAt.Equal(*cursorTime) && artifact.ID.String() >= cursorID.String()) {
				continue
			}
		}
		result = append(result, artifact)
		if len(result) >= limit {
			break
		}
	}
	return result, nil
}

func (s *fakeArtifactStore) ExpirePendingArtifacts(_ context.Context, tenantID string) error {
	now := s.now()
	for id, artifact := range s.items {
		if artifact.TenantID == tenantID && artifact.State == domain.ArtifactStatePending && !now.Before(artifact.UploadExpiresAt) {
			artifact.State = domain.ArtifactStateExpired
			artifact.UpdatedAt = now
			s.items[id] = artifact
		}
	}
	return nil
}

func (s *fakeArtifactStore) CompleteArtifactUpload(_ context.Context, tenantID string, id uuid.UUID,
	actualSize int64, actualDigest string, finalize func() error) (domain.Artifact, error) {
	artifact, ok := s.items[id]
	if !ok || artifact.TenantID != tenantID {
		return domain.Artifact{}, domain.ErrArtifactNotFound
	}
	switch artifact.State {
	case domain.ArtifactStateUploaded:
		return domain.Artifact{}, domain.ErrArtifactAlreadyUploaded
	case domain.ArtifactStateExpired:
		return domain.Artifact{}, domain.ErrArtifactExpired
	case domain.ArtifactStatePending:
	default:
		return domain.Artifact{}, domain.ErrArtifactNotFound
	}
	if !s.now().Before(artifact.UploadExpiresAt) {
		artifact.State = domain.ArtifactStateExpired
		s.items[id] = artifact
		return domain.Artifact{}, domain.ErrArtifactExpired
	}
	if artifact.Size != nil && *artifact.Size != actualSize {
		return domain.Artifact{}, domain.ErrArtifactSizeMismatch
	}
	if artifact.Digest != "" && artifact.Digest != actualDigest {
		return domain.Artifact{}, domain.ErrArtifactDigestMismatch
	}
	if err := finalize(); err != nil {
		return domain.Artifact{}, err
	}
	now := s.now()
	size := actualSize
	artifact.State = domain.ArtifactStateUploaded
	artifact.Size = &size
	artifact.Digest = actualDigest
	artifact.UploadedAt = &now
	artifact.UpdatedAt = now
	s.items[id] = artifact
	return artifact, nil
}

func (s *fakeArtifactStore) MarkArtifactDeleted(_ context.Context, tenantID string, id uuid.UUID) (domain.Artifact, bool, error) {
	artifact, ok := s.items[id]
	if !ok || artifact.TenantID != tenantID {
		return domain.Artifact{}, false, domain.ErrArtifactNotFound
	}
	if artifact.State == domain.ArtifactStateDeleted {
		return artifact, false, nil
	}
	now := s.now()
	artifact.State = domain.ArtifactStateDeleted
	artifact.DeletedAt = &now
	artifact.UpdatedAt = now
	s.items[id] = artifact
	return artifact, true, nil
}

func newTestService(t *testing.T, now func() time.Time) (*Service, *fakeArtifactStore, *MemoryBlobStore) {
	t.Helper()
	ring, err := ParseKeyRing(testKey(3), "", 1)
	if err != nil {
		t.Fatal(err)
	}
	if now == nil {
		now = func() time.Time { return time.Date(2026, 12, 22, 12, 0, 0, 0, time.UTC) }
	}
	store := newFakeArtifactStore(now)
	blobs := NewMemoryBlobStore()
	return &Service{
		Store: store, Blobs: blobs, Keys: ring,
		MaxBytes: 1024, URLTTL: 15 * time.Minute, Now: now,
	}, store, blobs
}

func TestCreateUploadIntentValidationAndReference(t *testing.T) {
	service, _, _ := newTestService(t, nil)
	ctx := context.Background()
	name := "report.pdf"
	mediaType := "application/pdf"
	size := int64(10)
	digest := "sha256:" + strings.Repeat("a", 64)
	intent, err := service.CreateUploadIntent(ctx, "tenant/a b", "key:test", CreateInput{
		Name: &name, MediaType: &mediaType, Size: &size, Digest: &digest,
	})
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(intent.Artifact.URI, "vela-artifact://artifacts/") ||
		strings.Contains(intent.Artifact.URI, intent.URL) {
		t.Fatalf("unexpected artifact URI %q", intent.Artifact.URI)
	}
	if intent.Artifact.State != domain.ArtifactStatePending || intent.Artifact.Size == nil || *intent.Artifact.Size != 10 {
		t.Fatalf("artifact = %+v", intent.Artifact)
	}
	if !strings.HasPrefix(intent.URL, "/v1/artifacts/upload/") || intent.ExpiresAt.IsZero() {
		t.Fatalf("upload intent = %+v", intent)
	}
	ref := RefFor(intent.Artifact)
	raw, err := json.Marshal(ref)
	if err != nil || len(raw) > MaxArtifactRefBytes {
		t.Fatalf("ref bytes=%d err=%v", len(raw), err)
	}

	badCases := []CreateInput{
		{Name: stringPtr("")},
		{Name: stringPtr(strings.Repeat("a", 256))},
		{MediaType: stringPtr("no-slash")},
		{MediaType: stringPtr("text/plain\r\nX: y")},
		{Size: int64Ptr(0)},
		{Size: int64Ptr(1025)},
		{Digest: stringPtr("md5:abc")},
		{Digest: stringPtr("sha256:ABC")},
	}
	for _, input := range badCases {
		var inputErr *InputError
		if _, err := service.CreateUploadIntent(ctx, "tenant", "key:test", input); !errors.As(err, &inputErr) {
			t.Fatalf("input %+v error = %v, want InputError", input, err)
		}
	}
}

func TestUploadDownloadLifecycleAndValidation(t *testing.T) {
	service, store, _ := newTestService(t, nil)
	ctx := context.Background()
	payload := []byte("hello artifact")
	digest := "sha256:" + sha256String(payload)
	size := int64(len(payload))
	intent, err := service.CreateUploadIntent(ctx, "tenant-a", "key:test", CreateInput{
		Name: stringPtr("hello.txt"), MediaType: stringPtr("text/plain"),
		Size: &size, Digest: &digest,
	})
	if err != nil {
		t.Fatal(err)
	}
	token := strings.TrimPrefix(intent.URL, "/v1/artifacts/upload/")

	// Wrong method token (download op) and tampered tokens are rejected.
	downloadToken, err := service.Keys.Sign(TokenOpDownload, "tenant-a", intent.Artifact.ID, intent.ExpiresAt)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := service.Upload(ctx, downloadToken, bytes.NewReader(payload), size); !errors.Is(err, ErrInvalidToken) {
		t.Fatalf("wrong op error = %v", err)
	}
	if _, err := service.Upload(ctx, token+"x", bytes.NewReader(payload), size); !errors.Is(err, ErrInvalidToken) {
		t.Fatalf("tampered token error = %v", err)
	}
	// Size/digest mismatch and empty/oversize rejections leave the artifact pending.
	if _, err := service.Upload(ctx, token, bytes.NewReader(payload), size+1); !errors.Is(err, domain.ErrArtifactSizeMismatch) {
		t.Fatalf("size mismatch error = %v", err)
	}
	if _, err := service.Upload(ctx, token, bytes.NewReader(nil), 0); !errors.Is(err, domain.ErrArtifactEmpty) {
		t.Fatalf("empty error = %v", err)
	}
	if _, err := service.Upload(ctx, token, bytes.NewReader(make([]byte, 2048)), 2048); !errors.Is(err, ErrBlobTooLarge) {
		t.Fatalf("oversize error = %v", err)
	}
	if got := store.items[intent.Artifact.ID].State; got != domain.ArtifactStatePending {
		t.Fatalf("state after failed uploads = %s", got)
	}

	completed, err := service.Upload(ctx, token, bytes.NewReader(payload), size)
	if err != nil {
		t.Fatal(err)
	}
	if completed.State != domain.ArtifactStateUploaded || completed.Digest != digest ||
		completed.Size == nil || *completed.Size != size || completed.UploadedAt == nil {
		t.Fatalf("completed = %+v", completed)
	}
	// One-shot: token replay is a conflict.
	if _, err := service.Upload(ctx, token, bytes.NewReader(payload), size); !errors.Is(err, domain.ErrArtifactAlreadyUploaded) {
		t.Fatalf("replay error = %v", err)
	}

	download, err := service.DownloadIntent(ctx, "tenant-a", completed.ID)
	if err != nil {
		t.Fatal(err)
	}
	downloadToken = strings.TrimPrefix(download.URL, "/v1/artifacts/download/")
	if _, err := service.Upload(ctx, downloadToken, bytes.NewReader(payload), size); !errors.Is(err, ErrInvalidToken) {
		t.Fatalf("download token used for upload error = %v", err)
	}
	artifact, reader, gotSize, err := service.OpenDownload(ctx, downloadToken)
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(reader)
	_ = reader.Close()
	if artifact.ID != completed.ID || gotSize != size || !bytes.Equal(body, payload) {
		t.Fatalf("download artifact=%+v size=%d body=%q", artifact, gotSize, body)
	}
	// Cross-tenant metadata and download intent are not found.
	if _, err := service.Get(ctx, "tenant-b", completed.ID); !errors.Is(err, domain.ErrArtifactNotFound) {
		t.Fatalf("cross-tenant get error = %v", err)
	}
	if _, err := service.DownloadIntent(ctx, "tenant-b", completed.ID); !errors.Is(err, domain.ErrArtifactNotFound) {
		t.Fatalf("cross-tenant download intent error = %v", err)
	}

	// Delete is idempotent and removes the object.
	deleted, changed, err := service.Delete(ctx, "tenant-a", completed.ID)
	if err != nil || !changed || deleted.State != domain.ArtifactStateDeleted {
		t.Fatalf("delete changed=%v artifact=%+v err=%v", changed, deleted, err)
	}
	if _, err := service.Get(ctx, "tenant-a", completed.ID); !errors.Is(err, domain.ErrArtifactNotFound) {
		t.Fatalf("get deleted error = %v", err)
	}
	if _, changed, err := service.Delete(ctx, "tenant-a", completed.ID); err != nil || changed {
		t.Fatalf("idempotent delete changed=%v err=%v", changed, err)
	}
	if _, _, _, err := service.OpenDownload(ctx, downloadToken); !errors.Is(err, domain.ErrArtifactNotFound) {
		t.Fatalf("download after delete error = %v", err)
	}
}

func TestUploadDigestMismatchAndExpiry(t *testing.T) {
	now := time.Date(2026, 12, 22, 12, 0, 0, 0, time.UTC)
	service, _, _ := newTestService(t, func() time.Time { return now })
	ctx := context.Background()
	declared := "sha256:" + strings.Repeat("0", 64)
	intent, err := service.CreateUploadIntent(ctx, "tenant-a", "key:test", CreateInput{
		Digest: &declared,
	})
	if err != nil {
		t.Fatal(err)
	}
	token := strings.TrimPrefix(intent.URL, "/v1/artifacts/upload/")
	if _, err := service.Upload(ctx, token, strings.NewReader("payload"), 7); !errors.Is(err, domain.ErrArtifactDigestMismatch) {
		t.Fatalf("digest mismatch error = %v", err)
	}
	now = now.Add(16 * time.Minute)
	if _, err := service.Upload(ctx, token, strings.NewReader("payload"), 7); !errors.Is(err, ErrTokenExpired) {
		t.Fatalf("expired token error = %v", err)
	}
	if _, err := service.Get(ctx, "tenant-a", intent.Artifact.ID); err != nil {
		t.Fatal(err)
	}
	// Pending metadata should now be expired.
	artifact, err := service.Get(ctx, "tenant-a", intent.Artifact.ID)
	if err != nil || artifact.State != domain.ArtifactStateExpired {
		t.Fatalf("expired artifact = %+v err=%v", artifact, err)
	}
	if _, err := service.DownloadIntent(ctx, "tenant-a", intent.Artifact.ID); !errors.Is(err, domain.ErrArtifactExpired) {
		t.Fatalf("download intent expired error = %v", err)
	}
}

func stringPtr(value string) *string { return &value }
func int64Ptr(value int64) *int64    { return &value }

func sha256String(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}
