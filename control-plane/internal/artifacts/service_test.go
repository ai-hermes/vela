package artifacts

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/google/uuid"
)

type fakeArtifactStore struct {
	items                map[uuid.UUID]domain.Artifact
	order                []uuid.UUID
	expireArtifactCalls  int
	expireSweepCalls     int
	lastExpireArtifactAt time.Time
	lastSweepAt          time.Time
	failAfterFinalize    error
	failAfterUpdate      error
	failCompensateLock   error
	now                  func() time.Time
}

func newFakeArtifactStore() *fakeArtifactStore {
	return &fakeArtifactStore{
		items: make(map[uuid.UUID]domain.Artifact),
		now:   func() time.Time { return time.Now() },
	}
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

func (s *fakeArtifactStore) ListArtifacts(_ context.Context, tenantID string, filter domain.ArtifactFilter, cursorTime *time.Time, cursorID *uuid.UUID, limit int) ([]domain.Artifact, error) {
	var result []domain.Artifact
	for i := len(s.order) - 1; i >= 0; i-- {
		artifact := s.items[s.order[i]]
		if artifact.TenantID != tenantID || artifact.State == domain.ArtifactStateDeleted || artifact.State == domain.ArtifactStateDeleting {
			continue
		}
		if artifact.Source == domain.ArtifactSourceAgent && artifact.ExpiresAt != nil &&
			!s.now().Before(*artifact.ExpiresAt) {
			continue
		}
		if filter.Source != "" && artifact.Source != filter.Source {
			continue
		}
		if filter.RequestID != nil && (artifact.RequestID == nil || *artifact.RequestID != *filter.RequestID) {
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

func (s *fakeArtifactStore) ExpireArtifact(_ context.Context, tenantID string, id uuid.UUID, now time.Time) (domain.Artifact, error) {
	s.expireArtifactCalls++
	s.lastExpireArtifactAt = now
	artifact, ok := s.items[id]
	if !ok || artifact.TenantID != tenantID {
		return domain.Artifact{}, domain.ErrArtifactNotFound
	}
	if artifact.State == domain.ArtifactStatePending && !now.Before(artifact.UploadExpiresAt) {
		artifact.State = domain.ArtifactStateExpired
		artifact.UpdatedAt = now
		s.items[id] = artifact
	}
	return artifact, nil
}

func (s *fakeArtifactStore) ExpirePendingArtifacts(_ context.Context, now time.Time, limit int) (int, error) {
	s.expireSweepCalls++
	s.lastSweepAt = now
	if limit <= 0 {
		return 0, nil
	}
	changed := 0
	for _, id := range s.order {
		artifact := s.items[id]
		if artifact.State != domain.ArtifactStatePending || now.Before(artifact.UploadExpiresAt) {
			continue
		}
		artifact.State = domain.ArtifactStateExpired
		artifact.UpdatedAt = now
		s.items[id] = artifact
		changed++
		if changed >= limit {
			break
		}
	}
	return changed, nil
}

func (s *fakeArtifactStore) MarkDueAgentArtifactsDeleting(_ context.Context, now time.Time, limit int) ([]domain.Artifact, error) {
	var due []domain.Artifact
	for id, artifact := range s.items {
		if artifact.Source != "agent" || artifact.State != domain.ArtifactStateUploaded ||
			artifact.ExpiresAt == nil || now.Before(*artifact.ExpiresAt) {
			continue
		}
		artifact.State = domain.ArtifactStateDeleting
		artifact.UpdatedAt = now
		s.items[id] = artifact
		due = append(due, artifact)
		if limit > 0 && len(due) >= limit {
			break
		}
	}
	return due, nil
}

func (s *fakeArtifactStore) GetAgentArtifact(_ context.Context, requestID uuid.UUID, runtimeID string) (domain.Artifact, bool, error) {
	for _, artifact := range s.items {
		if artifact.Source == "agent" && artifact.RequestID != nil &&
			*artifact.RequestID == requestID && artifact.RuntimeArtifactID == runtimeID {
			return artifact, true, nil
		}
	}
	return domain.Artifact{}, false, nil
}

func (s *fakeArtifactStore) ListRequestArtifacts(_ context.Context, tenantID string, requestID uuid.UUID) ([]domain.Artifact, error) {
	var result []domain.Artifact
	for _, id := range s.order {
		artifact := s.items[id]
		if artifact.TenantID == tenantID && artifact.Source == domain.ArtifactSourceAgent &&
			artifact.RequestID != nil && *artifact.RequestID == requestID &&
			artifact.State != domain.ArtifactStateDeleting && artifact.State != domain.ArtifactStateDeleted &&
			(artifact.ExpiresAt == nil || s.now().Before(*artifact.ExpiresAt)) {
			result = append(result, artifact)
		}
	}
	return result, nil
}

func (s *fakeArtifactStore) CreateAgentArtifact(_ context.Context, artifact domain.Artifact, finalize func() error) (domain.Artifact, error) {
	for _, existing := range s.items {
		if existing.Source == "agent" && existing.RequestID != nil && artifact.RequestID != nil &&
			*existing.RequestID == *artifact.RequestID && existing.RuntimeArtifactID == artifact.RuntimeArtifactID {
			return domain.Artifact{}, domain.ErrArtifactAlreadyImported
		}
	}
	if finalize != nil {
		if err := finalize(); err != nil {
			return domain.Artifact{}, err
		}
	}
	if s.failAfterFinalize != nil {
		err := s.failAfterFinalize
		s.failAfterFinalize = nil
		return domain.Artifact{}, err
	}
	s.items[artifact.ID] = artifact
	s.order = append(s.order, artifact.ID)
	if s.failAfterUpdate != nil {
		err := s.failAfterUpdate
		s.failAfterUpdate = nil
		return domain.Artifact{}, err
	}
	return artifact, nil
}

func (s *fakeArtifactStore) CompensateFailedAgentImport(_ context.Context, _ string, id uuid.UUID, _ string, remove func() error) (bool, error) {
	if _, ok := s.items[id]; ok {
		return false, nil
	}
	if remove != nil {
		if err := remove(); err != nil {
			return false, err
		}
	}
	return true, nil
}

func (s *fakeArtifactStore) CompensateFailedUploadCommit(ctx context.Context, tenantID string, id uuid.UUID,
	storageKey string, remove func() error) (bool, error) {
	artifact, ok := s.items[id]
	if !ok || artifact.TenantID != tenantID {
		return false, domain.ErrArtifactNotFound
	}
	if s.failCompensateLock != nil {
		return false, s.failCompensateLock
	}
	if artifact.State != domain.ArtifactStatePending || artifact.StorageKey != storageKey {
		return false, nil
	}
	if remove != nil {
		if err := remove(); err != nil {
			return false, err
		}
	}
	return true, nil
}

func (s *fakeArtifactStore) CompleteArtifactUpload(_ context.Context, tenantID string, id uuid.UUID,
	actualSize int64, actualDigest string, now time.Time, finalize func() error) (domain.Artifact, error) {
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
	if !now.Before(artifact.UploadExpiresAt) {
		artifact.State = domain.ArtifactStateExpired
		artifact.UpdatedAt = now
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
	if s.failAfterFinalize != nil {
		err := s.failAfterFinalize
		s.failAfterFinalize = nil
		return domain.Artifact{}, err
	}
	size := actualSize
	artifact.State = domain.ArtifactStateUploaded
	artifact.Size = &size
	artifact.Digest = actualDigest
	artifact.UploadedAt = &now
	artifact.UpdatedAt = now
	s.items[id] = artifact
	if s.failAfterUpdate != nil {
		err := s.failAfterUpdate
		s.failAfterUpdate = nil
		return domain.Artifact{}, err
	}
	return artifact, nil
}

func (s *fakeArtifactStore) MarkArtifactDeleting(_ context.Context, tenantID string, id uuid.UUID, now time.Time) (domain.Artifact, bool, error) {
	artifact, ok := s.items[id]
	if !ok || artifact.TenantID != tenantID {
		return domain.Artifact{}, false, domain.ErrArtifactNotFound
	}
	if artifact.State == domain.ArtifactStateDeleted || artifact.State == domain.ArtifactStateDeleting {
		return artifact, false, nil
	}
	artifact.State = domain.ArtifactStateDeleting
	artifact.UpdatedAt = now
	s.items[id] = artifact
	return artifact, true, nil
}

func (s *fakeArtifactStore) FinalizeArtifactDeleted(_ context.Context, tenantID string, id uuid.UUID, now time.Time) (domain.Artifact, error) {
	artifact, ok := s.items[id]
	if !ok || artifact.TenantID != tenantID {
		return domain.Artifact{}, domain.ErrArtifactNotFound
	}
	if artifact.State == domain.ArtifactStateDeleted {
		return artifact, nil
	}
	if artifact.State != domain.ArtifactStateDeleting {
		return domain.Artifact{}, fmt.Errorf("unexpected state %q", artifact.State)
	}
	artifact.State = domain.ArtifactStateDeleted
	artifact.DeletedAt = &now
	artifact.UpdatedAt = now
	s.items[id] = artifact
	return artifact, nil
}

func (s *fakeArtifactStore) ListDeletingArtifacts(_ context.Context, limit int) ([]domain.Artifact, error) {
	if limit <= 0 {
		return []domain.Artifact{}, nil
	}
	var result []domain.Artifact
	for _, id := range s.order {
		artifact := s.items[id]
		if artifact.State != domain.ArtifactStateDeleting {
			continue
		}
		result = append(result, artifact)
		if len(result) >= limit {
			break
		}
	}
	return result, nil
}

type failingDeleteBlobStore struct {
	*MemoryBlobStore
	failures int
}

func (s *failingDeleteBlobStore) Delete(ctx context.Context, key string) error {
	if s.failures > 0 {
		s.failures--
		return ErrStorageUnavailable
	}
	return s.MemoryBlobStore.Delete(ctx, key)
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
	store := newFakeArtifactStore()
	store.now = now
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
	if err := ValidateArtifactRef(ref); err != nil {
		t.Fatalf("ValidateArtifactRef(%+v) = %v", ref, err)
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
	// A ref whose serialized form exceeds 2 KiB is rejected before persistence.
	_, err = service.CreateUploadIntent(ctx, strings.Repeat("€", 128), "key:test", CreateInput{
		Name:      stringPtr(strings.Repeat("😀", 255)),
		MediaType: stringPtr("a/" + strings.Repeat("b", 253)),
		Digest:    stringPtr("sha256:" + strings.Repeat("a", 64)),
	})
	var inputErr *InputError
	if !errors.As(err, &inputErr) || !strings.Contains(inputErr.Message, "2 KiB") {
		t.Fatalf("oversize ref error = %v, want InputError 2 KiB", err)
	}
	badSize := int64(-1)
	if err := ValidateArtifactRef(ArtifactRef{URI: "vela-artifact://artifacts/a/b", Size: &badSize}); err == nil {
		t.Fatal("negative ref size accepted")
	}
}

func TestUploadDownloadLifecycleAndValidation(t *testing.T) {
	now := time.Date(2026, 12, 22, 12, 0, 0, 0, time.UTC)
	service, store, _ := newTestService(t, func() time.Time { return now })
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

	now = now.Add(time.Minute)
	completed, err := service.Upload(ctx, token, bytes.NewReader(payload), size)
	if err != nil {
		t.Fatal(err)
	}
	if completed.State != domain.ArtifactStateUploaded || completed.Digest != digest ||
		completed.Size == nil || *completed.Size != size || completed.UploadedAt == nil ||
		!completed.UploadedAt.Equal(now) || !completed.UpdatedAt.Equal(now) {
		t.Fatalf("completed = %+v, want uploadedAt %s", completed, now)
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
	now = now.Add(time.Minute)
	deleted, changed, err := service.Delete(ctx, "tenant-a", completed.ID)
	if err != nil || !changed || deleted.State != domain.ArtifactStateDeleted ||
		deleted.DeletedAt == nil || !deleted.DeletedAt.Equal(now) || !deleted.UpdatedAt.Equal(now) {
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

func TestDeleteFailureRetriesThroughDeletingState(t *testing.T) {
	service, store, memory := newTestService(t, nil)
	ctx := context.Background()
	blobs := &failingDeleteBlobStore{MemoryBlobStore: memory}
	service.Blobs = blobs
	payload := []byte("tracked")
	intent, err := service.CreateUploadIntent(ctx, "tenant-a", "key:test", CreateInput{})
	if err != nil {
		t.Fatal(err)
	}
	token := strings.TrimPrefix(intent.URL, "/v1/artifacts/upload/")
	completed, err := service.Upload(ctx, token, bytes.NewReader(payload), int64(len(payload)))
	if err != nil {
		t.Fatal(err)
	}
	blobs.failures = 1
	artifact, changed, err := service.Delete(ctx, "tenant-a", completed.ID)
	if !errors.Is(err, ErrStorageUnavailable) || !changed || artifact.State != domain.ArtifactStateDeleting {
		t.Fatalf("delete with failed blob = state %s changed %v err %v", artifact.State, changed, err)
	}
	if got := store.items[completed.ID].State; got != domain.ArtifactStateDeleting {
		t.Fatalf("persisted state = %s, want deleting", got)
	}
	if _, _, openErr := memory.Open(ctx, completed.StorageKey); openErr != nil {
		t.Fatalf("blob should remain tracked while deleting: %v", openErr)
	}
	// Maintenance retry deletes the object and finalizes the row; no orphan remains.
	if err := service.ReconcileDeleting(ctx, 10); err != nil {
		t.Fatal(err)
	}
	if got := store.items[completed.ID].State; got != domain.ArtifactStateDeleted {
		t.Fatalf("state after reconcile = %s, want deleted", got)
	}
	if _, _, openErr := memory.Open(ctx, completed.StorageKey); !errors.Is(openErr, ErrBlobNotFound) {
		t.Fatalf("blob still present after reconcile: %v", openErr)
	}
	if err := service.ReconcileDeleting(ctx, 10); err != nil {
		t.Fatalf("idempotent reconcile: %v", err)
	}
}

func TestExpiryIsTargetedAndUsesInjectedClock(t *testing.T) {
	now := time.Date(2026, 12, 22, 12, 0, 0, 0, time.UTC)
	service, store, _ := newTestService(t, func() time.Time { return now })
	ctx := context.Background()
	first, err := service.CreateUploadIntent(ctx, "tenant-a", "key:test", CreateInput{})
	if err != nil {
		t.Fatal(err)
	}
	second, err := service.CreateUploadIntent(ctx, "tenant-a", "key:test", CreateInput{})
	if err != nil {
		t.Fatal(err)
	}

	now = now.Add(16 * time.Minute)
	fresh, err := service.CreateUploadIntent(ctx, "tenant-a", "key:test", CreateInput{})
	if err != nil {
		t.Fatal(err)
	}
	// Get expires only the accessed row; unrelated pending rows are not written.
	got, err := service.Get(ctx, "tenant-a", first.Artifact.ID)
	if err != nil || got.State != domain.ArtifactStateExpired || !got.UpdatedAt.Equal(now) {
		t.Fatalf("get expired = %+v err=%v", got, err)
	}
	if store.expireArtifactCalls != 1 || !store.lastExpireArtifactAt.Equal(now) || store.expireSweepCalls != 0 {
		t.Fatalf("expire calls=%d at=%s sweep=%d", store.expireArtifactCalls, store.lastExpireArtifactAt, store.expireSweepCalls)
	}
	if store.items[second.Artifact.ID].State != domain.ArtifactStatePending {
		t.Fatalf("unrelated artifact state changed to %s", store.items[second.Artifact.ID].State)
	}
	if store.items[fresh.Artifact.ID].State != domain.ArtifactStatePending {
		t.Fatalf("fresh artifact state changed to %s", store.items[fresh.Artifact.ID].State)
	}

	// List lazily expires only due rows on the page and leaves fresh rows alone.
	items, err := service.List(ctx, "tenant-a", domain.ArtifactFilter{}, nil, nil, 10)
	if err != nil {
		t.Fatal(err)
	}
	if store.expireArtifactCalls != 2 || store.expireSweepCalls != 0 {
		t.Fatalf("expire calls after list=%d sweep=%d", store.expireArtifactCalls, store.expireSweepCalls)
	}
	states := make(map[uuid.UUID]string)
	for _, item := range items {
		states[item.ID] = item.State
	}
	if states[second.Artifact.ID] != domain.ArtifactStateExpired || states[fresh.Artifact.ID] != domain.ArtifactStatePending {
		t.Fatalf("list states = %+v", states)
	}
	if !store.items[fresh.Artifact.ID].UpdatedAt.Equal(now) {
		t.Fatalf("fresh artifact updatedAt changed: %s", store.items[fresh.Artifact.ID].UpdatedAt)
	}

	// A subsequent fresh get/list does no expiry write.
	if _, err := service.Get(ctx, "tenant-a", fresh.Artifact.ID); err != nil {
		t.Fatal(err)
	}
	if store.expireArtifactCalls != 2 {
		t.Fatalf("fresh get wrote expiry: calls=%d", store.expireArtifactCalls)
	}

	// Bounded sweep uses the same injected clock.
	now = now.Add(16 * time.Minute)
	affected, err := service.SweepExpired(ctx, 10)
	if err != nil || affected != 1 || store.expireSweepCalls != 1 || !store.lastSweepAt.Equal(now) {
		t.Fatalf("sweep affected=%d calls=%d at=%s err=%v", affected, store.expireSweepCalls, store.lastSweepAt, err)
	}
	if store.items[fresh.Artifact.ID].State != domain.ArtifactStateExpired ||
		!store.items[fresh.Artifact.ID].UpdatedAt.Equal(now) {
		t.Fatalf("sweep expired fresh = %+v", store.items[fresh.Artifact.ID])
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
	if _, uploadErr := service.Upload(ctx, token, strings.NewReader("payload"), 7); !errors.Is(uploadErr, ErrTokenExpired) {
		t.Fatalf("expired token error = %v", uploadErr)
	}
	// Expired token still carries verified scope for failure attribution.
	_, uploadErr := service.Upload(ctx, token, strings.NewReader("payload"), 7)
	tenantID, artifactID, ok := OperationContext(uploadErr)
	if !ok || tenantID != "tenant-a" || artifactID != intent.Artifact.ID {
		t.Fatalf("expired token context = %q %s %v", tenantID, artifactID, ok)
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

func TestPendingRefIsNotDownloadableUntilUploaded(t *testing.T) {
	service, _, _ := newTestService(t, nil)
	ctx := context.Background()
	intent, err := service.CreateUploadIntent(ctx, "tenant-a", "key:test", CreateInput{})
	if err != nil {
		t.Fatal(err)
	}
	ref := RefFor(intent.Artifact)
	if err := ValidateArtifactRef(ref); err != nil {
		t.Fatalf("pending ref invalid: %v", err)
	}
	if _, err := service.DownloadIntent(ctx, "tenant-a", intent.Artifact.ID); !errors.Is(err, domain.ErrArtifactNotUploaded) {
		t.Fatalf("pending download intent error = %v", err)
	}
}

func TestUploadCommitFailureCleansObjectAndAllowsRetry(t *testing.T) {
	service, store, memory := newTestService(t, nil)
	ctx := context.Background()
	payload := []byte("commit-failure-body")
	intent, err := service.CreateUploadIntent(ctx, "tenant-a", "key:test", CreateInput{})
	if err != nil {
		t.Fatal(err)
	}
	token := strings.TrimPrefix(intent.URL, "/v1/artifacts/upload/")
	store.failAfterFinalize = errors.New("injected metadata commit failure")
	if _, err := service.Upload(ctx, token, bytes.NewReader(payload), int64(len(payload))); err == nil {
		t.Fatal("upload with injected commit failure succeeded")
	}
	// The finalized object must be removed even though the metadata row
	// remained pending; otherwise it would be an orphan.
	if _, _, openErr := memory.Open(ctx, intent.Artifact.StorageKey); !errors.Is(openErr, ErrBlobNotFound) {
		t.Fatalf("object after failed commit = %v, want blob not found", openErr)
	}
	if got := store.items[intent.Artifact.ID].State; got != domain.ArtifactStatePending {
		t.Fatalf("state after failed commit = %s, want pending", got)
	}
	// Retry succeeds and leaves exactly the referenced object.
	completed, err := service.Upload(ctx, token, bytes.NewReader(payload), int64(len(payload)))
	if err != nil {
		t.Fatalf("retry upload: %v", err)
	}
	if completed.State != domain.ArtifactStateUploaded {
		t.Fatalf("retry state = %s", completed.State)
	}
	reader, size, err := memory.Open(ctx, intent.Artifact.StorageKey)
	if err != nil || size != int64(len(payload)) {
		t.Fatalf("retry object size=%d err=%v", size, err)
	}
	body, _ := io.ReadAll(reader)
	_ = reader.Close()
	if !bytes.Equal(body, payload) {
		t.Fatalf("retry object body = %q", body)
	}
}

func TestUploadAmbiguousCommitErrorDoesNotDeleteOrReturnConcurrentRow(t *testing.T) {
	service, store, memory := newTestService(t, nil)
	ctx := context.Background()
	payload := []byte("ambiguous-commit-body")
	intent, err := service.CreateUploadIntent(ctx, "tenant-a", "key:test", CreateInput{})
	if err != nil {
		t.Fatal(err)
	}
	token := strings.TrimPrefix(intent.URL, "/v1/artifacts/upload/")
	store.failAfterUpdate = errors.New("injected ambiguous commit error")
	if _, err := service.Upload(ctx, token, bytes.NewReader(payload), int64(len(payload))); err == nil {
		t.Fatal("ambiguous commit error must not be reported as upload success")
	}
	if got := store.items[intent.Artifact.ID].State; got != domain.ArtifactStateUploaded {
		t.Fatalf("state after ambiguous commit = %s, want uploaded", got)
	}
	if _, size, openErr := memory.Open(ctx, intent.Artifact.StorageKey); openErr != nil || size != int64(len(payload)) {
		t.Fatalf("uploaded object must remain after ambiguous commit: size=%d err=%v", size, openErr)
	}
}

func TestUploadCompensationDoesNotDeleteWhenStateReadFails(t *testing.T) {
	var logBuffer bytes.Buffer
	service, store, memory := newTestService(t, nil)
	service.Logger = slog.New(slog.NewTextHandler(&logBuffer, nil))
	ctx := context.Background()
	payload := []byte("read-failure-body")
	intent, err := service.CreateUploadIntent(ctx, "tenant-a", "key:test", CreateInput{})
	if err != nil {
		t.Fatal(err)
	}
	token := strings.TrimPrefix(intent.URL, "/v1/artifacts/upload/")
	store.failAfterFinalize = errors.New("injected commit failure")
	store.failCompensateLock = errors.New("injected compensation lock failure")
	if _, err := service.Upload(ctx, token, bytes.NewReader(payload), int64(len(payload))); err == nil {
		t.Fatal("upload failure expected")
	}
	if _, _, openErr := memory.Open(ctx, intent.Artifact.StorageKey); openErr != nil {
		t.Fatalf("compensation must not delete object when lock/read fails: %v", openErr)
	}
	if got := store.items[intent.Artifact.ID].State; got != domain.ArtifactStatePending {
		t.Fatalf("state after failed compensation = %s, want pending", got)
	}
	if !strings.Contains(logBuffer.String(), "compensation skipped or failed") {
		t.Fatalf("missing compensation warning log: %s", logBuffer.String())
	}
}

func TestCompensateFailedUploadCommitSkipsNonPendingOrChangedKey(t *testing.T) {
	service, store, memory := newTestService(t, nil)
	ctx := context.Background()
	payload := []byte("compensate-skip-body")
	intent, err := service.CreateUploadIntent(ctx, "tenant-a", "key:test", CreateInput{})
	if err != nil {
		t.Fatal(err)
	}
	// Pretend a concurrent upload already wrote and uploaded a new file.
	staged, err := memory.Stage(ctx, intent.Artifact.StorageKey, bytes.NewReader(payload), 1024)
	if err != nil {
		t.Fatal(err)
	}
	if err := staged.Commit(); err != nil {
		t.Fatal(err)
	}
	store.items[intent.Artifact.ID] = domain.Artifact{
		ID: intent.Artifact.ID, TenantID: "tenant-a", State: domain.ArtifactStateUploaded,
		StorageKey: intent.Artifact.StorageKey, UploadExpiresAt: intent.Artifact.UploadExpiresAt,
	}
	removed := false
	deleted, err := store.CompensateFailedUploadCommit(ctx, "tenant-a", intent.Artifact.ID,
		intent.Artifact.StorageKey, func() error { removed = true; return nil })
	if err != nil || deleted || removed {
		t.Fatalf("uploaded row compensation deleted=%v removed=%v err=%v", deleted, removed, err)
	}
	// Changed storage key is never removed either.
	store.items[intent.Artifact.ID] = domain.Artifact{
		ID: intent.Artifact.ID, TenantID: "tenant-a", State: domain.ArtifactStatePending,
		StorageKey: intent.Artifact.StorageKey, UploadExpiresAt: intent.Artifact.UploadExpiresAt,
	}
	deleted, err = store.CompensateFailedUploadCommit(ctx, "tenant-a", intent.Artifact.ID,
		"artifacts/other-key", func() error { removed = true; return nil })
	if err != nil || deleted || removed {
		t.Fatalf("changed-key compensation deleted=%v removed=%v err=%v", deleted, removed, err)
	}
}

func stringPtr(value string) *string { return &value }
func int64Ptr(value int64) *int64    { return &value }

func sha256String(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

type cleanerBlobStore struct {
	*MemoryBlobStore
	cleanupCalls int
	cleanupAt    time.Time
	cleanupAge   time.Duration
}

func (s *cleanerBlobStore) CleanupStaleTemps(_ context.Context, maxAge time.Duration, now time.Time) (int, error) {
	s.cleanupCalls++
	s.cleanupAge = maxAge
	s.cleanupAt = now
	return 1, nil
}

func TestMaintenanceCleansTempsSweepsExpiryAndRetriesDeletes(t *testing.T) {
	now := time.Date(2026, 12, 22, 12, 0, 0, 0, time.UTC)
	service, store, memory := newTestService(t, func() time.Time { return now })
	cleaner := &cleanerBlobStore{MemoryBlobStore: memory}
	service.Blobs = cleaner
	ctx := context.Background()
	pending, err := service.CreateUploadIntent(ctx, "tenant-a", "key:test", CreateInput{})
	if err != nil {
		t.Fatal(err)
	}
	blocked := &failingDeleteBlobStore{MemoryBlobStore: memory, failures: 1}
	service.Blobs = blocked
	uploaded, err := service.Upload(ctx, strings.TrimPrefix(pending.URL, "/v1/artifacts/upload/"), strings.NewReader("body"), 4)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := service.Delete(ctx, "tenant-a", uploaded.ID); !errors.Is(err, ErrStorageUnavailable) {
		t.Fatalf("delete error = %v", err)
	}
	expiring, err := service.CreateUploadIntent(ctx, "tenant-a", "key:test", CreateInput{})
	if err != nil {
		t.Fatal(err)
	}
	// Combine cleaner and working delete store for one maintenance pass.
	combined := &combinedBlobStore{cleanerBlobStore: cleaner, failures: 0}
	service.Blobs = combined
	now = now.Add(16 * time.Minute)
	if err := service.Maintain(ctx); err != nil {
		t.Fatal(err)
	}
	if cleaner.cleanupCalls != 1 || !cleaner.cleanupAt.Equal(now) || cleaner.cleanupAge != DefaultStaleTempAge {
		t.Fatalf("cleanup calls=%d at=%s age=%s", cleaner.cleanupCalls, cleaner.cleanupAt, cleaner.cleanupAge)
	}
	if store.expireSweepCalls != 1 || !store.lastSweepAt.Equal(now) {
		t.Fatalf("sweep calls=%d at=%s", store.expireSweepCalls, store.lastSweepAt)
	}
	if store.items[uploaded.ID].State != domain.ArtifactStateDeleted {
		t.Fatalf("maintenance did not reconcile deleting row: %s", store.items[uploaded.ID].State)
	}
	if store.items[expiring.Artifact.ID].State != domain.ArtifactStateExpired {
		t.Fatalf("maintenance did not sweep pending expiry: %s", store.items[expiring.Artifact.ID].State)
	}
}

type combinedBlobStore struct {
	*cleanerBlobStore
	failures int
}

func (s *combinedBlobStore) Delete(ctx context.Context, key string) error {
	if s.failures > 0 {
		s.failures--
		return ErrStorageUnavailable
	}
	return s.cleanerBlobStore.MemoryBlobStore.Delete(ctx, key)
}

func newAgentImportService(t *testing.T, ttl time.Duration) (*Service, *fakeArtifactStore, *MemoryBlobStore, *time.Time) {
	t.Helper()
	store := newFakeArtifactStore()
	blobs := NewMemoryBlobStore()
	now := time.Date(2026, 12, 26, 12, 0, 0, 0, time.UTC)
	store.now = func() time.Time { return now }
	service := &Service{
		Store: store, Blobs: blobs, MaxBytes: 1024, Now: func() time.Time { return now },
		AgentArtifactTTL: ttl,
	}
	return service, store, blobs, &now
}

func TestImportAgentArtifactPersistsUploadedRowAndTTL(t *testing.T) {
	ctx := context.Background()
	service, store, blobs, now := newAgentImportService(t, DefaultAgentArtifactTTL)
	requestID := uuid.New()
	payload := []byte("agent report")
	artifact, err := service.ImportAgentArtifact(ctx, AgentArtifactImportInput{
		TenantID: "tenant-a", RequestID: requestID, RuntimeArtifactID: "art_01",
		Name: "report.txt", MediaType: "text/plain", Size: int64(len(payload)),
		Digest: "sha256:" + sha256String(payload), Content: bytes.NewReader(payload),
	})
	if err != nil {
		t.Fatal(err)
	}
	if artifact.Source != "agent" || artifact.State != domain.ArtifactStateUploaded ||
		artifact.RequestID == nil || *artifact.RequestID != requestID ||
		artifact.RuntimeArtifactID != "art_01" || artifact.ExpiresAt == nil {
		t.Fatalf("artifact = %+v", artifact)
	}
	if want := now.Add(DefaultAgentArtifactTTL); !artifact.ExpiresAt.Equal(want) {
		t.Fatalf("expiresAt = %s, want %s", artifact.ExpiresAt, want)
	}
	if artifact.CreatedBy != "request:"+requestID.String() || artifact.UploadedAt == nil {
		t.Fatalf("import audit fields = %+v", artifact)
	}
	blobs.mu.Lock()
	stored := append([]byte(nil), blobs.objects[artifact.StorageKey]...)
	blobs.mu.Unlock()
	if string(stored) != string(payload) {
		t.Fatalf("stored blob = %q, want %q", stored, payload)
	}
	if store.items[artifact.ID].Source != "agent" {
		t.Fatalf("stored row = %+v", store.items[artifact.ID])
	}
}

func TestImportAgentArtifactEmpty(t *testing.T) {
	ctx := context.Background()
	const emptyDigest = "sha256:e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
	service, store, blobs, _ := newAgentImportService(t, time.Hour)
	artifact, err := service.ImportAgentArtifact(ctx, AgentArtifactImportInput{
		TenantID: "tenant-a", RequestID: uuid.New(), RuntimeArtifactID: "art_empty",
		Name: "empty.txt", MediaType: "text/plain", Size: 0, Digest: emptyDigest,
		Content: bytes.NewReader(nil),
	})
	if err != nil {
		t.Fatal(err)
	}
	if artifact.Size == nil || *artifact.Size != 0 || artifact.Digest != emptyDigest || artifact.ExpiresAt == nil {
		t.Fatalf("empty artifact = %+v", artifact)
	}
	reader, size, err := blobs.Open(ctx, artifact.StorageKey)
	if err != nil {
		t.Fatal(err)
	}
	body, err := io.ReadAll(reader)
	_ = reader.Close()
	if err != nil || size != 0 || len(body) != 0 {
		t.Fatalf("empty blob size=%d body=%q err=%v", size, body, err)
	}

	wrongDigest := emptyDigest[:len(emptyDigest)-1] + "0"
	_, err = service.ImportAgentArtifact(ctx, AgentArtifactImportInput{
		TenantID: "tenant-a", RequestID: uuid.New(), RuntimeArtifactID: "art_wrong_digest",
		Size: 0, Digest: wrongDigest, Content: bytes.NewReader(nil),
	})
	if !errors.Is(err, domain.ErrArtifactDigestMismatch) {
		t.Fatalf("wrong empty digest error = %v", err)
	}
	_, err = service.ImportAgentArtifact(ctx, AgentArtifactImportInput{
		TenantID: "tenant-a", RequestID: uuid.New(), RuntimeArtifactID: "art_not_empty",
		Size: 0, Digest: emptyDigest, Content: bytes.NewReader([]byte("x")),
	})
	if !errors.Is(err, domain.ErrArtifactSizeMismatch) {
		t.Fatalf("nonempty body error = %v", err)
	}
	if len(store.items) != 1 {
		t.Fatalf("rows after rejected empty imports = %d, want 1", len(store.items))
	}
	blobs.mu.Lock()
	defer blobs.mu.Unlock()
	if len(blobs.objects) != 1 {
		t.Fatalf("blobs after rejected empty imports = %d, want 1", len(blobs.objects))
	}
}

func TestImportAgentArtifactFallsBackMetadataAndSupportsNoExpiry(t *testing.T) {
	ctx := context.Background()
	service, _, _, _ := newAgentImportService(t, 0)
	payload := []byte("x")
	artifact, err := service.ImportAgentArtifact(ctx, AgentArtifactImportInput{
		TenantID: "tenant-a", RequestID: uuid.New(), RuntimeArtifactID: "art_02",
		Name: "bad\x00name", MediaType: "not-a-type", Size: int64(len(payload)),
		Digest: "sha256:" + sha256String(payload), Content: bytes.NewReader(payload),
	})
	if err != nil {
		t.Fatal(err)
	}
	if artifact.Name != "" || artifact.MediaType != "" || artifact.ExpiresAt != nil {
		t.Fatalf("metadata fallback/expiry = %+v", artifact)
	}
}

func TestImportAgentArtifactBoundsSerializedRefAndForwarding(t *testing.T) {
	ctx := context.Background()
	service, _, _, _ := newAgentImportService(t, time.Hour)
	payload := []byte("x")
	mediaType := strings.Repeat(">", 127) + "/" + strings.Repeat(">", 127)
	artifact, err := service.ImportAgentArtifact(ctx, AgentArtifactImportInput{
		TenantID: "tenant-a", RequestID: uuid.New(), RuntimeArtifactID: "art_large_ref",
		Name: strings.Repeat("<", 255), MediaType: mediaType,
		Size: int64(len(payload)), Digest: "sha256:" + sha256String(payload), Content: bytes.NewReader(payload),
	})
	if err != nil {
		t.Fatal(err)
	}
	raw, err := json.Marshal(RefFor(artifact))
	if err != nil || len(raw) > MaxArtifactRefBytes {
		t.Fatalf("imported ref bytes=%d err=%v", len(raw), err)
	}
	if artifact.Name != "" || artifact.MediaType != mediaType {
		t.Fatalf("oversize metadata fallback = name=%q mediaType=%q", artifact.Name, artifact.MediaType)
	}
	forwarded, err := json.Marshal([]domain.ArtifactRef{RefFor(artifact)})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := domain.ValidateResultArtifacts(forwarded); err != nil {
		t.Fatalf("imported ref cannot be forwarded: %v", err)
	}
}

func TestImportAgentArtifactAllowsExactRefLimit(t *testing.T) {
	ctx := context.Background()
	service, _, _, _ := newAgentImportService(t, time.Hour)
	payload := []byte("x")
	input := AgentArtifactImportInput{
		TenantID: "tenant-a", RequestID: uuid.New(), RuntimeArtifactID: "art_exact_ref",
		Name: "boundary.txt", MediaType: "text/plain",
		Size: int64(len(payload)), Digest: "sha256:" + sha256String(payload), Content: bytes.NewReader(payload),
	}
	artifact, err := service.ImportAgentArtifact(ctx, input)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := json.Marshal(RefFor(artifact))
	if err != nil {
		t.Fatal(err)
	}
	padding := MaxArtifactRefBytes - len(raw)
	if padding < 0 {
		t.Fatalf("baseline ref bytes=%d", len(raw))
	}
	input.TenantID += strings.Repeat("x", padding)
	input.RuntimeArtifactID = "art_exact_ref_padded"
	input.Content = bytes.NewReader(payload)
	artifact, err = service.ImportAgentArtifact(ctx, input)
	if err != nil {
		t.Fatal(err)
	}
	raw, err = json.Marshal(RefFor(artifact))
	if err != nil || len(raw) != MaxArtifactRefBytes {
		t.Fatalf("boundary ref bytes=%d want=%d err=%v", len(raw), MaxArtifactRefBytes, err)
	}
	forwarded, err := json.Marshal([]domain.ArtifactRef{RefFor(artifact)})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := domain.ValidateResultArtifacts(forwarded); err != nil {
		t.Fatalf("exact-limit ref cannot be forwarded: %v", err)
	}
}

type readCountingArtifactReader struct {
	io.Reader
	read int64
}

func (r *readCountingArtifactReader) Read(p []byte) (int, error) {
	n, err := r.Reader.Read(p)
	r.read += int64(n)
	return n, err
}

func TestImportAgentArtifactBoundsWriteAtDeclaredSize(t *testing.T) {
	ctx := context.Background()
	service, store, blobs, _ := newAgentImportService(t, time.Hour)
	payload := []byte("x")
	reader := &readCountingArtifactReader{Reader: strings.NewReader(strings.Repeat("x", 4096))}
	_, err := service.ImportAgentArtifact(ctx, AgentArtifactImportInput{
		TenantID: "tenant-a", RequestID: uuid.New(), RuntimeArtifactID: "art_chunked_oversize",
		Size: 1, Digest: "sha256:" + sha256String(payload), Content: reader,
	})
	if !errors.Is(err, domain.ErrArtifactSizeMismatch) {
		t.Fatalf("chunked oversize error = %v", err)
	}
	if reader.read != 2 {
		t.Fatalf("bytes read=%d, want declared size plus one", reader.read)
	}
	if len(store.items) != 0 {
		t.Fatalf("oversize import left rows: %+v", store.items)
	}
	blobs.mu.Lock()
	defer blobs.mu.Unlock()
	if len(blobs.objects) != 0 {
		t.Fatalf("oversize import left blobs: %v", blobs.objects)
	}
}

func TestImportAgentArtifactRejectsSizeAndDigestMismatch(t *testing.T) {
	ctx := context.Background()
	service, store, blobs, _ := newAgentImportService(t, time.Hour)
	payload := []byte("hello")
	cases := []struct {
		name   string
		size   int64
		digest string
	}{
		{name: "size", size: int64(len(payload)) + 1, digest: "sha256:" + sha256String(payload)},
		{name: "digest", size: int64(len(payload)), digest: "sha256:" + strings.Repeat("0", 64)},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			_, err := service.ImportAgentArtifact(ctx, AgentArtifactImportInput{
				TenantID: "tenant-a", RequestID: uuid.New(), RuntimeArtifactID: "art_" + test.name,
				Size: test.size, Digest: test.digest, Content: bytes.NewReader(payload),
			})
			if !errors.Is(err, domain.ErrArtifactSizeMismatch) && !errors.Is(err, domain.ErrArtifactDigestMismatch) {
				t.Fatalf("error = %v", err)
			}
		})
	}
	if len(store.items) != 0 {
		t.Fatalf("mismatched imports left rows: %+v", store.items)
	}
	blobs.mu.Lock()
	defer blobs.mu.Unlock()
	if len(blobs.objects) != 0 {
		t.Fatalf("mismatched imports left blobs: %v", blobs.objects)
	}
}

func TestImportAgentArtifactIsIdempotent(t *testing.T) {
	ctx := context.Background()
	service, store, blobs, _ := newAgentImportService(t, time.Hour)
	requestID := uuid.New()
	first := []byte("first")
	second := []byte("second")
	input := AgentArtifactImportInput{
		TenantID: "tenant-a", RequestID: requestID, RuntimeArtifactID: "art_same",
		Size: int64(len(first)), Digest: "sha256:" + sha256String(first), Content: bytes.NewReader(first),
	}
	original, err := service.ImportAgentArtifact(ctx, input)
	if err != nil {
		t.Fatal(err)
	}
	input.Size = int64(len(second))
	input.Digest = "sha256:" + sha256String(second)
	input.Content = bytes.NewReader(second)
	replayed, err := service.ImportAgentArtifact(ctx, input)
	if err != nil {
		t.Fatal(err)
	}
	if replayed.ID != original.ID {
		t.Fatalf("replay created a new row: %s != %s", replayed.ID, original.ID)
	}
	if len(store.items) != 1 {
		t.Fatalf("rows = %d, want 1", len(store.items))
	}
	blobs.mu.Lock()
	defer blobs.mu.Unlock()
	if string(blobs.objects[original.StorageKey]) != string(first) {
		t.Fatal("replay replaced the original blob")
	}
}

func TestImportAgentArtifactCompensatesFailedCommit(t *testing.T) {
	ctx := context.Background()
	service, store, blobs, _ := newAgentImportService(t, time.Hour)
	store.failAfterFinalize = errors.New("injected commit failure")
	payload := []byte("report")
	_, err := service.ImportAgentArtifact(ctx, AgentArtifactImportInput{
		TenantID: "tenant-a", RequestID: uuid.New(), RuntimeArtifactID: "art_commit",
		Size: int64(len(payload)), Digest: "sha256:" + sha256String(payload), Content: bytes.NewReader(payload),
	})
	if err == nil {
		t.Fatal("expected commit failure")
	}
	if len(store.items) != 0 {
		t.Fatalf("failed commit left rows: %+v", store.items)
	}
	blobs.mu.Lock()
	defer blobs.mu.Unlock()
	if len(blobs.objects) != 0 {
		t.Fatalf("failed commit left blobs: %v", blobs.objects)
	}
}

func TestImportAgentArtifactAmbiguousCommitKeepsRowAndBlob(t *testing.T) {
	ctx := context.Background()
	service, store, blobs, _ := newAgentImportService(t, time.Hour)
	store.failAfterUpdate = errors.New("injected ambiguous commit failure")
	payload := []byte("committed report")
	artifact, err := service.ImportAgentArtifact(ctx, AgentArtifactImportInput{
		TenantID: "tenant-a", RequestID: uuid.New(), RuntimeArtifactID: "art_ambiguous",
		Size: int64(len(payload)), Digest: "sha256:" + sha256String(payload), Content: bytes.NewReader(payload),
	})
	if err == nil {
		t.Fatal("expected ambiguous commit error")
	}
	if len(store.items) != 1 {
		t.Fatalf("committed rows = %d, want 1", len(store.items))
	}
	for _, committed := range store.items {
		artifact = committed
	}
	blobs.mu.Lock()
	defer blobs.mu.Unlock()
	if string(blobs.objects[artifact.StorageKey]) != string(payload) {
		t.Fatal("ambiguous commit deleted or replaced the committed blob")
	}
}

func TestAgentArtifactExpiryAndMaintenanceCleanup(t *testing.T) {
	ctx := context.Background()
	service, store, blobs, now := newAgentImportService(t, time.Hour)
	payload := []byte("expiring")
	artifact, err := service.ImportAgentArtifact(ctx, AgentArtifactImportInput{
		TenantID: "tenant-a", RequestID: uuid.New(), RuntimeArtifactID: "art_ttl",
		Size: int64(len(payload)), Digest: "sha256:" + sha256String(payload), Content: bytes.NewReader(payload),
	})
	if err != nil {
		t.Fatal(err)
	}
	*now = now.Add(2 * time.Hour)
	if _, err := service.getWithExpiry(ctx, "tenant-a", artifact.ID, service.now()); !errors.Is(err, domain.ErrArtifactExpired) {
		t.Fatalf("expired get error = %v", err)
	}
	blocked := &failingDeleteBlobStore{MemoryBlobStore: blobs, failures: 1}
	service.Blobs = blocked
	if _, err := service.SweepExpiredAgentArtifacts(ctx, 10); !errors.Is(err, ErrStorageUnavailable) {
		t.Fatalf("sweep with failed blob delete error = %v", err)
	}
	if store.items[artifact.ID].State != domain.ArtifactStateDeleting {
		t.Fatalf("state after failed cleanup = %s", store.items[artifact.ID].State)
	}
	if _, _, err := blobs.Open(ctx, artifact.StorageKey); err != nil {
		t.Fatalf("blob must remain tracked while deleting: %v", err)
	}
	service.Blobs = blobs
	if err := service.Maintain(ctx); err != nil {
		t.Fatal(err)
	}
	if store.items[artifact.ID].State != domain.ArtifactStateDeleted {
		t.Fatalf("state after cleanup = %s", store.items[artifact.ID].State)
	}
	blobs.mu.Lock()
	defer blobs.mu.Unlock()
	if _, ok := blobs.objects[artifact.StorageKey]; ok {
		t.Fatal("cleanup left the blob")
	}
}
