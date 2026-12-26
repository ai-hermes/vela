package api

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/artifacts"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/ai-hermes/vela/control-plane/internal/metrics"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

type artifactAPIStore struct {
	RequestStore
	mu      sync.Mutex
	items   map[uuid.UUID]domain.Artifact
	order   []uuid.UUID
	now     func() time.Time
	request domain.Request
	listErr error
}

func (s *artifactAPIStore) Authenticate(_ context.Context, token string) (string, error) {
	switch token {
	case "tenant-key-a":
		return "tenant-a", nil
	case "tenant-key-b":
		return "tenant-b", nil
	default:
		return "", errors.New("unauthorized")
	}
}

func (s *artifactAPIStore) CreateArtifact(_ context.Context, artifact domain.Artifact) (domain.Artifact, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if artifact.Source == "" {
		artifact.Source = domain.ArtifactSourceUpload
	}
	s.items[artifact.ID] = artifact
	s.order = append(s.order, artifact.ID)
	return artifact, nil
}

func (s *artifactAPIStore) GetArtifact(_ context.Context, tenantID string, id uuid.UUID) (domain.Artifact, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	artifact, ok := s.items[id]
	if !ok || artifact.TenantID != tenantID {
		return domain.Artifact{}, domain.ErrArtifactNotFound
	}
	return artifact, nil
}

func (s *artifactAPIStore) ListArtifacts(_ context.Context, tenantID string, filter domain.ArtifactFilter, cursorTime *time.Time, cursorID *uuid.UUID, limit int) ([]domain.Artifact, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	result := []domain.Artifact{}
	for i := len(s.order) - 1; i >= 0; i-- {
		artifact := s.items[s.order[i]]
		if artifact.TenantID != tenantID || artifact.State == domain.ArtifactStateDeleted || artifact.State == domain.ArtifactStateDeleting {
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

func (s *artifactAPIStore) ExpireArtifact(_ context.Context, tenantID string, id uuid.UUID, now time.Time) (domain.Artifact, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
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

func (s *artifactAPIStore) ExpirePendingArtifacts(_ context.Context, now time.Time, limit int) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	changed := 0
	for id, artifact := range s.items {
		if artifact.State == domain.ArtifactStatePending && !now.Before(artifact.UploadExpiresAt) {
			artifact.State = domain.ArtifactStateExpired
			artifact.UpdatedAt = now
			s.items[id] = artifact
			changed++
			if limit > 0 && changed >= limit {
				break
			}
		}
	}
	return changed, nil
}

func (s *artifactAPIStore) MarkDueAgentArtifactsDeleting(_ context.Context, now time.Time, limit int) ([]domain.Artifact, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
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

func (s *artifactAPIStore) GetAgentArtifact(_ context.Context, requestID uuid.UUID, runtimeID string) (domain.Artifact, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, artifact := range s.items {
		if artifact.Source == "agent" && artifact.RequestID != nil &&
			*artifact.RequestID == requestID && artifact.RuntimeArtifactID == runtimeID {
			return artifact, true, nil
		}
	}
	return domain.Artifact{}, false, nil
}

func (s *artifactAPIStore) ListRequestArtifacts(_ context.Context, tenantID string, requestID uuid.UUID) ([]domain.Artifact, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.listErr != nil {
		return nil, s.listErr
	}
	var result []domain.Artifact
	for _, id := range s.order {
		artifact := s.items[id]
		if artifact.TenantID == tenantID && artifact.Source == domain.ArtifactSourceAgent &&
			artifact.RequestID != nil && *artifact.RequestID == requestID &&
			artifact.State != domain.ArtifactStateDeleting && artifact.State != domain.ArtifactStateDeleted {
			result = append(result, artifact)
		}
	}
	return result, nil
}

func (s *artifactAPIStore) GetRequest(_ context.Context, tenantID string, id uuid.UUID) (domain.Request, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.request.ID != id || s.request.TenantID != tenantID {
		return domain.Request{}, pgx.ErrNoRows
	}
	return s.request, nil
}

func (s *artifactAPIStore) CreateAgentArtifact(_ context.Context, artifact domain.Artifact, finalize func() error) (domain.Artifact, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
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
	s.items[artifact.ID] = artifact
	s.order = append(s.order, artifact.ID)
	return artifact, nil
}

func (s *artifactAPIStore) CompensateFailedAgentImport(_ context.Context, _ string, id uuid.UUID, _ string, _ func() error) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.items[id]; ok {
		return false, nil
	}
	return true, nil
}

func (s *artifactAPIStore) CompleteArtifactUpload(_ context.Context, tenantID string, id uuid.UUID,
	actualSize int64, actualDigest string, now time.Time, finalize func() error) (domain.Artifact, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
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
	size := actualSize
	artifact.State = domain.ArtifactStateUploaded
	artifact.Size = &size
	artifact.Digest = actualDigest
	artifact.UploadedAt = &now
	artifact.UpdatedAt = now
	s.items[id] = artifact
	return artifact, nil
}

func (s *artifactAPIStore) CompensateFailedUploadCommit(_ context.Context, tenantID string, id uuid.UUID,
	storageKey string, remove func() error) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	artifact, ok := s.items[id]
	if !ok || artifact.TenantID != tenantID {
		return false, domain.ErrArtifactNotFound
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

func (s *artifactAPIStore) MarkArtifactDeleting(_ context.Context, tenantID string, id uuid.UUID, now time.Time) (domain.Artifact, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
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

func (s *artifactAPIStore) FinalizeArtifactDeleted(_ context.Context, tenantID string, id uuid.UUID, now time.Time) (domain.Artifact, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	artifact, ok := s.items[id]
	if !ok || artifact.TenantID != tenantID {
		return domain.Artifact{}, domain.ErrArtifactNotFound
	}
	if artifact.State == domain.ArtifactStateDeleted {
		return artifact, nil
	}
	if artifact.State != domain.ArtifactStateDeleting {
		return domain.Artifact{}, errors.New("artifact is not deleting")
	}
	artifact.State = domain.ArtifactStateDeleted
	artifact.DeletedAt = &now
	artifact.UpdatedAt = now
	s.items[id] = artifact
	return artifact, nil
}

func (s *artifactAPIStore) ListDeletingArtifacts(_ context.Context, limit int) ([]domain.Artifact, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	result := []domain.Artifact{}
	for _, id := range s.order {
		artifact := s.items[id]
		if artifact.State != domain.ArtifactStateDeleting {
			continue
		}
		result = append(result, artifact)
		if limit > 0 && len(result) >= limit {
			break
		}
	}
	return result, nil
}

type artifactAPITestEnv struct {
	server  *httptest.Server
	store   *artifactAPIStore
	service *artifacts.Service
	logs    *bytes.Buffer
	now     *time.Time
}

func newArtifactAPITestEnv(t *testing.T) *artifactAPITestEnv {
	t.Helper()
	now := time.Date(2026, 12, 22, 12, 0, 0, 0, time.UTC)
	clock := func() time.Time { return now }
	store := &artifactAPIStore{items: make(map[uuid.UUID]domain.Artifact), now: clock}
	ring, err := artifacts.ParseKeyRing(testSigningKey(t), "", 1)
	if err != nil {
		t.Fatal(err)
	}
	var logs bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logs, nil))
	service := &artifacts.Service{
		Store: store, Blobs: artifacts.NewMemoryBlobStore(), Keys: ring,
		MaxBytes: 1024, URLTTL: 15 * time.Minute, Now: clock,
	}
	api := API{
		Store: store, AdminToken: strings.Repeat("z", 32), Logger: logger,
		Metrics: metrics.New(), Artifacts: service,
	}
	server := httptest.NewServer(api.Router())
	t.Cleanup(server.Close)
	return &artifactAPITestEnv{server: server, store: store, service: service, logs: &logs, now: &now}
}

func testSigningKey(t *testing.T) string {
	t.Helper()
	raw := make([]byte, 32)
	for i := range raw {
		raw[i] = byte(i + 1)
	}
	return hex.EncodeToString(raw)
}

func artifactHTTP(t *testing.T, method, url string, body []byte, headers map[string]string) (*http.Response, []byte) {
	t.Helper()
	var reader io.Reader
	if body != nil {
		reader = bytes.NewReader(body)
	}
	req, err := http.NewRequest(method, url, reader)
	if err != nil {
		t.Fatal(err)
	}
	for key, value := range headers {
		req.Header.Set(key, value)
	}
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	raw, err := io.ReadAll(res.Body)
	if err != nil {
		t.Fatal(err)
	}
	return res, raw
}

func authTenant(tenant string) map[string]string {
	return map[string]string{"Authorization": "Bearer tenant-key-" + tenant}
}

func TestArtifactAuthValidationAndTenantIsolation(t *testing.T) {
	env := newArtifactAPITestEnv(t)
	body, _ := json.Marshal(map[string]any{"name": "report.txt", "mediaType": "text/plain", "size": 5})
	res, raw := artifactHTTP(t, http.MethodPost, env.server.URL+"/v1/artifacts", body,
		map[string]string{"Authorization": "Bearer " + strings.Repeat("z", 32), "Content-Type": "application/json"})
	if res.StatusCode != http.StatusUnauthorized {
		t.Fatalf("admin token status=%d body=%s", res.StatusCode, raw)
	}
	res, _ = artifactHTTP(t, http.MethodPost, env.server.URL+"/v1/artifacts", body, nil)
	if res.StatusCode != http.StatusUnauthorized {
		t.Fatalf("missing auth status=%d", res.StatusCode)
	}
	res, raw = artifactHTTP(t, http.MethodPost, env.server.URL+"/v1/artifacts", body,
		map[string]string{"Authorization": "Bearer tenant-key-a", "Content-Type": "application/json"})
	if res.StatusCode != http.StatusCreated {
		t.Fatalf("create status=%d body=%s", res.StatusCode, raw)
	}
	var created struct {
		Artifact domain.Artifact `json:"artifact"`
		Ref      map[string]any  `json:"ref"`
		Upload   struct {
			URL    string `json:"url"`
			Method string `json:"method"`
		} `json:"upload"`
	}
	if err := json.Unmarshal(raw, &created); err != nil {
		t.Fatal(err)
	}
	if created.Artifact.State != domain.ArtifactStatePending || created.Upload.Method != "PUT" ||
		!strings.HasPrefix(created.Upload.URL, "/v1/artifacts/upload/") {
		t.Fatalf("created = %s", raw)
	}
	// ref carries only §7.2 fields, never metadata that would fail /input validation.
	if created.Ref["uri"] != created.Artifact.URI || len(created.Ref) > 5 {
		t.Fatalf("created ref = %#v", created.Ref)
	}
	for _, forbidden := range []string{"id", "tenantId", "state", "storageKey"} {
		if _, ok := created.Ref[forbidden]; ok {
			t.Fatalf("ref leaked metadata field %q: %#v", forbidden, created.Ref)
		}
	}

	// Unknown fields and invalid metadata are rejected.
	for _, invalid := range []string{
		`{"unknown":true}`,
		`{"size":0}`,
		`{"size":1025}`,
		`{"digest":"sha256:abc"}`,
		`{"mediaType":"nope"}`,
		`{"name":""}`,
	} {
		res, _ = artifactHTTP(t, http.MethodPost, env.server.URL+"/v1/artifacts", []byte(invalid),
			map[string]string{"Authorization": "Bearer tenant-key-a", "Content-Type": "application/json"})
		if res.StatusCode != http.StatusBadRequest {
			t.Fatalf("invalid %s status=%d", invalid, res.StatusCode)
		}
	}

	// Cross-tenant metadata, download-url and delete are 404.
	for _, method := range []string{http.MethodGet, http.MethodDelete} {
		res, _ = artifactHTTP(t, method, env.server.URL+"/v1/artifacts/"+created.Artifact.ID.String(), nil, authTenant("b"))
		if res.StatusCode != http.StatusNotFound {
			t.Fatalf("cross-tenant %s status=%d", method, res.StatusCode)
		}
	}
	res, _ = artifactHTTP(t, http.MethodGet, env.server.URL+"/v1/artifacts/"+created.Artifact.ID.String()+"/download-url", nil, authTenant("b"))
	if res.StatusCode != http.StatusNotFound {
		t.Fatalf("cross-tenant download-url status=%d", res.StatusCode)
	}
}

func TestArtifactUploadDownloadFlowHeadersExpiryAndOneShot(t *testing.T) {
	env := newArtifactAPITestEnv(t)
	payload := []byte("hello")
	sum := sha256.Sum256(payload)
	digest := "sha256:" + hex.EncodeToString(sum[:])
	body, _ := json.Marshal(map[string]any{
		"name": "report.txt", "mediaType": "text/plain", "size": len(payload), "digest": digest,
	})
	res, raw := artifactHTTP(t, http.MethodPost, env.server.URL+"/v1/artifacts", body,
		map[string]string{"Authorization": "Bearer tenant-key-a", "Content-Type": "application/json"})
	if res.StatusCode != http.StatusCreated {
		t.Fatalf("create status=%d body=%s", res.StatusCode, raw)
	}
	var created struct {
		Artifact domain.Artifact       `json:"artifact"`
		Ref      artifacts.ArtifactRef `json:"ref"`
		Upload   struct {
			URL string `json:"url"`
		} `json:"upload"`
	}
	if err := json.Unmarshal(raw, &created); err != nil {
		t.Fatal(err)
	}
	if created.Ref.URI != created.Artifact.URI {
		t.Fatalf("created ref = %+v", created.Ref)
	}
	uploadURL := env.server.URL + created.Upload.URL

	// Pending artifact cannot be downloaded yet.
	res, _ = artifactHTTP(t, http.MethodGet, env.server.URL+"/v1/artifacts/"+created.Artifact.ID.String()+"/download-url", nil, authTenant("a"))
	if res.StatusCode != http.StatusConflict {
		t.Fatalf("pending download-url status=%d", res.StatusCode)
	}
	// Tampered token is rejected.
	res, _ = artifactHTTP(t, http.MethodPut, uploadURL+"x", payload, nil)
	if res.StatusCode != http.StatusUnauthorized {
		t.Fatalf("tampered upload status=%d", res.StatusCode)
	}
	// Oversize content-length is 413.
	res, _ = artifactHTTP(t, http.MethodPut, uploadURL, make([]byte, 2048), nil)
	if res.StatusCode != http.StatusRequestEntityTooLarge {
		t.Fatalf("oversize upload status=%d", res.StatusCode)
	}
	// Digest mismatch is 400 and leaves pending.
	badBody, _ := json.Marshal(map[string]any{"digest": "sha256:" + strings.Repeat("0", 64)})
	res, raw = artifactHTTP(t, http.MethodPost, env.server.URL+"/v1/artifacts", badBody,
		map[string]string{"Authorization": "Bearer tenant-key-a", "Content-Type": "application/json"})
	var badCreated struct {
		Upload struct {
			URL string `json:"url"`
		} `json:"upload"`
	}
	_ = json.Unmarshal(raw, &badCreated)
	res, _ = artifactHTTP(t, http.MethodPut, env.server.URL+badCreated.Upload.URL, payload, nil)
	if res.StatusCode != http.StatusBadRequest {
		t.Fatalf("digest mismatch status=%d", res.StatusCode)
	}

	res, raw = artifactHTTP(t, http.MethodPut, uploadURL, payload, nil)
	if res.StatusCode != http.StatusOK {
		t.Fatalf("upload status=%d body=%s", res.StatusCode, raw)
	}
	var uploaded struct {
		Artifact domain.Artifact       `json:"artifact"`
		Ref      artifacts.ArtifactRef `json:"ref"`
	}
	if err := json.Unmarshal(raw, &uploaded); err != nil {
		t.Fatal(err)
	}
	if uploaded.Artifact.State != domain.ArtifactStateUploaded || uploaded.Artifact.Digest != digest ||
		uploaded.Ref.Digest != digest || uploaded.Ref.Size == nil || *uploaded.Ref.Size != int64(len(payload)) {
		t.Fatalf("uploaded = %+v", uploaded)
	}
	// One-shot replay conflicts.
	res, _ = artifactHTTP(t, http.MethodPut, uploadURL, payload, nil)
	if res.StatusCode != http.StatusConflict {
		t.Fatalf("replay upload status=%d", res.StatusCode)
	}

	res, raw = artifactHTTP(t, http.MethodGet, env.server.URL+"/v1/artifacts/"+created.Artifact.ID.String()+"/download-url", nil, authTenant("a"))
	if res.StatusCode != http.StatusOK {
		t.Fatalf("download-url status=%d body=%s", res.StatusCode, raw)
	}
	var download struct {
		Ref      artifacts.ArtifactRef `json:"ref"`
		Download struct {
			URL string `json:"url"`
		} `json:"download"`
	}
	if err := json.Unmarshal(raw, &download); err != nil {
		t.Fatal(err)
	}
	if download.Ref.URI != created.Artifact.URI {
		t.Fatalf("download ref = %+v", download.Ref)
	}
	downloadURL := env.server.URL + download.Download.URL
	res, raw = artifactHTTP(t, http.MethodGet, downloadURL, nil, nil)
	if res.StatusCode != http.StatusOK || !bytes.Equal(raw, payload) {
		t.Fatalf("download status=%d body=%q", res.StatusCode, raw)
	}
	if res.Header.Get("Content-Type") != "text/plain" || res.Header.Get("Content-Length") != "5" ||
		!strings.HasPrefix(res.Header.Get("Content-Disposition"), `attachment; filename="report.txt"`) ||
		res.Header.Get("Cache-Control") != "private, no-store" ||
		res.Header.Get("X-Content-Type-Options") != "nosniff" {
		t.Fatalf("download headers = %v", res.Header)
	}
	res, raw = artifactHTTP(t, http.MethodHead, downloadURL, nil, nil)
	if res.StatusCode != http.StatusOK || len(raw) != 0 || res.Header.Get("Content-Length") != "5" {
		t.Fatalf("HEAD status=%d len=%d headers=%v", res.StatusCode, len(raw), res.Header)
	}
	// Tampered download token is rejected.
	res, _ = artifactHTTP(t, http.MethodGet, downloadURL+"x", nil, nil)
	if res.StatusCode != http.StatusUnauthorized {
		t.Fatalf("tampered download status=%d", res.StatusCode)
	}
	// Expired tokens are rejected after the configured TTL.
	*env.now = env.now.Add(16 * time.Minute)
	res, _ = artifactHTTP(t, http.MethodGet, downloadURL, nil, nil)
	if res.StatusCode != http.StatusUnauthorized {
		t.Fatalf("expired download status=%d", res.StatusCode)
	}
	// Metadata list/get/delete.
	res, raw = artifactHTTP(t, http.MethodGet, env.server.URL+"/v1/artifacts/"+created.Artifact.ID.String(), nil, authTenant("a"))
	if res.StatusCode != http.StatusOK || !strings.Contains(string(raw), `"state":"uploaded"`) {
		t.Fatalf("get status=%d body=%s", res.StatusCode, raw)
	}
	res, _ = artifactHTTP(t, http.MethodDelete, env.server.URL+"/v1/artifacts/"+created.Artifact.ID.String(), nil, authTenant("a"))
	if res.StatusCode != http.StatusNoContent {
		t.Fatalf("delete status=%d", res.StatusCode)
	}
	res, _ = artifactHTTP(t, http.MethodGet, env.server.URL+"/v1/artifacts/"+created.Artifact.ID.String(), nil, authTenant("a"))
	if res.StatusCode != http.StatusNotFound {
		t.Fatalf("get deleted status=%d", res.StatusCode)
	}

	// Audit logs never contain tokens, storage keys, or artifact bytes.
	logs := env.logs.String()
	storageKey := env.store.items[created.Artifact.ID].StorageKey
	for _, forbidden := range []string{created.Upload.URL, download.Download.URL, storageKey, "hello"} {
		if strings.Contains(logs, forbidden) {
			t.Fatalf("audit log leaked %q: %s", forbidden, logs)
		}
	}
	for _, event := range []string{`"audit_event":"artifact.create"`, `"audit_event":"artifact.upload"`, `"audit_event":"artifact.download_url"`, `"audit_event":"artifact.download"`, `"audit_event":"artifact.delete"`} {
		if !strings.Contains(logs, event) {
			t.Fatalf("audit log missing %s: %s", event, logs)
		}
	}
	res, raw = artifactHTTP(t, http.MethodGet, env.server.URL+"/metrics", nil, nil)
	if res.StatusCode != http.StatusOK || !strings.Contains(string(raw), "vela_artifact_operations_total") {
		t.Fatalf("metrics missing artifact counter status=%d", res.StatusCode)
	}
}

func TestArtifactListPagination(t *testing.T) {
	env := newArtifactAPITestEnv(t)
	var ids []string
	for i := 0; i < 3; i++ {
		*env.now = env.now.Add(time.Second)
		res, raw := artifactHTTP(t, http.MethodPost, env.server.URL+"/v1/artifacts", []byte(`{}`),
			map[string]string{"Authorization": "Bearer tenant-key-a", "Content-Type": "application/json"})
		if res.StatusCode != http.StatusCreated {
			t.Fatalf("create status=%d body=%s", res.StatusCode, raw)
		}
		var created struct {
			Artifact domain.Artifact `json:"artifact"`
		}
		_ = json.Unmarshal(raw, &created)
		ids = append(ids, created.Artifact.ID.String())
	}
	res, raw := artifactHTTP(t, http.MethodGet, env.server.URL+"/v1/artifacts?limit=2", nil, authTenant("a"))
	if res.StatusCode != http.StatusOK {
		t.Fatalf("list status=%d body=%s", res.StatusCode, raw)
	}
	var page struct {
		Items      []artifactView `json:"items"`
		NextCursor *string        `json:"nextCursor"`
	}
	if err := json.Unmarshal(raw, &page); err != nil {
		t.Fatal(err)
	}
	if len(page.Items) != 2 || page.NextCursor == nil {
		t.Fatalf("page = %s", raw)
	}
	if page.Items[0].Ref.URI != page.Items[0].Artifact.URI || page.Items[0].Artifact.ID == uuid.Nil {
		t.Fatalf("page item = %+v", page.Items[0])
	}
	res, raw = artifactHTTP(t, http.MethodGet, env.server.URL+"/v1/artifacts?limit=2&cursor="+*page.NextCursor, nil, authTenant("a"))
	if res.StatusCode != http.StatusOK {
		t.Fatalf("second page status=%d body=%s", res.StatusCode, raw)
	}
	if err := json.Unmarshal(raw, &page); err != nil {
		t.Fatal(err)
	}
	if len(page.Items) != 1 || page.NextCursor != nil {
		t.Fatalf("second page = %s", raw)
	}
	if page.Items[0].Artifact.ID.String() != ids[0] {
		t.Fatalf("oldest item = %s, want %s", page.Items[0].Artifact.ID, ids[0])
	}
	for _, query := range []string{"?limit=0", "?limit=101", "?cursor=bad"} {
		res, _ = artifactHTTP(t, http.MethodGet, env.server.URL+"/v1/artifacts"+query, nil, authTenant("a"))
		if res.StatusCode != http.StatusBadRequest {
			t.Fatalf("invalid query %s status=%d", query, res.StatusCode)
		}
	}
}

func TestArtifactListSourceAndRequestFilters(t *testing.T) {
	env := newArtifactAPITestEnv(t)
	upload, err := env.service.CreateUploadIntent(context.Background(), "tenant-a", "tenant:key", artifacts.CreateInput{})
	if err != nil {
		t.Fatal(err)
	}
	requestID := uuid.New()
	otherRequestID := uuid.New()
	payload := []byte("agent output")
	agent := importArtifactForAPITest(t, env, "tenant-a", requestID, "art_filter", payload)
	other := importArtifactForAPITest(t, env, "tenant-a", otherRequestID, "art_other", payload)
	otherTenant := importArtifactForAPITest(t, env, "tenant-b", requestID, "art_other_tenant", payload)

	tests := []struct {
		name  string
		query string
		ids   []uuid.UUID
	}{
		{name: "agent request", query: "source=agent&requestId=" + requestID.String(), ids: []uuid.UUID{agent.ID}},
		{name: "request only", query: "requestId=" + otherRequestID.String(), ids: []uuid.UUID{other.ID}},
		{name: "uploads", query: "source=upload", ids: []uuid.UUID{upload.Artifact.ID}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			res, raw := artifactHTTP(t, http.MethodGet, env.server.URL+"/v1/artifacts?"+test.query, nil, authTenant("a"))
			if res.StatusCode != http.StatusOK {
				t.Fatalf("status=%d body=%s", res.StatusCode, raw)
			}
			var page struct {
				Items []artifactView `json:"items"`
			}
			if err := json.Unmarshal(raw, &page); err != nil {
				t.Fatal(err)
			}
			if len(page.Items) != len(test.ids) {
				t.Fatalf("items=%s want ids=%v", raw, test.ids)
			}
			for i, id := range test.ids {
				if page.Items[i].Artifact.ID != id {
					t.Fatalf("item %d id=%s want %s", i, page.Items[i].Artifact.ID, id)
				}
			}
		})
	}

	res, raw := artifactHTTP(t, http.MethodGet, env.server.URL+"/v1/artifacts", nil, authTenant("b"))
	if res.StatusCode != http.StatusOK {
		t.Fatalf("tenant-isolated list status=%d body=%s", res.StatusCode, raw)
	}
	var tenantBPage struct {
		Items []artifactView `json:"items"`
	}
	if err := json.Unmarshal(raw, &tenantBPage); err != nil {
		t.Fatal(err)
	}
	if len(tenantBPage.Items) != 1 || tenantBPage.Items[0].Artifact.ID != otherTenant.ID {
		t.Fatalf("tenant-isolated items=%s", raw)
	}
	for _, query := range []string{"source=invalid", "source=", "requestId=invalid"} {
		res, _ = artifactHTTP(t, http.MethodGet, env.server.URL+"/v1/artifacts?"+query, nil, authTenant("a"))
		if res.StatusCode != http.StatusBadRequest {
			t.Fatalf("query %q status=%d", query, res.StatusCode)
		}
	}
}

func importArtifactForAPITest(t *testing.T, env *artifactAPITestEnv, tenantID string, requestID uuid.UUID,
	runtimeID string, payload []byte) domain.Artifact {
	t.Helper()
	digest := sha256.Sum256(payload)
	artifact, err := env.service.ImportAgentArtifact(context.Background(), artifacts.AgentArtifactImportInput{
		TenantID: tenantID, RequestID: requestID, RuntimeArtifactID: runtimeID,
		Name: "report.txt", MediaType: "text/plain", Size: int64(len(payload)),
		Digest: "sha256:" + hex.EncodeToString(digest[:]), Content: bytes.NewReader(payload),
	})
	if err != nil {
		t.Fatal(err)
	}
	return artifact
}

func TestRequestDetailProducedArtifactsUsesPublicationOrder(t *testing.T) {
	env := newArtifactAPITestEnv(t)
	requestID := uuid.New()
	first := importArtifactForAPITest(t, env, "tenant-a", requestID, "art_first", []byte("first"))
	second := importArtifactForAPITest(t, env, "tenant-a", requestID, "art_second", []byte("second"))
	extraneous := importArtifactForAPITest(t, env, "tenant-a", requestID, "art_extraneous", []byte("extraneous"))
	result, err := json.Marshal(map[string]any{
		"status": "done",
		"artifacts": []domain.ArtifactRef{
			{URI: "vela-runtime-artifact:art_second"},
			{URI: "vela-runtime-artifact:art_first"},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	input := json.RawMessage(`[{"uri":"vela-artifact://artifacts/tenant-a/input"}]`)
	env.store.request = domain.Request{
		ID: requestID, TenantID: "tenant-a", Status: "completed", Result: result, Artifacts: input,
		CreatedAt: *env.now, UpdatedAt: *env.now,
	}

	res, raw := artifactHTTP(t, http.MethodGet, env.server.URL+"/v1/requests/"+requestID.String(), nil, authTenant("a"))
	if res.StatusCode != http.StatusOK {
		t.Fatalf("status=%d body=%s", res.StatusCode, raw)
	}
	var response struct {
		Request requestResponse `json:"request"`
	}
	if err := json.Unmarshal(raw, &response); err != nil {
		t.Fatal(err)
	}
	if len(response.Request.ProducedArtifacts) != 2 ||
		response.Request.ProducedArtifacts[0].Artifact.ID != second.ID ||
		response.Request.ProducedArtifacts[1].Artifact.ID != first.ID {
		t.Fatalf("produced artifacts=%+v", response.Request.ProducedArtifacts)
	}
	for _, item := range response.Request.ProducedArtifacts {
		if item.Artifact.ID == extraneous.ID {
			t.Fatalf("extraneous imported row appended to detail: %+v", item)
		}
		if item.Artifact.Source != domain.ArtifactSourceAgent || item.Artifact.RequestID == nil ||
			*item.Artifact.RequestID != requestID || !strings.HasPrefix(item.Ref.URI, "vela-artifact://") {
			t.Fatalf("produced artifact=%+v", item)
		}
		var metadata map[string]any
		artifactJSON, err := json.Marshal(item.Artifact)
		if err != nil {
			t.Fatal(err)
		}
		if err := json.Unmarshal(artifactJSON, &metadata); err != nil {
			t.Fatal(err)
		}
		if _, exposed := metadata["runtimeArtifactId"]; exposed {
			t.Fatalf("runtime artifact id leaked into artifact metadata: %s", artifactJSON)
		}
	}
	if string(response.Request.Artifacts) != string(input) {
		t.Fatalf("input artifacts changed: %s", response.Request.Artifacts)
	}

	env.store.mu.Lock()
	deleting := env.store.items[first.ID]
	deleting.State = domain.ArtifactStateDeleting
	env.store.items[first.ID] = deleting
	env.store.mu.Unlock()
	res, raw = artifactHTTP(t, http.MethodGet, env.server.URL+"/v1/requests/"+requestID.String(), nil, authTenant("a"))
	if res.StatusCode != http.StatusOK || strings.Contains(string(raw), first.ID.String()) {
		t.Fatalf("deleting artifact remained visible: status=%d body=%s", res.StatusCode, raw)
	}
	res, _ = artifactHTTP(t, http.MethodGet, env.server.URL+"/v1/requests/"+requestID.String(), nil, authTenant("b"))
	if res.StatusCode != http.StatusNotFound {
		t.Fatalf("cross-tenant request status=%d", res.StatusCode)
	}

	env.store.mu.Lock()
	env.store.listErr = errors.New("artifact read failed")
	env.store.mu.Unlock()
	res, _ = artifactHTTP(t, http.MethodGet, env.server.URL+"/v1/requests/"+requestID.String(), nil, authTenant("a"))
	if res.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("artifact read failure status=%d", res.StatusCode)
	}
}

func TestAgentArtifactExpiryReturnsGone(t *testing.T) {
	env := newArtifactAPITestEnv(t)
	env.service.AgentArtifactTTL = time.Hour
	artifact := importArtifactForAPITest(t, env, "tenant-a", uuid.New(), "art_expiry", []byte("expiring"))
	*env.now = env.now.Add(2 * time.Hour)
	for _, path := range []string{
		"/v1/artifacts/" + artifact.ID.String(),
		"/v1/artifacts/" + artifact.ID.String() + "/download-url",
	} {
		res, raw := artifactHTTP(t, http.MethodGet, env.server.URL+path, nil, authTenant("a"))
		if res.StatusCode != http.StatusGone || !strings.Contains(string(raw), "artifact has expired") {
			t.Fatalf("path %s status=%d body=%s", path, res.StatusCode, raw)
		}
	}
}

func TestAgentArtifactEmptyMetadataAndDownload(t *testing.T) {
	env := newArtifactAPITestEnv(t)
	env.service.AgentArtifactTTL = time.Hour
	artifact := importArtifactForAPITest(t, env, "tenant-a", uuid.New(), "art_empty", []byte{})
	res, raw := artifactHTTP(t, http.MethodGet, env.server.URL+"/v1/artifacts/"+artifact.ID.String(), nil, authTenant("a"))
	if res.StatusCode != http.StatusOK {
		t.Fatalf("metadata status=%d body=%s", res.StatusCode, raw)
	}
	var metadata artifactView
	if err := json.Unmarshal(raw, &metadata); err != nil {
		t.Fatal(err)
	}
	if metadata.Artifact.Size == nil || *metadata.Artifact.Size != 0 || metadata.Ref.Size == nil || *metadata.Ref.Size != 0 ||
		metadata.Artifact.Digest != "sha256:e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855" {
		t.Fatalf("empty metadata = %s", raw)
	}

	res, raw = artifactHTTP(t, http.MethodGet,
		env.server.URL+"/v1/artifacts/"+artifact.ID.String()+"/download-url", nil, authTenant("a"))
	if res.StatusCode != http.StatusOK {
		t.Fatalf("download-url status=%d body=%s", res.StatusCode, raw)
	}
	var intent struct {
		Download struct {
			URL string `json:"url"`
		} `json:"download"`
	}
	if err := json.Unmarshal(raw, &intent); err != nil {
		t.Fatal(err)
	}
	res, raw = artifactHTTP(t, http.MethodGet, env.server.URL+intent.Download.URL, nil, nil)
	if res.StatusCode != http.StatusOK || res.ContentLength != 0 || len(raw) != 0 {
		t.Fatalf("empty download status=%d length=%d body=%q", res.StatusCode, res.ContentLength, raw)
	}
	*env.now = env.now.Add(2 * time.Hour)
	res, raw = artifactHTTP(t, http.MethodGet, env.server.URL+"/v1/artifacts/"+artifact.ID.String(), nil, authTenant("a"))
	if res.StatusCode != http.StatusGone {
		t.Fatalf("empty artifact TTL status=%d body=%s", res.StatusCode, raw)
	}
}

func findAuditLine(logs string, event, result string) string {
	for _, line := range strings.Split(logs, "\n") {
		if strings.Contains(line, `"audit_event":"`+event+`"`) &&
			strings.Contains(line, `"audit_result":"`+result+`"`) {
			return line
		}
	}
	return ""
}

func TestArtifactFailureAuditsIncludeTenantAndArtifactContext(t *testing.T) {
	env := newArtifactAPITestEnv(t)
	payload := []byte("hello")
	// Valid upload token, but digest mismatch: failure audit must keep token scope.
	body, _ := json.Marshal(map[string]any{"digest": "sha256:" + strings.Repeat("0", 64)})
	res, raw := artifactHTTP(t, http.MethodPost, env.server.URL+"/v1/artifacts", body,
		map[string]string{"Authorization": "Bearer tenant-key-a", "Content-Type": "application/json"})
	if res.StatusCode != http.StatusCreated {
		t.Fatalf("create status=%d body=%s", res.StatusCode, raw)
	}
	var created struct {
		Artifact domain.Artifact `json:"artifact"`
		Upload   struct {
			URL string `json:"url"`
		} `json:"upload"`
	}
	if err := json.Unmarshal(raw, &created); err != nil {
		t.Fatal(err)
	}
	res, _ = artifactHTTP(t, http.MethodPut, env.server.URL+created.Upload.URL, payload, nil)
	if res.StatusCode != http.StatusBadRequest {
		t.Fatalf("digest mismatch status=%d", res.StatusCode)
	}
	line := findAuditLine(env.logs.String(), "artifact.upload", "failure")
	if line == "" || !strings.Contains(line, `"tenant_id":"tenant-a"`) ||
		!strings.Contains(line, `"artifact_id":"`+created.Artifact.ID.String()+`"`) {
		t.Fatalf("upload failure audit missing context: %q\nlogs=%s", line, env.logs.String())
	}

	// Valid download token after delete: failure audit must keep token scope.
	validBody, _ := json.Marshal(map[string]any{"mediaType": "text/plain"})
	res, raw = artifactHTTP(t, http.MethodPost, env.server.URL+"/v1/artifacts", validBody,
		map[string]string{"Authorization": "Bearer tenant-key-a", "Content-Type": "application/json"})
	if res.StatusCode != http.StatusCreated {
		t.Fatalf("create2 status=%d body=%s", res.StatusCode, raw)
	}
	var created2 struct {
		Artifact domain.Artifact `json:"artifact"`
		Upload   struct {
			URL string `json:"url"`
		} `json:"upload"`
	}
	if err := json.Unmarshal(raw, &created2); err != nil {
		t.Fatal(err)
	}
	res, raw = artifactHTTP(t, http.MethodPut, env.server.URL+created2.Upload.URL, payload, nil)
	if res.StatusCode != http.StatusOK {
		t.Fatalf("upload2 status=%d body=%s", res.StatusCode, raw)
	}
	res, raw = artifactHTTP(t, http.MethodGet, env.server.URL+"/v1/artifacts/"+created2.Artifact.ID.String()+"/download-url", nil, authTenant("a"))
	if res.StatusCode != http.StatusOK {
		t.Fatalf("download-url status=%d body=%s", res.StatusCode, raw)
	}
	var download struct {
		Download struct {
			URL string `json:"url"`
		} `json:"download"`
	}
	if err := json.Unmarshal(raw, &download); err != nil {
		t.Fatal(err)
	}
	res, _ = artifactHTTP(t, http.MethodDelete, env.server.URL+"/v1/artifacts/"+created2.Artifact.ID.String(), nil, authTenant("a"))
	if res.StatusCode != http.StatusNoContent {
		t.Fatalf("delete status=%d", res.StatusCode)
	}
	res, _ = artifactHTTP(t, http.MethodGet, env.server.URL+download.Download.URL, nil, nil)
	if res.StatusCode != http.StatusNotFound {
		t.Fatalf("download deleted status=%d", res.StatusCode)
	}
	var downloadLine string
	for _, candidate := range strings.Split(env.logs.String(), "\n") {
		if strings.Contains(candidate, `"audit_event":"artifact.download"`) &&
			strings.Contains(candidate, `"audit_result":"failure"`) &&
			strings.Contains(candidate, `"error":"not_found"`) {
			downloadLine = candidate
		}
	}
	if downloadLine == "" || !strings.Contains(downloadLine, `"tenant_id":"tenant-a"`) ||
		!strings.Contains(downloadLine, `"artifact_id":"`+created2.Artifact.ID.String()+`"`) {
		t.Fatalf("download failure audit missing context: %q\nlogs=%s", downloadLine, env.logs.String())
	}
}

func forgedArtifactToken(version int, expires time.Time) string {
	payload := []byte(`{"v":` + strconv.Itoa(version) +
		`,"op":"put","t":"tenant-a","a":"` + uuid.NewString() +
		`","e":` + strconv.FormatInt(expires.Unix(), 10) + `}`)
	return base64.RawURLEncoding.EncodeToString(payload) + ".bogus-mac"
}

func TestArtifactMissingKeyVersionAndForgedVersionAreGeneric(t *testing.T) {
	env := newArtifactAPITestEnv(t)
	previousRaw := make([]byte, 32)
	previousRaw[0] = 0xAA
	ring3, err := artifacts.ParseKeyRing(testSigningKey(t), hex.EncodeToString(previousRaw), 3)
	if err != nil {
		t.Fatal(err)
	}
	ring1, err := artifacts.ParseKeyRing(testSigningKey(t), "", 1)
	if err != nil {
		t.Fatal(err)
	}
	artifactID := uuid.New()
	expires := env.now.Add(time.Minute)
	oldToken, err := ring1.Sign(artifacts.TokenOpUpload, "tenant-a", artifactID, expires)
	if err != nil {
		t.Fatal(err)
	}
	env.service.Keys = ring3
	// A genuine token whose key version is no longer held is rejected
	// generically; it does not reveal or log the version.
	res, raw := artifactHTTP(t, http.MethodPut, env.server.URL+"/v1/artifacts/upload/"+oldToken, []byte("hello"), nil)
	if res.StatusCode != http.StatusUnauthorized || !strings.Contains(string(raw), "invalid or expired artifact token") {
		t.Fatalf("key version gap status=%d body=%s", res.StatusCode, raw)
	}
	if strings.Contains(string(raw), "key version") || strings.Contains(string(raw), "unavailable") {
		t.Fatalf("key version gap leaked detail: %s", raw)
	}
	line := findAuditLine(env.logs.String(), "artifact.upload", "denied")
	if line == "" || !strings.Contains(line, `"error":"invalid_token"`) || strings.Contains(line, `"key_version"`) {
		t.Fatalf("key version gap audit = %q\nlogs=%s", line, env.logs.String())
	}

	// A forged token with an arbitrary random version produces the same
	// generic response and never writes the attacker-controlled version into
	// audit or warning logs.
	logsBefore := env.logs.String()
	forgedVersion := 987654321
	forged := forgedArtifactToken(forgedVersion, expires)
	res, raw = artifactHTTP(t, http.MethodPut, env.server.URL+"/v1/artifacts/upload/"+forged, []byte("hello"), nil)
	if res.StatusCode != http.StatusUnauthorized || !strings.Contains(string(raw), "invalid or expired artifact token") {
		t.Fatalf("forged random version status=%d body=%s", res.StatusCode, raw)
	}
	newLogs := strings.TrimPrefix(env.logs.String(), logsBefore)
	if strings.Contains(newLogs, strconv.Itoa(forgedVersion)) || strings.Contains(newLogs, `"key_version"`) {
		t.Fatalf("forged version leaked into logs: %s", newLogs)
	}
	if strings.Contains(newLogs, "signing key version unavailable") {
		t.Fatalf("forged version triggered key-version warning: %s", newLogs)
	}
}

func TestArtifactDownloadContentTypeAllowlistAndExpiredRefGuidance(t *testing.T) {
	env := newArtifactAPITestEnv(t)
	// Active content media types are accepted as metadata but download serves
	// a sanitized fallback with nosniff and attachment.
	body, _ := json.Marshal(map[string]any{"name": "page.html", "mediaType": "text/html"})
	res, raw := artifactHTTP(t, http.MethodPost, env.server.URL+"/v1/artifacts", body,
		map[string]string{"Authorization": "Bearer tenant-key-a", "Content-Type": "application/json"})
	if res.StatusCode != http.StatusCreated {
		t.Fatalf("create status=%d body=%s", res.StatusCode, raw)
	}
	var created struct {
		Artifact domain.Artifact `json:"artifact"`
		Upload   struct {
			URL string `json:"url"`
		} `json:"upload"`
	}
	if err := json.Unmarshal(raw, &created); err != nil {
		t.Fatal(err)
	}
	res, raw = artifactHTTP(t, http.MethodPut, env.server.URL+created.Upload.URL, []byte("<script>x</script>"), nil)
	if res.StatusCode != http.StatusOK {
		t.Fatalf("upload status=%d body=%s", res.StatusCode, raw)
	}
	res, raw = artifactHTTP(t, http.MethodGet, env.server.URL+"/v1/artifacts/"+created.Artifact.ID.String()+"/download-url", nil, authTenant("a"))
	if res.StatusCode != http.StatusOK {
		t.Fatalf("download-url status=%d body=%s", res.StatusCode, raw)
	}
	var download struct {
		Download struct {
			URL string `json:"url"`
		} `json:"download"`
	}
	if err := json.Unmarshal(raw, &download); err != nil {
		t.Fatal(err)
	}
	res, raw = artifactHTTP(t, http.MethodGet, env.server.URL+download.Download.URL, nil, nil)
	if res.StatusCode != http.StatusOK {
		t.Fatalf("download status=%d body=%s", res.StatusCode, raw)
	}
	if res.Header.Get("Content-Type") != "application/octet-stream" ||
		res.Header.Get("X-Content-Type-Options") != "nosniff" ||
		!strings.HasPrefix(res.Header.Get("Content-Disposition"), `attachment;`) {
		t.Fatalf("sanitized download headers = %v", res.Header)
	}

	// Expired artifacts still expose metadata/ref shape, but download intent
	// rejects them and their ref must not be used in /input (client guidance).
	pending, err := env.service.CreateUploadIntent(context.Background(), "tenant-a", "key:test", artifacts.CreateInput{})
	if err != nil {
		t.Fatal(err)
	}
	*env.now = env.now.Add(16 * time.Minute)
	res, raw = artifactHTTP(t, http.MethodGet, env.server.URL+"/v1/artifacts/"+pending.Artifact.ID.String(), nil, authTenant("a"))
	if res.StatusCode != http.StatusOK || !strings.Contains(string(raw), `"state":"expired"`) {
		t.Fatalf("expired get status=%d body=%s", res.StatusCode, raw)
	}
	var view artifactView
	if err := json.Unmarshal(raw, &view); err != nil {
		t.Fatal(err)
	}
	if err := artifacts.ValidateArtifactRef(view.Ref); err != nil {
		t.Fatalf("expired ref should still be shape-valid (runtime validates shape only): %v", err)
	}
	res, raw = artifactHTTP(t, http.MethodGet, env.server.URL+"/v1/artifacts/"+pending.Artifact.ID.String()+"/download-url", nil, authTenant("a"))
	if res.StatusCode != http.StatusGone || !strings.Contains(string(raw), "artifact has expired") {
		t.Fatalf("expired download-url status=%d body=%s", res.StatusCode, raw)
	}
}
