package api

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/artifacts"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/ai-hermes/vela/control-plane/internal/metrics"
	"github.com/google/uuid"
)

type artifactAPIStore struct {
	RequestStore
	mu    sync.Mutex
	items map[uuid.UUID]domain.Artifact
	order []uuid.UUID
	now   func() time.Time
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

func (s *artifactAPIStore) ListArtifacts(_ context.Context, tenantID string, cursorTime *time.Time, cursorID *uuid.UUID, limit int) ([]domain.Artifact, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	result := []domain.Artifact{}
	for i := len(s.order) - 1; i >= 0; i-- {
		artifact := s.items[s.order[i]]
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

func (s *artifactAPIStore) ExpirePendingArtifacts(_ context.Context, tenantID string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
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

func (s *artifactAPIStore) CompleteArtifactUpload(_ context.Context, tenantID string, id uuid.UUID,
	actualSize int64, actualDigest string, finalize func() error) (domain.Artifact, error) {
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

func (s *artifactAPIStore) MarkArtifactDeleted(_ context.Context, tenantID string, id uuid.UUID) (domain.Artifact, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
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

type artifactAPITestEnv struct {
	server *httptest.Server
	store  *artifactAPIStore
	logs   *bytes.Buffer
	now    *time.Time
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
	api := API{
		Store: store, AdminToken: strings.Repeat("z", 32), Logger: logger,
		Metrics: metrics.New(),
		Artifacts: &artifacts.Service{
			Store: store, Blobs: artifacts.NewMemoryBlobStore(), Keys: ring,
			MaxBytes: 1024, URLTTL: 15 * time.Minute, Now: clock,
		},
	}
	server := httptest.NewServer(api.Router())
	t.Cleanup(server.Close)
	return &artifactAPITestEnv{server: server, store: store, logs: &logs, now: &now}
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
		Artifact domain.Artifact `json:"artifact"`
		Upload   struct {
			URL string `json:"url"`
		} `json:"upload"`
	}
	if err := json.Unmarshal(raw, &created); err != nil {
		t.Fatal(err)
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
		Artifact domain.Artifact `json:"artifact"`
	}
	if err := json.Unmarshal(raw, &uploaded); err != nil {
		t.Fatal(err)
	}
	if uploaded.Artifact.State != domain.ArtifactStateUploaded || uploaded.Artifact.Digest != digest {
		t.Fatalf("uploaded = %+v", uploaded.Artifact)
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
		Download struct {
			URL string `json:"url"`
		} `json:"download"`
	}
	if err := json.Unmarshal(raw, &download); err != nil {
		t.Fatal(err)
	}
	downloadURL := env.server.URL + download.Download.URL
	res, raw = artifactHTTP(t, http.MethodGet, downloadURL, nil, nil)
	if res.StatusCode != http.StatusOK || !bytes.Equal(raw, payload) {
		t.Fatalf("download status=%d body=%q", res.StatusCode, raw)
	}
	if res.Header.Get("Content-Type") != "text/plain" || res.Header.Get("Content-Length") != "5" ||
		!strings.HasPrefix(res.Header.Get("Content-Disposition"), `attachment; filename="report.txt"`) ||
		res.Header.Get("Cache-Control") != "private, no-store" {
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
		Items      []domain.Artifact `json:"items"`
		NextCursor *string           `json:"nextCursor"`
	}
	if err := json.Unmarshal(raw, &page); err != nil {
		t.Fatal(err)
	}
	if len(page.Items) != 2 || page.NextCursor == nil {
		t.Fatalf("page = %s", raw)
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
	if page.Items[0].ID.String() != ids[0] {
		t.Fatalf("oldest item = %s, want %s", page.Items[0].ID, ids[0])
	}
	for _, query := range []string{"?limit=0", "?limit=101", "?cursor=bad"} {
		res, _ = artifactHTTP(t, http.MethodGet, env.server.URL+"/v1/artifacts"+query, nil, authTenant("a"))
		if res.StatusCode != http.StatusBadRequest {
			t.Fatalf("invalid query %s status=%d", query, res.StatusCode)
		}
	}
}
