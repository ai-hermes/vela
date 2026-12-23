//go:build integration

package integration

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
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/api"
	"github.com/ai-hermes/vela/control-plane/internal/artifacts"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/ai-hermes/vela/control-plane/internal/metrics"
	"github.com/ai-hermes/vela/control-plane/internal/store"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

type artifactIntegrationEnv struct {
	ctx     context.Context
	db      *store.Store
	server  *httptest.Server
	service *artifacts.Service
	logs    *bytes.Buffer
	clock   *time.Time
	root    string
}

func newArtifactIntegrationEnv(t *testing.T, maxBytes int64) *artifactIntegrationEnv {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	t.Cleanup(cancel)
	resetInfrastructure(t, ctx)
	db, err := store.Open(ctx, testDatabaseURL)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(db.Close)
	if err := db.MigrateWithBootstrap(ctx, testBootstrap()); err != nil {
		t.Fatal(err)
	}
	if err := db.CheckSchema(ctx); err != nil {
		t.Fatal(err)
	}
	seedTestAPIKey(t, ctx)
	root := t.TempDir()
	blobs, err := artifacts.NewFileStore(root)
	if err != nil {
		t.Fatal(err)
	}
	ring, err := artifacts.ParseKeyRing(strings.Repeat("ab", 32), "", 1)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC()
	clock := func() time.Time { return now }
	var logs bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logs, nil))
	service := &artifacts.Service{
		Store: db, Blobs: blobs, Keys: ring, MaxBytes: maxBytes,
		URLTTL: 15 * time.Minute, Now: clock,
	}
	server := httptest.NewServer(api.API{
		Store: db, Health: db, AdminToken: adminToken, Prober: fakeProber{},
		EventPollInterval: 10 * time.Millisecond, HeartbeatInterval: time.Hour,
		SessionTTL: time.Hour, Logger: logger, Metrics: metrics.New(), Artifacts: service,
	}.Router())
	t.Cleanup(server.Close)
	return &artifactIntegrationEnv{ctx: ctx, db: db, server: server, service: service, logs: &logs, clock: &now, root: root}
}

func (e *artifactIntegrationEnv) issueTenantKey(t *testing.T, tenant string) string {
	t.Helper()
	call(t, e.server.URL, "POST", "/admin/v1/tenants", adminToken, map[string]string{"id": tenant}, 201, nil)
	var key domain.APIKey
	call(t, e.server.URL, "POST", "/admin/v1/tenants/"+tenant+"/api-keys", adminToken, nil, 201, &key)
	return key.Key
}

type artifactTestResponse struct {
	status  int
	headers http.Header
	body    []byte
}

func artifactIntegrationHTTP(t *testing.T, method, url string, body []byte, headers map[string]string) artifactTestResponse {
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
	return artifactTestResponse{status: res.StatusCode, headers: res.Header.Clone(), body: raw}
}

func bearerTenant(token string) map[string]string {
	return map[string]string{"Authorization": "Bearer " + token}
}

type artifactIntentResponse struct {
	Artifact domain.Artifact       `json:"artifact"`
	Ref      artifacts.ArtifactRef `json:"ref"`
	Upload   struct {
		URL       string    `json:"url"`
		Method    string    `json:"method"`
		ExpiresAt time.Time `json:"expiresAt"`
	} `json:"upload"`
}

func (e *artifactIntegrationEnv) createIntent(t *testing.T, token string, body map[string]any) artifactIntentResponse {
	t.Helper()
	raw, _ := json.Marshal(body)
	res := artifactIntegrationHTTP(t, http.MethodPost, e.server.URL+"/v1/artifacts", raw, map[string]string{
		"Authorization": "Bearer " + token, "Content-Type": "application/json",
	})
	if res.status != http.StatusCreated {
		t.Fatalf("create artifact status=%d body=%s", res.status, res.body)
	}
	var out artifactIntentResponse
	if err := json.Unmarshal(res.body, &out); err != nil {
		t.Fatal(err)
	}
	return out
}

func (e *artifactIntegrationEnv) upload(t *testing.T, uploadPath string, body []byte) artifactTestResponse {
	t.Helper()
	return artifactIntegrationHTTP(t, http.MethodPut, e.server.URL+uploadPath, body, nil)
}

func (e *artifactIntegrationEnv) downloadURL(t *testing.T, token string, id uuid.UUID) string {
	t.Helper()
	res := artifactIntegrationHTTP(t, http.MethodGet,
		e.server.URL+"/v1/artifacts/"+id.String()+"/download-url", nil, bearerTenant(token))
	if res.status != http.StatusOK {
		t.Fatalf("download-url status=%d body=%s", res.status, res.body)
	}
	var out struct {
		Download struct {
			URL string `json:"url"`
		} `json:"download"`
	}
	if err := json.Unmarshal(res.body, &out); err != nil {
		t.Fatal(err)
	}
	return out.Download.URL
}

func TestArtifactPresignedLifecycleAuthCSRFIsolationAndPagination(t *testing.T) {
	env := newArtifactIntegrationEnv(t, 64)
	otherKey := env.issueTenantKey(t, "other")
	payload := []byte("artifact body")
	sum := sha256.Sum256(payload)
	digest := "sha256:" + hex.EncodeToString(sum[:])

	// Admin token/cookie and missing auth are rejected on tenant endpoints.
	raw, _ := json.Marshal(map[string]any{"name": "report.txt", "mediaType": "text/plain", "size": len(payload), "digest": digest})
	res := artifactIntegrationHTTP(t, http.MethodPost, env.server.URL+"/v1/artifacts", raw,
		map[string]string{"Authorization": "Bearer " + adminToken, "Content-Type": "application/json"})
	if res.status != http.StatusUnauthorized {
		t.Fatalf("admin bearer create status=%d body=%s", res.status, res.body)
	}
	res = artifactIntegrationHTTP(t, http.MethodPost, env.server.URL+"/v1/artifacts", raw,
		map[string]string{"Content-Type": "application/json"})
	if res.status != http.StatusUnauthorized {
		t.Fatalf("missing auth create status=%d", res.status)
	}

	// Tenant cookie writes require CSRF; admin cookie cannot call tenant API.
	tenantCookie, tenantLogin := loginTenant(t, env.server.URL, testAPIToken)
	adminCookie, _ := loginAdmin(t, env.server.URL, adminToken)
	cookieOnly := map[string]string{"Cookie": authCookieHeader(tenantCookie)}
	res = artifactIntegrationHTTP(t, http.MethodPost, env.server.URL+"/v1/artifacts", raw,
		map[string]string{"Cookie": authCookieHeader(tenantCookie), "Content-Type": "application/json"})
	if res.status != http.StatusForbidden {
		t.Fatalf("cookie create without csrf status=%d body=%s", res.status, res.body)
	}
	res = artifactIntegrationHTTP(t, http.MethodPost, env.server.URL+"/v1/artifacts", raw,
		map[string]string{"Cookie": authCookieHeader(tenantCookie), "Content-Type": "application/json", "X-CSRF-Token": tenantLogin.CSRFToken})
	if res.status != http.StatusCreated {
		t.Fatalf("cookie create with csrf status=%d body=%s", res.status, res.body)
	}
	var cookieIntent artifactIntentResponse
	if err := json.Unmarshal(res.body, &cookieIntent); err != nil {
		t.Fatal(err)
	}
	res = artifactIntegrationHTTP(t, http.MethodPost, env.server.URL+"/v1/artifacts", raw,
		map[string]string{"Cookie": authCookieHeader(adminCookie), "Content-Type": "application/json"})
	if res.status != http.StatusUnauthorized {
		t.Fatalf("admin cookie create status=%d body=%s", res.status, res.body)
	}
	res = artifactIntegrationHTTP(t, http.MethodDelete, env.server.URL+"/v1/artifacts/"+cookieIntent.Artifact.ID.String(), nil,
		cookieOnly)
	if res.status != http.StatusForbidden {
		t.Fatalf("cookie delete without csrf status=%d body=%s", res.status, res.body)
	}
	res = artifactIntegrationHTTP(t, http.MethodDelete, env.server.URL+"/v1/artifacts/"+cookieIntent.Artifact.ID.String(), nil,
		map[string]string{"Cookie": authCookieHeader(tenantCookie), "X-CSRF-Token": tenantLogin.CSRFToken})
	if res.status != http.StatusNoContent {
		t.Fatalf("cookie delete with csrf status=%d body=%s", res.status, res.body)
	}

	// Validation and declared limits.
	for _, invalid := range []map[string]any{
		{"unknown": true},
		{"size": 0},
		{"size": 65},
		{"digest": "sha256:abc"},
		{"mediaType": "bad"},
		{"name": ""},
	} {
		rawInvalid, _ := json.Marshal(invalid)
		res = artifactIntegrationHTTP(t, http.MethodPost, env.server.URL+"/v1/artifacts", rawInvalid, map[string]string{
			"Authorization": "Bearer " + testAPIToken, "Content-Type": "application/json",
		})
		if res.status != http.StatusBadRequest {
			t.Fatalf("invalid %v status=%d body=%s", invalid, res.status, res.body)
		}
	}

	intent := env.createIntent(t, testAPIToken, map[string]any{
		"name": "report.txt", "mediaType": "text/plain", "size": len(payload), "digest": digest,
	})
	if intent.Artifact.State != domain.ArtifactStatePending || intent.Upload.Method != "PUT" ||
		!strings.HasPrefix(intent.Artifact.URI, "vela-artifact://artifacts/") ||
		strings.Contains(intent.Artifact.URI, intent.Upload.URL) || intent.Ref.URI != intent.Artifact.URI {
		t.Fatalf("intent = %+v", intent)
	}
	// Pending artifact cannot be downloaded; cross-tenant metadata/URL/delete are 404.
	res = artifactIntegrationHTTP(t, http.MethodGet, env.server.URL+"/v1/artifacts/"+intent.Artifact.ID.String()+"/download-url", nil, bearerTenant(testAPIToken))
	if res.status != http.StatusConflict {
		t.Fatalf("pending download-url status=%d body=%s", res.status, res.body)
	}
	for _, method := range []string{http.MethodGet, http.MethodDelete} {
		res = artifactIntegrationHTTP(t, method, env.server.URL+"/v1/artifacts/"+intent.Artifact.ID.String(), nil, bearerTenant(otherKey))
		if res.status != http.StatusNotFound {
			t.Fatalf("cross-tenant %s status=%d", method, res.status)
		}
	}
	res = artifactIntegrationHTTP(t, http.MethodGet, env.server.URL+"/v1/artifacts/"+intent.Artifact.ID.String()+"/download-url", nil, bearerTenant(otherKey))
	if res.status != http.StatusNotFound {
		t.Fatalf("cross-tenant download-url status=%d", res.status)
	}

	// Tampered token, oversize body, digest/size mismatch and empty uploads fail safely.
	res = env.upload(t, intent.Upload.URL+"x", payload)
	if res.status != http.StatusUnauthorized {
		t.Fatalf("tampered upload status=%d", res.status)
	}
	res = env.upload(t, intent.Upload.URL, make([]byte, 65))
	if res.status != http.StatusRequestEntityTooLarge {
		t.Fatalf("oversize upload status=%d body=%s", res.status, res.body)
	}
	wrongDigest := env.createIntent(t, testAPIToken, map[string]any{"digest": "sha256:" + strings.Repeat("0", 64)})
	res = env.upload(t, wrongDigest.Upload.URL, payload)
	if res.status != http.StatusBadRequest {
		t.Fatalf("digest mismatch upload status=%d body=%s", res.status, res.body)
	}
	wrongSize := env.createIntent(t, testAPIToken, map[string]any{"size": len(payload) + 1})
	res = env.upload(t, wrongSize.Upload.URL, payload)
	if res.status != http.StatusBadRequest {
		t.Fatalf("size mismatch upload status=%d body=%s", res.status, res.body)
	}
	emptyIntent := env.createIntent(t, testAPIToken, map[string]any{})
	res = env.upload(t, emptyIntent.Upload.URL, []byte{})
	if res.status != http.StatusBadRequest {
		t.Fatalf("empty upload status=%d body=%s", res.status, res.body)
	}
	for _, id := range []uuid.UUID{wrongDigest.Artifact.ID, wrongSize.Artifact.ID, emptyIntent.Artifact.ID} {
		res = artifactIntegrationHTTP(t, http.MethodGet, env.server.URL+"/v1/artifacts/"+id.String(), nil, bearerTenant(testAPIToken))
		if res.status != http.StatusOK || !strings.Contains(string(res.body), `"state":"pending"`) {
			t.Fatalf("failed upload artifact %s status=%d body=%s", id, res.status, res.body)
		}
	}

	// Successful upload is one-shot.
	res = env.upload(t, intent.Upload.URL, payload)
	if res.status != http.StatusOK {
		t.Fatalf("upload status=%d body=%s", res.status, res.body)
	}
	var uploaded struct {
		Artifact domain.Artifact `json:"artifact"`
	}
	if err := json.Unmarshal(res.body, &uploaded); err != nil {
		t.Fatal(err)
	}
	if uploaded.Artifact.State != domain.ArtifactStateUploaded || uploaded.Artifact.Digest != digest ||
		uploaded.Artifact.Size == nil || *uploaded.Artifact.Size != int64(len(payload)) ||
		uploaded.Artifact.UploadedAt == nil {
		t.Fatalf("uploaded = %+v", uploaded.Artifact)
	}
	res = env.upload(t, intent.Upload.URL, payload)
	if res.status != http.StatusConflict {
		t.Fatalf("replay upload status=%d body=%s", res.status, res.body)
	}

	// Download URL and presigned GET/HEAD with safe headers.
	downloadPath := env.downloadURL(t, testAPIToken, intent.Artifact.ID)
	res = artifactIntegrationHTTP(t, http.MethodGet, env.server.URL+downloadPath, nil, nil)
	if res.status != http.StatusOK || !bytes.Equal(res.body, payload) {
		t.Fatalf("download status=%d body=%q", res.status, res.body)
	}
	if res.headers.Get("Content-Type") != "text/plain" ||
		res.headers.Get("Content-Length") != strconv.Itoa(len(payload)) ||
		!strings.HasPrefix(res.headers.Get("Content-Disposition"), `attachment; filename="report.txt"`) ||
		res.headers.Get("Cache-Control") != "private, no-store" {
		t.Fatalf("download headers = %v", res.headers)
	}
	res = artifactIntegrationHTTP(t, http.MethodHead, env.server.URL+downloadPath, nil, nil)
	if res.status != http.StatusOK || len(res.body) != 0 || res.headers.Get("Content-Length") != strconv.Itoa(len(payload)) {
		t.Fatalf("HEAD status=%d len=%d headers=%v", res.status, len(res.body), res.headers)
	}
	res = artifactIntegrationHTTP(t, http.MethodGet, env.server.URL+downloadPath+"x", nil, nil)
	if res.status != http.StatusUnauthorized {
		t.Fatalf("tampered download status=%d", res.status)
	}
	// Using a download token on the upload route (wrong operation) is rejected.
	res = artifactIntegrationHTTP(t, http.MethodPut, env.server.URL+strings.Replace(downloadPath, "/download/", "/upload/", 1), payload, nil)
	if res.status != http.StatusUnauthorized {
		t.Fatalf("wrong-op token status=%d", res.status)
	}

	// Metadata list pagination, get and idempotent delete.
	var listedIDs []uuid.UUID
	for i := 0; i < 2; i++ {
		*env.clock = env.clock.Add(time.Second)
		extra := env.createIntent(t, testAPIToken, map[string]any{"name": "extra.txt"})
		listedIDs = append(listedIDs, extra.Artifact.ID)
	}
	res = artifactIntegrationHTTP(t, http.MethodGet, env.server.URL+"/v1/artifacts?limit=2", nil, bearerTenant(testAPIToken))
	if res.status != http.StatusOK {
		t.Fatalf("list status=%d body=%s", res.status, res.body)
	}
	var page struct {
		Items []struct {
			Artifact domain.Artifact       `json:"artifact"`
			Ref      artifacts.ArtifactRef `json:"ref"`
		} `json:"items"`
		NextCursor *string `json:"nextCursor"`
	}
	if err := json.Unmarshal(res.body, &page); err != nil {
		t.Fatal(err)
	}
	if len(page.Items) != 2 || page.NextCursor == nil {
		t.Fatalf("list page = %s", res.body)
	}
	res = artifactIntegrationHTTP(t, http.MethodGet, env.server.URL+"/v1/artifacts?limit=5&cursor="+*page.NextCursor, nil, bearerTenant(testAPIToken))
	if err := json.Unmarshal(res.body, &page); err != nil {
		t.Fatal(err)
	}
	if res.status != http.StatusOK || len(page.Items) != 4 || page.NextCursor != nil {
		t.Fatalf("second page status=%d body=%s", res.status, res.body)
	}
	res = artifactIntegrationHTTP(t, http.MethodGet, env.server.URL+"/v1/artifacts/"+intent.Artifact.ID.String(), nil, bearerTenant(testAPIToken))
	if res.status != http.StatusOK || !strings.Contains(string(res.body), `"state":"uploaded"`) {
		t.Fatalf("get metadata status=%d body=%s", res.status, res.body)
	}
	res = artifactIntegrationHTTP(t, http.MethodDelete, env.server.URL+"/v1/artifacts/"+intent.Artifact.ID.String(), nil, bearerTenant(testAPIToken))
	if res.status != http.StatusNoContent {
		t.Fatalf("delete status=%d body=%s", res.status, res.body)
	}
	res = artifactIntegrationHTTP(t, http.MethodDelete, env.server.URL+"/v1/artifacts/"+intent.Artifact.ID.String(), nil, bearerTenant(testAPIToken))
	if res.status != http.StatusNoContent {
		t.Fatalf("idempotent delete status=%d body=%s", res.status, res.body)
	}
	res = artifactIntegrationHTTP(t, http.MethodGet, env.server.URL+"/v1/artifacts/"+intent.Artifact.ID.String(), nil, bearerTenant(testAPIToken))
	if res.status != http.StatusNotFound {
		t.Fatalf("get deleted status=%d", res.status)
	}
	res = artifactIntegrationHTTP(t, http.MethodGet, env.server.URL+"/v1/artifacts/"+intent.Artifact.ID.String()+"/download-url", nil, bearerTenant(testAPIToken))
	if res.status != http.StatusNotFound {
		t.Fatalf("download-url deleted status=%d", res.status)
	}
	res = artifactIntegrationHTTP(t, http.MethodGet, env.server.URL+downloadPath, nil, nil)
	if res.status != http.StatusNotFound {
		t.Fatalf("download deleted status=%d", res.status)
	}

	// Audit/metrics never contain tokens, storage keys or object bytes.
	logs := env.logs.String()
	for _, forbidden := range []string{intent.Upload.URL, downloadPath, "artifact body", "report.txt"} {
		if strings.Contains(logs, forbidden) {
			t.Fatalf("audit log leaked %q: %s", forbidden, logs)
		}
	}
	for _, event := range []string{"artifact.create", "artifact.upload", "artifact.download_url", "artifact.download", "artifact.delete"} {
		if !strings.Contains(logs, `"audit_event":"`+event+`"`) {
			t.Fatalf("audit log missing %s: %s", event, logs)
		}
	}
	res = artifactIntegrationHTTP(t, http.MethodGet, env.server.URL+"/metrics", nil, nil)
	if res.status != http.StatusOK || !strings.Contains(string(res.body), "vela_artifact_operations_total") {
		t.Fatalf("metrics missing artifact counter status=%d", res.status)
	}
	if strings.Contains(string(res.body), intent.Artifact.ID.String()) {
		t.Fatal("artifact id leaked into metrics labels")
	}
}

func TestArtifactUploadConcurrencyExpiryAtomicCleanupAndMissingKey(t *testing.T) {
	env := newArtifactIntegrationEnv(t, 64)
	// Concurrent uploads of one artifact: exactly one wins, one conflicts.
	payload := []byte("concurrent-body")
	intent := env.createIntent(t, testAPIToken, map[string]any{"size": len(payload)})
	var wg sync.WaitGroup
	statuses := make([]int, 2)
	for i := 0; i < 2; i++ {
		wg.Add(1)
		go func(index int) {
			defer wg.Done()
			req, err := http.NewRequest(http.MethodPut, env.server.URL+intent.Upload.URL, bytes.NewReader(payload))
			if err != nil {
				statuses[index] = -1
				return
			}
			res, err := http.DefaultClient.Do(req)
			if err != nil {
				statuses[index] = -1
				return
			}
			res.Body.Close()
			statuses[index] = res.StatusCode
		}(i)
	}
	wg.Wait()
	successes, conflicts := 0, 0
	for _, status := range statuses {
		switch status {
		case http.StatusOK:
			successes++
		case http.StatusConflict:
			conflicts++
		}
	}
	if successes != 1 || conflicts != 1 {
		t.Fatalf("concurrent upload statuses = %v, want one 200 and one 409", statuses)
	}
	res := artifactIntegrationHTTP(t, http.MethodGet, env.server.URL+"/v1/artifacts/"+intent.Artifact.ID.String(), nil, bearerTenant(testAPIToken))
	if res.status != http.StatusOK || !strings.Contains(string(res.body), `"state":"uploaded"`) {
		t.Fatalf("concurrent artifact state status=%d body=%s", res.status, res.body)
	}

	// Upload token expiry (service clock advanced past TTL).
	expiring := env.createIntent(t, testAPIToken, map[string]any{})
	*env.clock = env.clock.Add(16 * time.Minute)
	res = env.upload(t, expiring.Upload.URL, payload)
	if res.status != http.StatusUnauthorized {
		t.Fatalf("expired upload token status=%d body=%s", res.status, res.body)
	}

	// DB-side pending expiry: token remains valid but upload_expires_at is past.
	dbExpiring := env.createIntent(t, testAPIToken, map[string]any{})
	conn, err := pgx.Connect(env.ctx, testDatabaseURL)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(env.ctx)
	if _, err := conn.Exec(env.ctx,
		`UPDATE vela.artifacts SET upload_expires_at = clock_timestamp() - interval '1 minute' WHERE id = $1`,
		dbExpiring.Artifact.ID); err != nil {
		t.Fatal(err)
	}
	res = env.upload(t, dbExpiring.Upload.URL, payload)
	if res.status != http.StatusGone {
		t.Fatalf("db-expired upload status=%d body=%s", res.status, res.body)
	}

	// Failed uploads leave no temporary files in the storage root.
	_ = filepath.Walk(env.root, func(path string, info os.FileInfo, err error) error {
		if err == nil && strings.HasPrefix(info.Name(), ".tmp-") {
			t.Fatalf("temporary upload file left behind: %s", path)
		}
		return nil
	})

	// Download URL expiry returns 401.
	downloadPath := env.downloadURL(t, testAPIToken, intent.Artifact.ID)
	*env.clock = env.clock.Add(16 * time.Minute)
	res = artifactIntegrationHTTP(t, http.MethodGet, env.server.URL+downloadPath, nil, nil)
	if res.status != http.StatusUnauthorized {
		t.Fatalf("expired download token status=%d body=%s", res.status, res.body)
	}

	// Missing signing key: API starts, artifact endpoints fail closed with 503.
	noArtifactServer := httptest.NewServer(api.API{Store: env.db, Health: env.db, AdminToken: adminToken}.Router())
	t.Cleanup(noArtifactServer.Close)
	res = artifactIntegrationHTTP(t, http.MethodGet, noArtifactServer.URL+"/v1/artifacts", nil, bearerTenant(testAPIToken))
	if res.status != http.StatusServiceUnavailable {
		t.Fatalf("missing signing key list status=%d body=%s", res.status, res.body)
	}
	raw, _ := json.Marshal(map[string]any{})
	res = artifactIntegrationHTTP(t, http.MethodPost, noArtifactServer.URL+"/v1/artifacts", raw,
		map[string]string{"Authorization": "Bearer " + testAPIToken, "Content-Type": "application/json"})
	if res.status != http.StatusServiceUnavailable {
		t.Fatalf("missing signing key create status=%d body=%s", res.status, res.body)
	}
	res = artifactIntegrationHTTP(t, http.MethodPut, noArtifactServer.URL+"/v1/artifacts/upload/token", payload, nil)
	if res.status != http.StatusServiceUnavailable {
		t.Fatalf("missing signing key upload status=%d body=%s", res.status, res.body)
	}
}

type failingDeleteBlobs struct {
	artifacts.BlobStore
	failures int
}

func (b *failingDeleteBlobs) Delete(ctx context.Context, key string) error {
	if b.failures > 0 {
		b.failures--
		return artifacts.ErrStorageUnavailable
	}
	return b.BlobStore.Delete(ctx, key)
}

func TestArtifactDeleteFailureRetriesAndLeavesNoOrphan(t *testing.T) {
	env := newArtifactIntegrationEnv(t, 64)
	payload := []byte("delete-retry-body")
	intent := env.createIntent(t, testAPIToken, map[string]any{"name": "retry.txt"})
	res := env.upload(t, intent.Upload.URL, payload)
	if res.status != http.StatusOK {
		t.Fatalf("upload status=%d body=%s", res.status, res.body)
	}
	row, err := env.db.GetArtifact(env.ctx, "integration", intent.Artifact.ID)
	if err != nil {
		t.Fatal(err)
	}
	objectPath := filepath.Join(env.root, filepath.FromSlash(row.StorageKey))
	if _, err := os.Stat(objectPath); err != nil {
		t.Fatalf("uploaded object missing: %v", err)
	}

	blobs := &failingDeleteBlobs{BlobStore: env.service.Blobs, failures: 1}
	env.service.Blobs = blobs
	res = artifactIntegrationHTTP(t, http.MethodDelete, env.server.URL+"/v1/artifacts/"+intent.Artifact.ID.String(), nil, bearerTenant(testAPIToken))
	if res.status != http.StatusNoContent {
		t.Fatalf("delete status=%d body=%s", res.status, res.body)
	}
	row, err = env.db.GetArtifact(env.ctx, "integration", intent.Artifact.ID)
	if err != nil || row.State != domain.ArtifactStateDeleting {
		t.Fatalf("row after failed object delete = %+v err=%v", row, err)
	}
	if _, err := os.Stat(objectPath); err != nil {
		t.Fatalf("object should remain tracked while deleting: %v", err)
	}
	// Maintenance retry removes the object and finalizes the row; no orphan.
	if err := env.service.ReconcileDeleting(env.ctx, 10); err != nil {
		t.Fatal(err)
	}
	row, err = env.db.GetArtifact(env.ctx, "integration", intent.Artifact.ID)
	if err != nil || row.State != domain.ArtifactStateDeleted || row.DeletedAt == nil {
		t.Fatalf("row after reconcile = %+v err=%v", row, err)
	}
	if _, err := os.Stat(objectPath); !os.IsNotExist(err) {
		t.Fatalf("object still present after reconcile: %v", err)
	}
	if err := env.service.ReconcileDeleting(env.ctx, 10); err != nil {
		t.Fatalf("idempotent reconcile: %v", err)
	}
}

type failingUploadCommitStore struct {
	artifacts.Store
	fail bool
}

func (s *failingUploadCommitStore) CompleteArtifactUpload(ctx context.Context, tenantID string, id uuid.UUID,
	actualSize int64, actualDigest string, now time.Time, finalize func() error) (domain.Artifact, error) {
	if s.fail {
		if err := finalize(); err != nil {
			return domain.Artifact{}, err
		}
		return domain.Artifact{}, errors.New("injected upload commit failure")
	}
	return s.Store.CompleteArtifactUpload(ctx, tenantID, id, actualSize, actualDigest, now, finalize)
}

func TestArtifactUploadCommitFailureCleansObjectAndRetries(t *testing.T) {
	env := newArtifactIntegrationEnv(t, 64)
	payload := []byte("commit-retry-body")
	intent := env.createIntent(t, testAPIToken, map[string]any{"name": "commit.txt"})
	row, err := env.db.GetArtifact(env.ctx, "integration", intent.Artifact.ID)
	if err != nil {
		t.Fatal(err)
	}
	objectPath := filepath.Join(env.root, filepath.FromSlash(row.StorageKey))

	wrapper := &failingUploadCommitStore{Store: env.service.Store, fail: true}
	env.service.Store = wrapper
	res := env.upload(t, intent.Upload.URL, payload)
	if res.status != http.StatusServiceUnavailable {
		t.Fatalf("commit failure upload status=%d body=%s", res.status, res.body)
	}
	if _, err := os.Stat(objectPath); !os.IsNotExist(err) {
		t.Fatalf("finalized object left orphaned after commit failure: %v", err)
	}
	row, err = env.db.GetArtifact(env.ctx, "integration", intent.Artifact.ID)
	if err != nil || row.State != domain.ArtifactStatePending {
		t.Fatalf("row after commit failure = %+v err=%v", row, err)
	}
	_ = filepath.Walk(env.root, func(path string, info os.FileInfo, err error) error {
		if err == nil && strings.HasPrefix(info.Name(), ".tmp-") {
			t.Fatalf("temporary upload file left behind: %s", path)
		}
		return nil
	})

	wrapper.fail = false
	res = env.upload(t, intent.Upload.URL, payload)
	if res.status != http.StatusOK {
		t.Fatalf("retry upload status=%d body=%s", res.status, res.body)
	}
	row, err = env.db.GetArtifact(env.ctx, "integration", intent.Artifact.ID)
	if err != nil || row.State != domain.ArtifactStateUploaded {
		t.Fatalf("row after retry = %+v err=%v", row, err)
	}
	if _, err := os.Stat(objectPath); err != nil {
		t.Fatalf("uploaded object missing after retry: %v", err)
	}
}

func TestArtifactInjectedClockPersistsStateTimestamps(t *testing.T) {
	env := newArtifactIntegrationEnv(t, 64)
	fixed := time.Date(2030, 1, 2, 3, 4, 5, 0, time.UTC)
	*env.clock = fixed
	payload := []byte("clock-body")
	intent := env.createIntent(t, testAPIToken, map[string]any{})
	res := env.upload(t, intent.Upload.URL, payload)
	if res.status != http.StatusOK {
		t.Fatalf("upload status=%d body=%s", res.status, res.body)
	}
	row, err := env.db.GetArtifact(env.ctx, "integration", intent.Artifact.ID)
	if err != nil {
		t.Fatal(err)
	}
	if row.State != domain.ArtifactStateUploaded || row.UploadedAt == nil ||
		!row.UploadedAt.Equal(fixed) || !row.UpdatedAt.Equal(fixed) {
		t.Fatalf("store timestamps = uploaded:%v updated:%v, want %s", row.UploadedAt, row.UpdatedAt, fixed)
	}

	pending := env.createIntent(t, testAPIToken, map[string]any{})
	*env.clock = fixed.Add(16 * time.Minute)
	got, err := env.service.Get(env.ctx, "integration", pending.Artifact.ID)
	if err != nil || got.State != domain.ArtifactStateExpired || !got.UpdatedAt.Equal(*env.clock) {
		t.Fatalf("expired artifact = %+v err=%v, want updatedAt %s", got, err, *env.clock)
	}
}
