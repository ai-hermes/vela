//go:build integration

package integration

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/actor"
	"github.com/ai-hermes/vela/control-plane/internal/artifacts"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/ai-hermes/vela/control-plane/internal/store"
	"github.com/ai-hermes/vela/control-plane/internal/worker"
	"github.com/google/uuid"
)

type harvestArtifactRuntime struct {
	content map[string][]byte
}

func (r *harvestArtifactRuntime) Ready(context.Context) error            { return nil }
func (r *harvestArtifactRuntime) ReadyWithoutWake(context.Context) error { return nil }
func (r *harvestArtifactRuntime) Submit(context.Context, string, string, string) (actor.Submission, error) {
	return actor.Submission{}, nil
}
func (r *harvestArtifactRuntime) Query(context.Context, int64) (json.RawMessage, string, error) {
	return nil, "", nil
}
func (r *harvestArtifactRuntime) Capabilities(context.Context) (actor.Capabilities, error) {
	return actor.Capabilities{Features: actor.CapabilitiesFeatures{Artifacts: true}}, nil
}
func (r *harvestArtifactRuntime) ArtifactContent(_ context.Context, _ int64, id string) (actor.ArtifactContent, error) {
	body, ok := r.content[id]
	if !ok {
		return actor.ArtifactContent{}, actor.ErrArtifactContentNotFound
	}
	return actor.ArtifactContent{
		MediaType: "text/plain", Size: int64(len(body)), Body: io.NopCloser(bytes.NewReader(body)),
	}, nil
}

func agentArtifactDigest(payload []byte) string {
	sum := sha256.Sum256(payload)
	return "sha256:" + hex.EncodeToString(sum[:])
}

func agentArtifactRef(id string, payload []byte) domain.ArtifactRef {
	size := int64(len(payload))
	return domain.ArtifactRef{
		URI: "vela-runtime-artifact:" + id, Name: id + ".txt", MediaType: "text/plain",
		Size: &size, Digest: agentArtifactDigest(payload),
	}
}

func newAgentArtifactService(t *testing.T, db *store.Store, root string, ttl time.Duration) (*artifacts.Service, *artifacts.FileStore) {
	t.Helper()
	blobs, err := artifacts.NewFileStore(root)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC()
	service := &artifacts.Service{
		Store: db, Blobs: blobs, MaxBytes: 1 << 20, AgentArtifactTTL: ttl,
		Now: func() time.Time { return now },
	}
	return service, blobs
}

func stageAgentArtifactHarvest(t *testing.T, ctx context.Context, db *store.Store, request domain.Request, refs []domain.ArtifactRef) domain.HarvestClaim {
	t.Helper()
	raw, err := json.Marshal(map[string]any{"status": "done", "artifacts": refs})
	if err != nil {
		t.Fatal(err)
	}
	if err := db.StageRequestSettlement(ctx, domain.SettleRequestInput{
		ID: request.ID, Status: "completed", Result: raw,
	}, time.Minute); err != nil {
		t.Fatal(err)
	}
	claims, err := db.ClaimPendingHarvests(ctx, "agent-artifact-test", time.Minute, 8)
	if err != nil {
		t.Fatal(err)
	}
	if len(claims) != 1 {
		t.Fatalf("claims = %d, want 1", len(claims))
	}
	return claims[0]
}

func runAgentArtifactStep(ctx context.Context, claim domain.HarvestClaim, service *artifacts.Service, runtime actor.Runtime) (string, error) {
	step := worker.NewArtifactImportStep(service, 1<<20)
	return step.Harvest(ctx, worker.HarvestRequest{
		Request: claim.Request, Settlement: claim.Settlement,
		Runtime: func(context.Context) (actor.Runtime, error) { return runtime, nil },
	})
}

func countBlobFiles(t *testing.T, root string) int {
	t.Helper()
	count := 0
	if err := filepath.WalkDir(root, func(path string, entry os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if entry.Type().IsRegular() {
			count++
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	return count
}

func TestAgentArtifactHarvestImportIdempotencyAndConcurrency(t *testing.T) {
	ctx, db, conn := setupNotifyTest(t)
	request := createHarvestRequest(t, ctx, db, conn, "agent-artifacts", "")
	first := []byte("first artifact")
	second := []byte("second artifact")
	runtime := &harvestArtifactRuntime{content: map[string][]byte{
		"art_1": first,
		"art_2": second,
	}}
	root := t.TempDir()
	service, _ := newAgentArtifactService(t, db, root, time.Hour)
	refs := []domain.ArtifactRef{agentArtifactRef("art_1", first), agentArtifactRef("art_2", second)}
	claim := stageAgentArtifactHarvest(t, ctx, db, request, refs)

	result, err := runAgentArtifactStep(ctx, claim, service, runtime)
	if err != nil {
		t.Fatal(err)
	}
	if result != "complete" {
		t.Fatalf("first harvest result = %q", result)
	}
	imported, err := db.ListRequestArtifacts(ctx, request.TenantID, request.ID)
	if err != nil {
		t.Fatal(err)
	}
	if len(imported) != 2 {
		t.Fatalf("imports = %+v", imported)
	}
	ids := map[string]bool{}
	for _, artifact := range imported {
		ids[artifact.RuntimeArtifactID] = true
	}
	if !ids["art_1"] || !ids["art_2"] {
		t.Fatalf("import ids = %v", ids)
	}
	for _, artifact := range imported {
		reader, _, err := service.Blobs.Open(ctx, artifact.StorageKey)
		if err != nil {
			t.Fatal(err)
		}
		body, err := io.ReadAll(reader)
		_ = reader.Close()
		if err != nil {
			t.Fatal(err)
		}
		if expected := runtime.content[artifact.RuntimeArtifactID]; string(body) != string(expected) {
			t.Fatalf("blob %s = %q, want %q", artifact.RuntimeArtifactID, body, expected)
		}
	}
	if count := countBlobFiles(t, root); count != 2 {
		t.Fatalf("blob files = %d, want 2", count)
	}

	// A retry after a lost lease skips both pairs and keeps the same rows.
	if result, err = runAgentArtifactStep(ctx, claim, service, runtime); err != nil {
		t.Fatal(err)
	}
	if result != "complete" {
		t.Fatalf("retry result = %q", result)
	}
	imported, err = db.ListRequestArtifacts(ctx, request.TenantID, request.ID)
	if err != nil {
		t.Fatal(err)
	}
	if len(imported) != 2 || countBlobFiles(t, root) != 2 {
		t.Fatalf("retry changed rows/blobs: %d/%d", len(imported), countBlobFiles(t, root))
	}

	// Two workers claiming the same request concurrently must produce one row
	// and one blob per pair; the loser aborts its staged object.
	request2 := createHarvestRequest(t, ctx, db, conn, "agent-artifacts-concurrent", "")
	claim2 := stageAgentArtifactHarvest(t, ctx, db, request2, refs)
	var wg sync.WaitGroup
	results := make(chan string, 2)
	for i := 0; i < 2; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			value, err := runAgentArtifactStep(ctx, claim2, service, runtime)
			if err != nil {
				t.Error(err)
				return
			}
			results <- value
		}()
	}
	wg.Wait()
	close(results)
	for value := range results {
		if value != "complete" {
			t.Fatalf("concurrent result = %q", value)
		}
	}
	concurrent, err := db.ListRequestArtifacts(ctx, request2.TenantID, request2.ID)
	if err != nil {
		t.Fatal(err)
	}
	if len(concurrent) != 2 {
		t.Fatalf("concurrent imports = %d, want 2", len(concurrent))
	}
	if count := countBlobFiles(t, root); count != 4 {
		t.Fatalf("blob files after concurrency = %d, want 4", count)
	}
}

func TestAgentArtifactHarvestPartialFailureLeavesNoOrphan(t *testing.T) {
	ctx, db, conn := setupNotifyTest(t)
	request := createHarvestRequest(t, ctx, db, conn, "agent-artifacts-partial", "")
	payload := []byte("only artifact")
	runtime := &harvestArtifactRuntime{content: map[string][]byte{"art_ok": payload}}
	root := t.TempDir()
	service, _ := newAgentArtifactService(t, db, root, time.Hour)
	refs := []domain.ArtifactRef{agentArtifactRef("art_missing", payload), agentArtifactRef("art_ok", payload)}
	claim := stageAgentArtifactHarvest(t, ctx, db, request, refs)

	result, err := runAgentArtifactStep(ctx, claim, service, runtime)
	if err != nil {
		t.Fatal(err)
	}
	if result != "partial" {
		t.Fatalf("result = %q, want partial", result)
	}
	imported, err := db.ListRequestArtifacts(ctx, request.TenantID, request.ID)
	if err != nil {
		t.Fatal(err)
	}
	if len(imported) != 1 || imported[0].RuntimeArtifactID != "art_ok" {
		t.Fatalf("imports = %+v", imported)
	}
	if count := countBlobFiles(t, root); count != 1 {
		t.Fatalf("blob files = %d, want 1", count)
	}

	// A digest mismatch must not leave a row or a blob.
	request2 := createHarvestRequest(t, ctx, db, conn, "agent-artifacts-mismatch", "")
	bad := agentArtifactRef("art_bad", []byte("declared"))
	runtime2 := &harvestArtifactRuntime{content: map[string][]byte{"art_bad": []byte("actual")}}
	claim2 := stageAgentArtifactHarvest(t, ctx, db, request2, []domain.ArtifactRef{bad})
	result, err = runAgentArtifactStep(ctx, claim2, service, runtime2)
	if err != nil {
		t.Fatal(err)
	}
	if result != "partial" {
		t.Fatalf("mismatch result = %q", result)
	}
	imported, err = db.ListRequestArtifacts(ctx, request2.TenantID, request2.ID)
	if err != nil {
		t.Fatal(err)
	}
	if len(imported) != 0 || countBlobFiles(t, root) != 1 {
		t.Fatalf("mismatch left rows/blobs: %d/%d", len(imported), countBlobFiles(t, root))
	}
}

func TestAgentArtifactTTLAndDeleteRetry(t *testing.T) {
	ctx, db, conn := setupNotifyTest(t)
	request := createHarvestRequest(t, ctx, db, conn, "agent-artifacts-ttl", "")
	payload := []byte("expiring artifact")
	runtime := &harvestArtifactRuntime{content: map[string][]byte{"art_ttl": payload}}
	root := t.TempDir()
	service, _ := newAgentArtifactService(t, db, root, time.Hour)
	claim := stageAgentArtifactHarvest(t, ctx, db, request, []domain.ArtifactRef{agentArtifactRef("art_ttl", payload)})
	if result, err := runAgentArtifactStep(ctx, claim, service, runtime); err != nil || result != "complete" {
		t.Fatalf("import result = %q err=%v", result, err)
	}
	imported, err := db.ListRequestArtifacts(ctx, request.TenantID, request.ID)
	if err != nil {
		t.Fatal(err)
	}
	if len(imported) != 1 {
		t.Fatalf("imports = %d", len(imported))
	}
	// Request deletion detaches the import without deleting its bytes or TTL.
	if _, err := conn.Exec(ctx, `DELETE FROM vela.agent_requests WHERE id=$1`, request.ID); err != nil {
		t.Fatal(err)
	}
	var detached, hasExpiry bool
	if err := conn.QueryRow(ctx, `SELECT request_id IS NULL, expires_at IS NOT NULL
		FROM vela.artifacts WHERE id=$1`, imported[0].ID).Scan(&detached, &hasExpiry); err != nil {
		t.Fatal(err)
	}
	if !detached || !hasExpiry {
		t.Fatalf("artifact after request deletion detached=%v hasExpiry=%v", detached, hasExpiry)
	}
	// Move the row past its TTL and let maintenance use the existing deleting
	// retry path to remove the object and finalize the row.
	if _, err := conn.Exec(ctx, `UPDATE vela.artifacts
		SET expires_at = now() - interval '1 hour' WHERE id=$1`, imported[0].ID); err != nil {
		t.Fatal(err)
	}
	if err := service.Maintain(ctx); err != nil {
		t.Fatal(err)
	}
	var state string
	if err := conn.QueryRow(ctx, `SELECT state FROM vela.artifacts WHERE id=$1`, imported[0].ID).Scan(&state); err != nil {
		t.Fatal(err)
	}
	if state != domain.ArtifactStateDeleted {
		t.Fatalf("state after TTL cleanup = %s", state)
	}
	if count := countBlobFiles(t, root); count != 0 {
		t.Fatalf("blob files after TTL cleanup = %d", count)
	}

	// A row whose object is already absent still finalizes through the same
	// deleting reconciliation path.
	if _, err := conn.Exec(ctx, `UPDATE vela.artifacts
		SET state='deleting', deleted_at=NULL WHERE id=$1`, imported[0].ID); err != nil {
		t.Fatal(err)
	}
	if err := service.ReconcileDeleting(ctx, 10); err != nil {
		t.Fatal(err)
	}
	if err := conn.QueryRow(ctx, `SELECT state FROM vela.artifacts WHERE id=$1`, imported[0].ID).Scan(&state); err != nil {
		t.Fatal(err)
	}
	if state != domain.ArtifactStateDeleted {
		t.Fatalf("state after delete retry = %s", state)
	}
}

func TestAgentArtifactEmptyImportAndRetry(t *testing.T) {
	ctx, db, conn := setupNotifyTest(t)
	request := createHarvestRequest(t, ctx, db, conn, "agent-artifacts-empty", "")
	runtime := &harvestArtifactRuntime{content: map[string][]byte{"art_empty": {}}}
	root := t.TempDir()
	service, _ := newAgentArtifactService(t, db, root, time.Hour)
	claim := stageAgentArtifactHarvest(t, ctx, db, request,
		[]domain.ArtifactRef{agentArtifactRef("art_empty", nil)})
	if result, err := runAgentArtifactStep(ctx, claim, service, runtime); err != nil || result != "complete" {
		t.Fatalf("empty import result = %q err=%v", result, err)
	}
	imported, err := db.ListRequestArtifacts(ctx, request.TenantID, request.ID)
	if err != nil {
		t.Fatal(err)
	}
	if len(imported) != 1 || imported[0].Size == nil || *imported[0].Size != 0 ||
		imported[0].Digest != agentArtifactDigest(nil) || imported[0].ExpiresAt == nil {
		t.Fatalf("empty imports = %+v", imported)
	}
	reader, size, err := service.Blobs.Open(ctx, imported[0].StorageKey)
	if err != nil {
		t.Fatal(err)
	}
	body, err := io.ReadAll(reader)
	_ = reader.Close()
	if err != nil || size != 0 || len(body) != 0 {
		t.Fatalf("empty blob size=%d body=%q err=%v", size, body, err)
	}
	if result, err := runAgentArtifactStep(ctx, claim, service, runtime); err != nil || result != "complete" {
		t.Fatalf("empty retry result = %q err=%v", result, err)
	}
	if count := countBlobFiles(t, root); count != 1 {
		t.Fatalf("empty retry blob files = %d, want 1", count)
	}

	badRef := agentArtifactRef("art_bad", nil)
	badRef.Digest = agentArtifactDigest([]byte("not empty"))
	requestBad := createHarvestRequest(t, ctx, db, conn, "agent-artifacts-empty-bad-digest", "")
	runtime.content["art_bad"] = nil
	claimBad := stageAgentArtifactHarvest(t, ctx, db, requestBad, []domain.ArtifactRef{badRef})
	if result, err := runAgentArtifactStep(ctx, claimBad, service, runtime); err != nil || result != "partial" {
		t.Fatalf("bad empty digest result = %q err=%v", result, err)
	}
	rejected, err := db.ListRequestArtifacts(ctx, requestBad.TenantID, requestBad.ID)
	if err != nil {
		t.Fatal(err)
	}
	if len(rejected) != 0 || countBlobFiles(t, root) != 1 {
		t.Fatalf("bad empty digest left rows/blobs: %d/%d", len(rejected), countBlobFiles(t, root))
	}

	requestConcurrent := createHarvestRequest(t, ctx, db, conn, "agent-artifacts-empty-concurrent", "")
	claimConcurrent := stageAgentArtifactHarvest(t, ctx, db, requestConcurrent,
		[]domain.ArtifactRef{agentArtifactRef("art_empty", nil)})
	var wg sync.WaitGroup
	results := make(chan string, 2)
	for i := 0; i < 2; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			value, err := runAgentArtifactStep(ctx, claimConcurrent, service, runtime)
			if err != nil {
				t.Error(err)
				return
			}
			results <- value
		}()
	}
	wg.Wait()
	close(results)
	for value := range results {
		if value != "complete" {
			t.Fatalf("concurrent empty import result = %q", value)
		}
	}
	concurrent, err := db.ListRequestArtifacts(ctx, requestConcurrent.TenantID, requestConcurrent.ID)
	if err != nil {
		t.Fatal(err)
	}
	if len(concurrent) != 1 || countBlobFiles(t, root) != 2 {
		t.Fatalf("concurrent empty imports rows/blobs = %d/%d", len(concurrent), countBlobFiles(t, root))
	}
}

func TestAgentArtifactSchemaRejectsInvalidShape(t *testing.T) {
	ctx, _, conn := setupNotifyTest(t)
	insert := func(source string, requestID any, runtimeID any, expiresAt any) error {
		id := uuid.New()
		_, err := conn.Exec(ctx, `INSERT INTO vela.artifacts
			(id, tenant_id, uri, state, storage_key, created_by, upload_expires_at, uploaded_at,
			 source, request_id, runtime_artifact_id, expires_at)
			VALUES ($1, 'integration', $2, 'uploaded', $3, 'request:test', now(), now(),
				$4, $5, $6, $7)`,
			id, "vela-artifact://artifacts/integration/"+id.String(), id.String()+"/key",
			source, requestID, runtimeID, expiresAt)
		return err
	}
	for name, err := range map[string]error{
		"agent without runtime id": insert("agent", nil, nil, time.Now()),
		"agent without expiry":     insert("agent", nil, "art_invalid", nil),
		"upload with request":      insert("upload", uuid.New(), nil, nil),
	} {
		if err == nil {
			t.Fatalf("%s was accepted", name)
		}
	}
	// Request deletion clears request_id while the artifact follows its own TTL.
	if err := insert("agent", nil, "art_without_request", time.Now()); err != nil {
		t.Fatalf("agent artifact without request_id was rejected: %v", err)
	}
	if _, err := conn.Exec(ctx, `DELETE FROM vela.artifacts
		WHERE tenant_id='integration' AND runtime_artifact_id='art_without_request'`); err != nil {
		t.Fatal(err)
	}
}

func TestAgentArtifactEmptySizeMigration(t *testing.T) {
	ctx, _, conn := setupNotifyTest(t)
	insert := func(source string) error {
		id := uuid.New()
		var runtimeID any
		var expiresAt any
		if source == domain.ArtifactSourceAgent {
			runtimeID = "art_empty"
			expiresAt = time.Now().Add(time.Hour)
		}
		_, err := conn.Exec(ctx, `INSERT INTO vela.artifacts
			(id, tenant_id, size, digest, uri, state, storage_key, created_by, upload_expires_at, uploaded_at,
			 source, request_id, runtime_artifact_id, expires_at)
			VALUES ($1, 'integration', 0, $2, $3, 'uploaded', $4, 'request:test', now(), now(),
			 $5, NULL, $6, $7)`,
			id, agentArtifactDigest(nil), "vela-artifact://artifacts/integration/"+id.String(), id.String()+"/key",
			source, runtimeID, expiresAt)
		return err
	}
	if err := insert("agent"); err != nil {
		t.Fatalf("Agent zero-byte row rejected: %v", err)
	}
	if err := insert("upload"); err == nil {
		t.Fatal("tenant upload zero-byte row accepted")
	}
}
