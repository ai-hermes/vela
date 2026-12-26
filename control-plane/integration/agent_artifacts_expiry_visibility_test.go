//go:build integration

package integration

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/api"
	"github.com/ai-hermes/vela/control-plane/internal/artifacts"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/ai-hermes/vela/control-plane/internal/metrics"
	"github.com/google/uuid"
)

func TestAgentArtifactLiveQueriesAndPerIDExpiryBeforeAfterSweep(t *testing.T) {
	ctx, db, conn := setupNotifyTest(t)
	request := createHarvestRequest(t, ctx, db, conn, "agent-artifacts-expiry-visibility", "")
	now := time.Now().UTC()
	service := newD3DArtifactService(t, db)
	service.Now = func() time.Time { return now }
	expiring := importD3DArtifact(t, ctx, service, request.ID, "art_expiring", []byte("expiring"))
	service.AgentArtifactTTL = 0
	noTTL := importD3DArtifact(t, ctx, service, request.ID, "art_no_ttl", []byte("no ttl"))
	service.AgentArtifactTTL = time.Hour

	intent, err := service.CreateUploadIntent(ctx, "integration", "key:test", artifacts.CreateInput{
		Name: stringPtr("upload.txt"), MediaType: stringPtr("text/plain"),
	})
	if err != nil {
		t.Fatal(err)
	}
	uploadToken := strings.TrimPrefix(intent.URL, "/v1/artifacts/upload/")
	uploaded, err := service.Upload(ctx, uploadToken, strings.NewReader("upload"), 6)
	if err != nil {
		t.Fatal(err)
	}
	beforeExpiry, err := service.DownloadIntent(ctx, "integration", expiring.ID)
	if err != nil {
		t.Fatal(err)
	}

	// Expire the row without running maintenance, so list queries must apply
	// the expiry boundary themselves.
	if _, err := conn.Exec(ctx, `UPDATE vela.artifacts
		SET expires_at=$1 WHERE id=$2`, now.Add(-time.Second), expiring.ID); err != nil {
		t.Fatal(err)
	}

	rows, err := db.ListRequestArtifacts(ctx, "integration", request.ID)
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 1 || rows[0].ID != noTTL.ID {
		t.Fatalf("live request artifacts = %+v, want no-TTL row only", rows)
	}

	server := httptest.NewServer(api.API{Store: db, Artifacts: service, Metrics: metrics.New()}.Router())
	defer server.Close()
	var detail struct {
		Request struct {
			ProducedArtifacts []struct {
				Artifact domain.Artifact `json:"artifact"`
			} `json:"producedArtifacts"`
		} `json:"request"`
	}
	getD3DJSON(t, server.URL+"/v1/requests/"+request.ID.String(), &detail)
	if len(detail.Request.ProducedArtifacts) != 1 ||
		detail.Request.ProducedArtifacts[0].Artifact.ID != noTTL.ID {
		t.Fatalf("detail produced artifacts = %+v, want no-TTL row only", detail.Request.ProducedArtifacts)
	}

	var list struct {
		Items []struct {
			Artifact domain.Artifact `json:"artifact"`
		} `json:"items"`
	}
	getD3DJSON(t, server.URL+"/v1/artifacts?source=agent&requestId="+request.ID.String(), &list)
	if len(list.Items) != 1 || list.Items[0].Artifact.ID != noTTL.ID {
		t.Fatalf("agent list = %+v, want no-TTL row only", list.Items)
	}
	var uploadList struct {
		Items []struct {
			Artifact domain.Artifact `json:"artifact"`
		} `json:"items"`
	}
	getD3DJSON(t, server.URL+"/v1/artifacts?source=upload", &uploadList)
	if len(uploadList.Items) != 1 || uploadList.Items[0].Artifact.ID != uploaded.ID {
		t.Fatalf("tenant upload list = %+v", uploadList.Items)
	}

	if status := getD3DStatus(t, server.URL+"/v1/artifacts/"+expiring.ID.String()); status != http.StatusGone {
		t.Fatalf("expired metadata status = %d, want 410", status)
	}
	if status := getD3DStatus(t, server.URL+"/v1/artifacts/"+expiring.ID.String()+"/download-url"); status != http.StatusGone {
		t.Fatalf("expired download-url status = %d, want 410", status)
	}
	token := strings.TrimPrefix(beforeExpiry.URL, "/v1/artifacts/download/")
	if _, _, _, err := service.OpenDownload(ctx, token); !errors.Is(err, domain.ErrArtifactExpired) {
		t.Fatalf("open expired download before sweep = %v, want expired", err)
	}

	// The TTL sweeper can leave a row deleting when object removal retries.
	// Metadata and download must still answer 410 rather than 404.
	if _, err := conn.Exec(ctx, `UPDATE vela.artifacts
		SET state='deleting', updated_at=$1 WHERE id=$2`, now, expiring.ID); err != nil {
		t.Fatal(err)
	}
	if status := getD3DStatus(t, server.URL+"/v1/artifacts/"+expiring.ID.String()); status != http.StatusGone {
		t.Fatalf("expired deleting metadata status = %d, want 410", status)
	}
	if status := getD3DStatus(t, server.URL+"/v1/artifacts/"+expiring.ID.String()+"/download-url"); status != http.StatusGone {
		t.Fatalf("expired deleting download-url status = %d, want 410", status)
	}
	if _, _, _, err := service.OpenDownload(ctx, token); !errors.Is(err, domain.ErrArtifactExpired) {
		t.Fatalf("open expired deleting download = %v, want expired", err)
	}

	if err := service.Maintain(ctx); err != nil {
		t.Fatal(err)
	}
	deleted, err := db.GetArtifact(ctx, "integration", expiring.ID)
	if err != nil || deleted.State != domain.ArtifactStateDeleted {
		t.Fatalf("expired row after sweep = %+v err=%v", deleted, err)
	}
	if status := getD3DStatus(t, server.URL+"/v1/artifacts/"+expiring.ID.String()); status != http.StatusGone {
		t.Fatalf("expired metadata status after sweep = %d, want 410", status)
	}
	if status := getD3DStatus(t, server.URL+"/v1/artifacts/"+expiring.ID.String()+"/download-url"); status != http.StatusGone {
		t.Fatalf("expired download-url status after sweep = %d, want 410", status)
	}
	if _, _, _, err := service.OpenDownload(ctx, token); !errors.Is(err, domain.ErrArtifactExpired) {
		t.Fatalf("open expired download after sweep = %v, want expired", err)
	}

	if _, err := service.DownloadIntent(ctx, "integration", noTTL.ID); err != nil {
		t.Fatalf("no-TTL download after sweep: %v", err)
	}
	if _, err := service.Get(ctx, "integration", uploaded.ID); err != nil {
		t.Fatalf("tenant upload metadata after sweep: %v", err)
	}
	if _, err := service.DownloadIntent(ctx, "integration", uploaded.ID); err != nil {
		t.Fatalf("tenant upload download after sweep: %v", err)
	}
}

func TestAgentArtifactExplicitDeleteBeforeExpiryKeepsNotFound(t *testing.T) {
	ctx, db, conn := setupNotifyTest(t)
	request := createHarvestRequest(t, ctx, db, conn, "agent-artifacts-explicit-delete", "")
	now := time.Now().UTC()
	service := newD3DArtifactService(t, db)
	service.Now = func() time.Time { return now }
	artifact := importD3DArtifact(t, ctx, service, request.ID, "art_deleted_early", []byte("deleted"))
	if _, _, err := service.Delete(ctx, "integration", artifact.ID); err != nil {
		t.Fatal(err)
	}

	now = now.Add(2 * time.Hour)
	if _, err := service.Get(ctx, "integration", artifact.ID); !errors.Is(err, domain.ErrArtifactNotFound) {
		t.Fatalf("get after pre-expiry delete = %v, want not found", err)
	}
	if _, err := service.DownloadIntent(ctx, "integration", artifact.ID); !errors.Is(err, domain.ErrArtifactNotFound) {
		t.Fatalf("download after pre-expiry delete = %v, want not found", err)
	}
	server := httptest.NewServer(api.API{Store: db, Artifacts: service, Metrics: metrics.New()}.Router())
	defer server.Close()
	if status := getD3DStatus(t, server.URL+"/v1/artifacts/"+artifact.ID.String()); status != http.StatusNotFound {
		t.Fatalf("pre-expiry deleted metadata status = %d, want 404", status)
	}
	if status := getD3DStatus(t, server.URL+"/v1/artifacts/"+artifact.ID.String()+"/download-url"); status != http.StatusNotFound {
		t.Fatalf("pre-expiry deleted download-url status = %d, want 404", status)
	}
}

func TestAgentArtifactSettlementAndParentExcludeAlreadyExpiredRows(t *testing.T) {
	ctx, db, conn := setupNotifyTest(t)
	server := newConfigRevisionServer(t, ctx, db, nil, nil)
	agentA := register(t, server.URL, "integration", "d3d-expiry-subagent-a")
	agentB := register(t, server.URL, "integration", "d3d-expiry-subagent-b")
	activateSubagentAliases(t, server.URL, agentA.Agent.ID, "rev-a",
		map[string]uuid.UUID{"worker": agentB.Agent.ID})
	parent := createSubagentParent(t, ctx, db, conn, agentA.Agent.ID, "d3d-expiry-parent", "default", 700)
	inbound := []map[string]any{{"uri": "vela-artifact://artifacts/inbound/input", "name": "input.txt"}}
	observePending(t, ctx, db, conn, parent.ID, 700,
		subagentPendingWithArtifacts("p-d3d-expiry", "worker", "produce artifacts", inbound))
	wait := loadSubagentWaitByPending(t, ctx, conn, parent.ID, "p-d3d-expiry")
	childID := wait.ChildRequestID.UUID
	admitSubagentChild(t, ctx, conn, childID, 701)

	now := time.Now().UTC()
	service := newD3DArtifactService(t, db)
	service.Now = func() time.Time { return now }
	expiring := importD3DArtifact(t, ctx, service, childID, "art_expiring", []byte("expiring"))
	service.AgentArtifactTTL = 0
	noTTL := importD3DArtifact(t, ctx, service, childID, "art_no_ttl", []byte("no ttl"))
	service.AgentArtifactTTL = time.Hour
	if _, err := conn.Exec(ctx, `UPDATE vela.artifacts
		SET expires_at=$1 WHERE id=$2`, now.Add(-time.Second), expiring.ID); err != nil {
		t.Fatal(err)
	}

	settleD3DRequest(t, ctx, db, childID, d3dResult("art_expiring", "art_no_ttl"))
	snapshot, err := db.GetRequestProducedArtifacts(ctx, "integration", childID)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(snapshot), noTTL.URI) || strings.Contains(string(snapshot), expiring.URI) {
		t.Fatalf("settlement snapshot = %s, want no-TTL ref only", snapshot)
	}

	parentWait := loadSubagentWaitByPending(t, ctx, conn, parent.ID, "p-d3d-expiry")
	var resolution struct {
		Artifacts []domain.ArtifactRef `json:"artifacts"`
	}
	if err := json.Unmarshal(parentWait.Resolution, &resolution); err != nil {
		t.Fatal(err)
	}
	if len(resolution.Artifacts) != 1 || resolution.Artifacts[0].URI != noTTL.URI {
		t.Fatalf("parent resolution artifacts = %+v, want no-TTL ref only", resolution.Artifacts)
	}
}

func getD3DStatus(t *testing.T, url string) int {
	t.Helper()
	request, err := http.NewRequest(http.MethodGet, url, nil)
	if err != nil {
		t.Fatal(err)
	}
	request.Header.Set("Authorization", "Bearer "+testAPIToken)
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	_, _ = io.Copy(io.Discard, response.Body)
	return response.StatusCode
}
