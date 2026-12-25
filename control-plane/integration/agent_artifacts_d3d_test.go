//go:build integration

package integration

import (
	"bytes"
	"context"
	"encoding/json"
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
	"github.com/ai-hermes/vela/control-plane/internal/store"
	"github.com/google/uuid"
)

func importD3DArtifact(t *testing.T, ctx context.Context, service *artifacts.Service,
	requestID uuid.UUID, runtimeID string, payload []byte) domain.Artifact {
	t.Helper()
	artifact, err := service.ImportAgentArtifact(ctx, artifacts.AgentArtifactImportInput{
		TenantID: "integration", RequestID: requestID, RuntimeArtifactID: runtimeID,
		Name: runtimeID + ".txt", MediaType: "text/plain", Size: int64(len(payload)),
		Digest: agentArtifactDigest(payload), Content: bytes.NewReader(payload),
	})
	if err != nil {
		t.Fatal(err)
	}
	return artifact
}

func newD3DArtifactService(t *testing.T, db *store.Store) *artifacts.Service {
	t.Helper()
	service, _ := newAgentArtifactService(t, db, t.TempDir(), time.Hour)
	keys, err := artifacts.NewKeyRing([]byte("0123456789abcdef0123456789abcdef"), 1, nil, 0)
	if err != nil {
		t.Fatal(err)
	}
	service.Keys = keys
	return service
}

func settleD3DRequest(t *testing.T, ctx context.Context, db *store.Store, requestID uuid.UUID, result string) {
	t.Helper()
	if err := db.SettleRequest(ctx, domain.SettleRequestInput{
		ID: requestID, Status: "completed", Result: json.RawMessage(result),
	}); err != nil {
		t.Fatal(err)
	}
}

func d3dResult(runtimeIDs ...string) string {
	refs := make([]string, 0, len(runtimeIDs))
	for _, id := range runtimeIDs {
		refs = append(refs, `{"uri":"vela-runtime-artifact:`+id+`"}`)
	}
	return `{"status":"done","answer":"ok","artifacts":[` + strings.Join(refs, ",") + `]}`
}
func TestAgentArtifactSettlementSnapshotSurvivesDeletion(t *testing.T) {
	ctx, db, conn := setupNotifyTest(t)
	request := createHarvestRequest(t, ctx, db, conn, "d3d-snapshot-delete", "")
	service := newD3DArtifactService(t, db)
	// Import in reverse publication order: ordering must come from the result.
	second := importD3DArtifact(t, ctx, service, request.ID, "art_second", []byte("second"))
	first := importD3DArtifact(t, ctx, service, request.ID, "art_first", []byte("first"))
	settleD3DRequest(t, ctx, db, request.ID, d3dResult("art_first", "art_second"))

	snapshot, err := db.GetRequestProducedArtifacts(ctx, "integration", request.ID)
	if err != nil {
		t.Fatal(err)
	}
	var items []domain.ProducedArtifact
	if err := json.Unmarshal(snapshot, &items); err != nil {
		t.Fatalf("snapshot = %s err=%v", snapshot, err)
	}
	if len(items) != 2 || items[0].Artifact.ID != first.ID || items[1].Artifact.ID != second.ID {
		t.Fatalf("snapshot order/items = %+v", items)
	}
	if strings.Contains(string(snapshot), "vela-runtime-artifact:") {
		t.Fatalf("runtime-local ref leaked into snapshot: %s", snapshot)
	}

	if _, _, err := service.Delete(ctx, "integration", first.ID); err != nil {
		t.Fatal(err)
	}
	snapshotAfter, err := db.GetRequestProducedArtifacts(ctx, "integration", request.ID)
	if err != nil {
		t.Fatal(err)
	}
	if string(snapshotAfter) != string(snapshot) {
		t.Fatalf("snapshot changed after deletion: before=%s after=%s", snapshot, snapshotAfter)
	}
	live, err := db.ListRequestArtifacts(ctx, "integration", request.ID)
	if err != nil || len(live) != 1 || live[0].ID != second.ID {
		t.Fatalf("live artifacts after deletion = %+v err=%v", live, err)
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
	if len(detail.Request.ProducedArtifacts) != 1 || detail.Request.ProducedArtifacts[0].Artifact.ID != second.ID {
		t.Fatalf("detail produced artifacts after deletion = %+v", detail.Request.ProducedArtifacts)
	}

}

func TestAgentArtifactSettlementSnapshotSurvivesExpiry(t *testing.T) {
	ctx, db, conn := setupNotifyTest(t)
	request := createHarvestRequest(t, ctx, db, conn, "d3d-snapshot-expiry", "")
	service := newD3DArtifactService(t, db)
	artifact := importD3DArtifact(t, ctx, service, request.ID, "art_expiring", []byte("expiring"))
	settleD3DRequest(t, ctx, db, request.ID, d3dResult("art_expiring"))
	snapshot, err := db.GetRequestProducedArtifacts(ctx, "integration", request.ID)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := conn.Exec(ctx, `UPDATE vela.artifacts
		SET expires_at=clock_timestamp()-interval '1 second' WHERE id=$1`, artifact.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := service.SweepExpiredAgentArtifacts(ctx, 10); err != nil {
		t.Fatal(err)
	}
	snapshotAfter, err := db.GetRequestProducedArtifacts(ctx, "integration", request.ID)
	if err != nil {
		t.Fatal(err)
	}
	if string(snapshotAfter) != string(snapshot) {
		t.Fatalf("snapshot changed after expiry: before=%s after=%s", snapshot, snapshotAfter)
	}
	live, err := db.ListRequestArtifacts(ctx, "integration", request.ID)
	if err != nil || len(live) != 0 {
		t.Fatalf("live artifacts after expiry = %+v err=%v", live, err)
	}
}

func TestSubagentImportedArtifactsReachParentAndSurviveReplay(t *testing.T) {
	ctx, db, conn := setupNotifyTest(t)
	server := newConfigRevisionServer(t, ctx, db, nil, nil)
	agentA := register(t, server.URL, "integration", "d3d-subagent-a")
	agentB := register(t, server.URL, "integration", "d3d-subagent-b")
	activateSubagentAliases(t, server.URL, agentA.Agent.ID, "rev-a",
		map[string]uuid.UUID{"worker": agentB.Agent.ID})
	parent := createSubagentParent(t, ctx, db, conn, agentA.Agent.ID, "d3d-subagent-parent", "default", 700)
	inbound := []map[string]any{{"uri": "vela-artifact://artifacts/inbound/input", "name": "input.txt"}}
	observePending(t, ctx, db, conn, parent.ID, 700,
		subagentPendingWithArtifacts("p-d3d-artifacts", "worker", "produce artifacts", inbound))
	wait := loadSubagentWaitByPending(t, ctx, conn, parent.ID, "p-d3d-artifacts")
	childID := wait.ChildRequestID.UUID
	admitSubagentChild(t, ctx, conn, childID, 701)

	service := newD3DArtifactService(t, db)
	second := importD3DArtifact(t, ctx, service, childID, "art_second", []byte("second"))
	first := importD3DArtifact(t, ctx, service, childID, "art_first", []byte("first"))
	settleD3DRequest(t, ctx, db, childID, d3dResult("art_first", "art_second"))

	parentWait := loadSubagentWaitByPending(t, ctx, conn, parent.ID, "p-d3d-artifacts")
	if parentWait.State != "resolved" || parentWait.ResolutionKind.String != "result" {
		t.Fatalf("parent wait = %+v", parentWait)
	}
	var payload struct {
		Artifacts []domain.ArtifactRef `json:"artifacts"`
	}
	if err := json.Unmarshal(parentWait.Resolution, &payload); err != nil {
		t.Fatal(err)
	}
	if len(payload.Artifacts) != 2 || payload.Artifacts[0].URI != first.URI || payload.Artifacts[1].URI != second.URI {
		t.Fatalf("parent artifacts = %+v", payload.Artifacts)
	}
	resolution := string(parentWait.Resolution)
	if strings.Contains(resolution, "vela-runtime-artifact:") || strings.Contains(resolution, "inbound/input") {
		t.Fatalf("parent resolution leaked runtime-local or inbound refs: %s", resolution)
	}

	if _, _, err := service.Delete(ctx, "integration", first.ID); err != nil {
		t.Fatal(err)
	}
	parentWaitAfter := loadSubagentWaitByPending(t, ctx, conn, parent.ID, "p-d3d-artifacts")
	if string(parentWaitAfter.Resolution) != resolution {
		t.Fatalf("stored parent resolution changed after artifact deletion: %s", parentWaitAfter.Resolution)
	}
	// Replay reads the stored resolution, so the deleted artifact ref is
	// still delivered to the parent runtime.
	replayed := ""
	handler := &scriptedResolutionHandler{onDeliver: func(_ context.Context, wait domain.RequestWait, _ domain.Request) error {
		replayed = string(wait.Resolution)
		return nil
	}}
	storedWait, err := db.GetWait(ctx, parentWait.ID)
	if err != nil {
		t.Fatal(err)
	}
	if err := handler.Deliver(ctx, storedWait, parent); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(replayed, first.URI) {
		t.Fatalf("replayed parent resolution lost deleted ref: %s", replayed)
	}
}

func getD3DJSON(t *testing.T, url string, target any) {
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
	body, err := io.ReadAll(response.Body)
	if err != nil {
		t.Fatal(err)
	}
	if response.StatusCode != http.StatusOK {
		t.Fatalf("GET %s status=%d body=%s", url, response.StatusCode, body)
	}
	if err := json.Unmarshal(body, target); err != nil {
		t.Fatalf("decode %s: %v", body, err)
	}
}
