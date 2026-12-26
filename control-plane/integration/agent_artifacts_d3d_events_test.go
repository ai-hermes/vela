//go:build integration

package integration

import (
	"bytes"
	"encoding/json"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/ai-hermes/vela/control-plane/internal/api"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/ai-hermes/vela/control-plane/internal/metrics"
)

func TestCallbackCompletedPayloadUsesSettlementSnapshot(t *testing.T) {
	ctx, db, conn := setupNotifyTest(t)
	endpoint := createStoreCallbackEndpoint(t, ctx, db, testPolicyKeyRing(t, 1, 0, 1),
		"https://hooks.example.com/d3d", "secret", 1000, []string{"request.completed"})
	request := createHarvestRequest(t, ctx, db, conn, "d3d-callback", endpoint.URL)
	service := newD3DArtifactService(t, db)
	second := importD3DArtifact(t, ctx, service, request.ID, "art_second", []byte("second"))
	first := importD3DArtifact(t, ctx, service, request.ID, "art_first", []byte("first"))
	settleD3DRequest(t, ctx, db, request.ID, d3dResult("art_first", "art_second"))

	var payloadRaw []byte
	if err := conn.QueryRow(ctx, `SELECT payload FROM vela.callback_deliveries
		WHERE request_id=$1 AND event='request.completed'`, request.ID).Scan(&payloadRaw); err != nil {
		t.Fatal(err)
	}
	var payload struct {
		Request struct {
			ProducedArtifacts []domain.ProducedArtifact `json:"producedArtifacts"`
		} `json:"request"`
	}
	if err := json.Unmarshal(payloadRaw, &payload); err != nil {
		t.Fatal(err)
	}
	if len(payload.Request.ProducedArtifacts) != 2 ||
		payload.Request.ProducedArtifacts[0].Artifact.ID != first.ID ||
		payload.Request.ProducedArtifacts[1].Artifact.ID != second.ID {
		t.Fatalf("callback produced artifacts = %+v", payload.Request.ProducedArtifacts)
	}
	if _, _, err := service.Delete(ctx, "integration", first.ID); err != nil {
		t.Fatal(err)
	}
	var payloadAfter []byte
	if err := conn.QueryRow(ctx, `SELECT payload FROM vela.callback_deliveries
		WHERE request_id=$1 AND event='request.completed'`, request.ID).Scan(&payloadAfter); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(payloadAfter, payloadRaw) {
		t.Fatalf("immutable callback payload changed after deletion: before=%s after=%s", payloadRaw, payloadAfter)
	}
}

func TestFailedRequestKeepsSnapshotForSSEButNotFailedCallback(t *testing.T) {
	ctx, db, conn := setupNotifyTest(t)
	endpoint := createStoreCallbackEndpoint(t, ctx, db, testPolicyKeyRing(t, 1, 0, 1),
		"https://hooks.example.com/d3d-failed", "secret", 1000, []string{"request.failed"})
	request := createHarvestRequest(t, ctx, db, conn, "d3d-failed", endpoint.URL)
	service := newD3DArtifactService(t, db)
	artifact := importD3DArtifact(t, ctx, service, request.ID, "art_failed", []byte("failed"))
	if err := db.SettleRequest(ctx, domain.SettleRequestInput{
		ID: request.ID, Status: "failed", LastError: "boom",
		Result: json.RawMessage(d3dResult("art_failed")),
	}); err != nil {
		t.Fatal(err)
	}
	snapshot, err := db.GetRequestProducedArtifacts(ctx, "integration", request.ID)
	if err != nil || !strings.Contains(string(snapshot), artifact.URI) {
		t.Fatalf("failed request snapshot = %s err=%v", snapshot, err)
	}
	var payloadRaw []byte
	if err := conn.QueryRow(ctx, `SELECT payload FROM vela.callback_deliveries
		WHERE request_id=$1 AND event='request.failed'`, request.ID).Scan(&payloadRaw); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(payloadRaw), "producedArtifacts") {
		t.Fatalf("request.failed payload carried producedArtifacts: %s", payloadRaw)
	}

	server := httptest.NewServer(api.API{Store: db, Artifacts: service, Metrics: metrics.New()}.Router())
	defer server.Close()
	response, lines := openEventsStream(t, ctx, server.URL, request.ID)
	defer response.Body.Close()
	frame := ""
	for line := range lines {
		if strings.HasPrefix(line, "data: ") {
			frame = strings.TrimPrefix(line, "data: ")
			break
		}
	}
	if !strings.Contains(frame, artifact.ID.String()) {
		t.Fatalf("failed terminal SSE frame lost snapshot: %s", frame)
	}
}

func TestTerminalSSEFrameReplaysSettlementSnapshotAfterDeletion(t *testing.T) {
	ctx, db, conn := setupNotifyTest(t)
	request := createHarvestRequest(t, ctx, db, conn, "d3d-sse-replay", "")
	service := newD3DArtifactService(t, db)
	second := importD3DArtifact(t, ctx, service, request.ID, "art_second", []byte("second"))
	first := importD3DArtifact(t, ctx, service, request.ID, "art_first", []byte("first"))
	settleD3DRequest(t, ctx, db, request.ID, d3dResult("art_first", "art_second"))
	if _, _, err := service.Delete(ctx, "integration", first.ID); err != nil {
		t.Fatal(err)
	}

	server := httptest.NewServer(api.API{Store: db, Artifacts: service, Metrics: metrics.New()}.Router())
	defer server.Close()
	response, lines := openEventsStream(t, ctx, server.URL, request.ID)
	defer response.Body.Close()
	frame := ""
	for line := range lines {
		if strings.HasPrefix(line, "data: ") {
			frame = strings.TrimPrefix(line, "data: ")
			break
		}
	}
	if !strings.Contains(frame, first.ID.String()) || !strings.Contains(frame, second.ID.String()) {
		t.Fatalf("terminal SSE frame lost settlement snapshot after deletion: %s", frame)
	}
	var frameResponse struct {
		ProducedArtifacts []domain.ProducedArtifact `json:"producedArtifacts"`
	}
	if err := json.Unmarshal([]byte(frame), &frameResponse); err != nil {
		t.Fatal(err)
	}
	if len(frameResponse.ProducedArtifacts) != 2 {
		t.Fatalf("terminal SSE produced artifacts = %+v", frameResponse.ProducedArtifacts)
	}
	for _, item := range frameResponse.ProducedArtifacts {
		if !strings.HasPrefix(item.Ref.URI, "vela-artifact://") {
			t.Fatalf("terminal SSE produced artifact leaked runtime-local ref: %+v", item)
		}
	}
}
