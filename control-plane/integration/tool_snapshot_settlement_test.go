//go:build integration

package integration

import (
	"encoding/json"
	"testing"

	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/ai-hermes/vela/control-plane/internal/worker"
)

func TestDirectSettleRecordsToolSnapshotUnavailable(t *testing.T) {
	ctx, db, conn := setupNotifyTest(t)
	db.SetHarvestStepNames(worker.HarvestStepNames([]worker.HarvestStep{
		worker.NewToolSnapshotStep(nil, 0, 0),
	}))
	request := createHarvestRequest(t, ctx, db, conn, "tool-snapshot-direct-settle", "")

	if err := db.SettleRequest(ctx, domain.SettleRequestInput{
		ID: request.ID, Status: "failed", Result: json.RawMessage(`{"status":"actor_failed"}`),
		LastError: "actor unavailable",
	}); err != nil {
		t.Fatal(err)
	}

	var status, harvestState string
	var harvest []byte
	if err := conn.QueryRow(ctx, `SELECT status, harvest_state, harvest
		FROM vela.agent_requests WHERE id=$1`, request.ID).Scan(&status, &harvestState, &harvest); err != nil {
		t.Fatal(err)
	}
	if status != "failed" || harvestState != "done" ||
		compactJSON(t, harvest) != `{"toolCalls":"unavailable"}` {
		t.Fatalf("direct settlement = %s/%s/%s", status, harvestState, harvest)
	}
}
