package store

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/ai-hermes/vela/control-plane/internal/callback"
)

func TestMarshalBoundedCallbackPayloadKeepsSmallProducedArtifacts(t *testing.T) {
	raw, err := marshalBoundedCallbackPayload(callback.EventPayload{
		Event: callback.EventCompleted,
		Request: callback.RequestPayload{
			ID: "req-1", Status: "completed",
			ProducedArtifacts: json.RawMessage(`[{"artifact":{"id":"art-1"},"ref":{"uri":"vela-artifact://artifacts/t/art-1"}}]`),
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(raw), `"producedArtifacts"`) {
		t.Fatalf("small produced artifacts dropped: %s", raw)
	}
}

func TestMarshalBoundedCallbackPayloadDropsOversizedProducedArtifacts(t *testing.T) {
	oversized := `[{"artifact":{"name":"` + strings.Repeat("x", maxCallbackPayloadBytes) + `"}}]`
	raw, err := marshalBoundedCallbackPayload(callback.EventPayload{
		Event: callback.EventCompleted,
		Request: callback.RequestPayload{
			ID: "req-1", Status: "completed", ProducedArtifacts: json.RawMessage(oversized),
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(raw) > maxCallbackPayloadBytes {
		t.Fatalf("bounded payload = %d bytes, max %d", len(raw), maxCallbackPayloadBytes)
	}
	if strings.Contains(string(raw), "producedArtifacts") {
		t.Fatalf("oversized produced artifacts not dropped: %s", raw)
	}
}
