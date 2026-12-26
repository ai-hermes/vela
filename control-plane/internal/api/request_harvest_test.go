package api

import (
	"encoding/json"
	"testing"

	"github.com/ai-hermes/vela/control-plane/internal/domain"
)

func TestPresentRequestExposesHarvestOnlyOnTerminalRequests(t *testing.T) {
	harvest := json.RawMessage(`{"toolCalls":"complete"}`)
	completed := presentRequest(domain.Request{Status: "completed", Harvest: harvest}, false)
	if string(completed.Harvest) != `{"toolCalls":"complete"}` {
		t.Fatalf("completed harvest = %s", completed.Harvest)
	}
	failed := presentRequest(domain.Request{Status: "failed", Harvest: harvest}, false)
	if string(failed.Harvest) != `{"toolCalls":"complete"}` {
		t.Fatalf("failed harvest = %s", failed.Harvest)
	}
	admitted := presentRequest(domain.Request{Status: "admitted", Harvest: harvest}, false)
	if admitted.Harvest != nil {
		t.Fatalf("non-terminal request exposed harvest: %s", admitted.Harvest)
	}
}
