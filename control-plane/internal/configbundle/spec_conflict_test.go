package configbundle

import (
	"bytes"
	"encoding/json"
	"testing"

	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/google/uuid"
)

// Reproduces the saved-config boundary for §7.3.1 without adding a bundling policy.
func TestSavedConfigMayContainBundleExcludedData(t *testing.T) {
	const raw = `{"metadata":{"registryPassword":"fixture-password"},"toolConfig":{"egressRules":[{"tlsPassthrough":{"hostnames":["fixture-egress.example"],"ports":{"numbers":[443]}}}]}}`
	saved, err := domain.NormalizeAgentConfig(json.RawMessage(raw), uuid.Nil)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(saved.Canonical, []byte(raw)) {
		t.Fatal("fixture is not identical to the saved JCS bytes")
	}
	for _, marker := range []string{"fixture-password", "fixture-egress.example"} {
		if !bytes.Contains(saved.Canonical, []byte(marker)) {
			t.Errorf("saved JCS bytes did not retain %q", marker)
		}
	}

	const redacted = `{"metadata":{},"toolConfig":{}}`
	withoutExcludedData, err := domain.NormalizeAgentConfig(json.RawMessage(redacted), uuid.Nil)
	if err != nil {
		t.Fatal(err)
	}
	if withoutExcludedData.Digest == saved.Digest {
		t.Fatal("removing excluded data did not change the config digest")
	}
}
