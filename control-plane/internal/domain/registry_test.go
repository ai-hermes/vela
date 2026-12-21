package domain

import (
	"regexp"
	"strings"
	"testing"

	"github.com/google/uuid"
)

func TestDedicatedActorNameFixedVectors(t *testing.T) {
	agentID := uuid.MustParse("00000000-0000-4000-8000-000000000001")
	vectors := []struct {
		clusterID   string
		atespace    string
		tenantID    string
		agentID     uuid.UUID
		aggregateID string
		want        string
	}{
		{"substrate", "vela-runtime", "acme", agentID, "default", "agg-3397973c390bba2e376ae50b005d4458"},
		{"c1", "a", "t", agentID, "team-a", "agg-55191b1ddc032d715c82a4255459b184"},
	}
	pattern := regexp.MustCompile(`^agg-[0-9a-f]{32}$`)
	for _, vector := range vectors {
		got := DedicatedActorName(vector.clusterID, vector.atespace, vector.tenantID, vector.agentID, vector.aggregateID)
		if got != vector.want {
			t.Fatalf("DedicatedActorName(%q, %q, %q, %s, %q) = %q, want %q",
				vector.clusterID, vector.atespace, vector.tenantID, vector.agentID, vector.aggregateID, got, vector.want)
		}
		if len(got) != 36 || !pattern.MatchString(got) {
			t.Fatalf("name %q is not a 36-char DNS-1123 label", got)
		}
	}
}

func TestDedicatedActorNameInputSensitivity(t *testing.T) {
	agentID := uuid.MustParse("00000000-0000-4000-8000-000000000001")
	base := DedicatedActorName("substrate", "vela-runtime", "acme", agentID, "default")
	variants := []string{
		DedicatedActorName("substrate2", "vela-runtime", "acme", agentID, "default"),
		DedicatedActorName("substrate", "vela-runtime2", "acme", agentID, "default"),
		DedicatedActorName("substrate", "vela-runtime", "acme2", agentID, "default"),
		DedicatedActorName("substrate", "vela-runtime", "acme", uuid.MustParse("00000000-0000-4000-8000-000000000002"), "default"),
		DedicatedActorName("substrate", "vela-runtime", "acme", agentID, "default2"),
		// Field boundaries are length-prefixed, not concatenated.
		DedicatedActorName("ab", "c", "t", agentID, "a"),
		DedicatedActorName("a", "bc", "t", agentID, "a"),
	}
	for _, variant := range variants {
		if variant == base {
			t.Fatal("different inputs produced the same actor name")
		}
	}
	if variants[len(variants)-1] == variants[len(variants)-2] {
		t.Fatal("length-prefixed canonical encoding allowed a boundary collision")
	}
}

func TestDedicatedActorNameGenerationVectors(t *testing.T) {
	agentID := uuid.MustParse("00000000-0000-4000-8000-000000000001")
	vectors := []struct {
		clusterID   string
		atespace    string
		tenantID    string
		agentID     uuid.UUID
		aggregateID string
		generation  int
		want        string
	}{
		// generation <= 1 must remain byte-for-byte identical to v1.
		{"substrate", "vela-runtime", "acme", agentID, "default", 1, "agg-3397973c390bba2e376ae50b005d4458"},
		{"substrate", "vela-runtime", "acme", agentID, "default", 0, "agg-3397973c390bba2e376ae50b005d4458"},
		{"c1", "a", "t", agentID, "team-a", 1, "agg-55191b1ddc032d715c82a4255459b184"},
		// generation > 1 uses the frozen v2 length-prefixed encoding.
		{"substrate", "vela-runtime", "acme", agentID, "default", 2, "agg-389a8423c87ea781f0d5e9097e07801a"},
		{"c1", "a", "t", agentID, "team-a", 2, "agg-f8eafb6dfab8b7dff60298d420c80814"},
		{"substrate", "vela-runtime", "acme", agentID, "default", 3, "agg-ec63fd2638212805ea3f5d2abd655558"},
	}
	pattern := regexp.MustCompile(`^agg-[0-9a-f]{32}$`)
	for _, vector := range vectors {
		got := DedicatedActorNameForGeneration(vector.clusterID, vector.atespace, vector.tenantID, vector.agentID, vector.aggregateID, vector.generation)
		if got != vector.want {
			t.Fatalf("DedicatedActorNameForGeneration(%q, %q, %q, %s, %q, %d) = %q, want %q",
				vector.clusterID, vector.atespace, vector.tenantID, vector.agentID, vector.aggregateID, vector.generation, got, vector.want)
		}
		if len(got) != 36 || !pattern.MatchString(got) {
			t.Fatalf("name %q is not a 36-char DNS-1123 label", got)
		}
	}
	gen1 := DedicatedActorNameForGeneration("substrate", "vela-runtime", "acme", agentID, "default", 1)
	if gen1 != DedicatedActorName("substrate", "vela-runtime", "acme", agentID, "default") {
		t.Fatal("DedicatedActorName no longer matches generation 1")
	}
}

func TestHarnessAdapterValidationAndDefault(t *testing.T) {
	if DefaultHarnessAdapter != HarnessAdapterPiDurable {
		t.Fatalf("default harness adapter = %q", DefaultHarnessAdapter)
	}
	if got := NormalizeHarnessAdapter(""); got != HarnessAdapterPiDurable {
		t.Fatalf("NormalizeHarnessAdapter(\"\") = %q", got)
	}
	if got := NormalizeHarnessAdapter("openai-agents"); got != HarnessAdapterOpenAIAgents {
		t.Fatalf("NormalizeHarnessAdapter(openai-agents) = %q", got)
	}
	if got := NormalizeHarnessAdapter("custom-adapter"); got != "custom-adapter" {
		t.Fatalf("NormalizeHarnessAdapter(custom-adapter) = %q", got)
	}
	maxLabel := strings.Repeat("a", 63)
	for _, valid := range []string{
		HarnessAdapterPiDurable, HarnessAdapterOpenAIAgents, "custom-adapter",
		"a", "a1", "1a", "x-y-z", maxLabel,
	} {
		if !ValidHarnessAdapterName(valid) {
			t.Fatalf("ValidHarnessAdapterName(%q) = false", valid)
		}
	}
	for _, invalid := range []string{
		"", "Pi-durable", "OPENAI", "openai_agents", "has space", "a.b", "a:b",
		"-lead", "trail-", "custom adapter", "custom/adapter", "中文",
		"a_b", maxLabel + "z",
	} {
		if ValidHarnessAdapterName(invalid) {
			t.Fatalf("ValidHarnessAdapterName(%q) = true", invalid)
		}
	}
}

func TestDedicatedActorNameGenerationSensitivity(t *testing.T) {
	agentID := uuid.MustParse("00000000-0000-4000-8000-000000000001")
	base := DedicatedActorNameForGeneration("substrate", "vela-runtime", "acme", agentID, "default", 2)
	variants := []string{
		DedicatedActorNameForGeneration("substrate", "vela-runtime", "acme", agentID, "default", 1),
		DedicatedActorNameForGeneration("substrate", "vela-runtime", "acme", agentID, "default", 3),
		DedicatedActorNameForGeneration("substrate2", "vela-runtime", "acme", agentID, "default", 2),
		DedicatedActorNameForGeneration("substrate", "vela-runtime2", "acme", agentID, "default", 2),
		DedicatedActorNameForGeneration("substrate", "vela-runtime", "acme2", agentID, "default", 2),
		DedicatedActorNameForGeneration("substrate", "vela-runtime", "acme", uuid.MustParse("00000000-0000-4000-8000-000000000002"), "default", 2),
		DedicatedActorNameForGeneration("substrate", "vela-runtime", "acme", agentID, "default2", 2),
	}
	for _, variant := range variants {
		if variant == base {
			t.Fatal("different inputs produced the same generation-2 actor name")
		}
	}
	// Length-prefixed v2 encoding must not collide across field boundaries.
	left := DedicatedActorNameForGeneration("ab", "c", "t", agentID, "a", 2)
	right := DedicatedActorNameForGeneration("a", "bc", "t", agentID, "a", 2)
	if left == right {
		t.Fatal("v2 length-prefixed encoding allowed a field-boundary collision")
	}
}
