package domain

import (
	"regexp"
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
