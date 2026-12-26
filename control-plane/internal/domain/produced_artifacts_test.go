package domain

import (
	"encoding/json"
	"fmt"
	"testing"

	"github.com/google/uuid"
)

func importedArtifact(runtimeID, state string) Artifact {
	return Artifact{
		ID: uuid.New(), URI: "vela-artifact://artifacts/tenant-a/" + runtimeID,
		Name: runtimeID + ".txt", State: state, RuntimeArtifactID: runtimeID,
	}
}

func TestOrderProducedArtifactsMatchesResultOrderAndDeduplicates(t *testing.T) {
	first := importedArtifact("art_first", ArtifactStateUploaded)
	second := importedArtifact("art_second", ArtifactStateUploaded)
	third := importedArtifact("art_third", ArtifactStateUploaded)
	result := json.RawMessage(`{"status":"done","artifacts":[
		{"uri":"vela-runtime-artifact:art_second"},
		{"uri":"s3://bucket/external"},
		{"uri":"vela-runtime-artifact:art_first"},
		{"uri":"vela-runtime-artifact:art_second"},
		{"uri":"vela-runtime-artifact:art_missing"}]}`)
	got := OrderProducedArtifacts(result, []Artifact{first, second, third})
	if len(got) != 2 || got[0].RuntimeArtifactID != "art_second" || got[1].RuntimeArtifactID != "art_first" {
		t.Fatalf("ordered artifacts = %+v", got)
	}
}

func TestOrderProducedArtifactsExcludesExtraneousRows(t *testing.T) {
	first := importedArtifact("art_first", ArtifactStateUploaded)
	second := importedArtifact("art_second", ArtifactStateUploaded)
	extraneous := importedArtifact("art_extraneous", ArtifactStateUploaded)
	result := json.RawMessage(`{"artifacts":[{"uri":"vela-runtime-artifact:art_second"},{"uri":"vela-runtime-artifact:art_first"}]}`)
	got := OrderProducedArtifacts(result, []Artifact{first, second, extraneous})
	if len(got) != 2 || got[0].RuntimeArtifactID != "art_second" || got[1].RuntimeArtifactID != "art_first" {
		t.Fatalf("extraneous row was appended: %+v", got)
	}
}

func TestOrderProducedArtifactsEmptyResultListIsAuthoritative(t *testing.T) {
	first := importedArtifact("art_first", ArtifactStateUploaded)
	if got := OrderProducedArtifacts(json.RawMessage(`{"artifacts":[]}`), []Artifact{first}); len(got) != 0 {
		t.Fatalf("empty authoritative list returned %+v", got)
	}
}

func TestOrderProducedArtifactsFallsBackToStoreOrder(t *testing.T) {
	first := importedArtifact("art_first", ArtifactStateUploaded)
	second := importedArtifact("art_second", ArtifactStateUploaded)
	for _, result := range []json.RawMessage{
		nil, json.RawMessage(`{}`), json.RawMessage(`{"artifacts":null}`),
		json.RawMessage(`{"artifacts":"malformed"}`), json.RawMessage(`not-json`),
	} {
		got := OrderProducedArtifacts(result, []Artifact{first, second})
		if len(got) != 2 || got[0].RuntimeArtifactID != "art_first" || got[1].RuntimeArtifactID != "art_second" {
			t.Fatalf("result %q fallback = %+v", result, got)
		}
	}
}

func TestOrderProducedArtifactsOnlyUploadedRows(t *testing.T) {
	uploaded := importedArtifact("art_uploaded", ArtifactStateUploaded)
	deleting := importedArtifact("art_deleting", ArtifactStateDeleting)
	deleted := importedArtifact("art_deleted", ArtifactStateDeleted)
	result := json.RawMessage(`{"artifacts":[{"uri":"vela-runtime-artifact:art_uploaded"},{"uri":"vela-runtime-artifact:art_deleting"}]}`)
	got := OrderProducedArtifacts(result, []Artifact{uploaded, deleting, deleted})
	if len(got) != 1 || got[0].RuntimeArtifactID != "art_uploaded" {
		t.Fatalf("non-uploaded rows returned: %+v", got)
	}
}

func TestOrderProducedArtifactsCapsAtLimit(t *testing.T) {
	imported := make([]Artifact, 0, MaxCallAgentArtifacts+1)
	refs := make([]string, 0, MaxCallAgentArtifacts+1)
	for i := 0; i <= MaxCallAgentArtifacts; i++ {
		id := fmt.Sprintf("art_%02d", i)
		imported = append(imported, importedArtifact(id, ArtifactStateUploaded))
		refs = append(refs, fmt.Sprintf(`{"uri":"vela-runtime-artifact:%s"}`, id))
	}
	result := json.RawMessage(`{"artifacts":[` + joinStrings(refs, ",") + `]}`)
	if got := OrderProducedArtifacts(result, imported); len(got) != MaxCallAgentArtifacts {
		t.Fatalf("capped length = %d, want %d", len(got), MaxCallAgentArtifacts)
	}
}

func TestRuntimeArtifactIDRejectsOtherSchemes(t *testing.T) {
	for _, uri := range []string{"", "s3://bucket/key", "vela-runtime-artifact:", "vela-runtime-artifact:bad/id"} {
		if id, ok := RuntimeArtifactID(uri); ok {
			t.Fatalf("RuntimeArtifactID(%q) = %q, want rejection", uri, id)
		}
	}
	if id, ok := RuntimeArtifactID("vela-runtime-artifact:art_01J"); !ok || id != "art_01J" {
		t.Fatalf("RuntimeArtifactID valid = %q %v", id, ok)
	}
}

func joinStrings(items []string, separator string) string {
	out := ""
	for i, item := range items {
		if i > 0 {
			out += separator
		}
		out += item
	}
	return out
}
