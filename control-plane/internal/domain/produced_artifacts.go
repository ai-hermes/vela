package domain

import (
	"bytes"
	"encoding/json"
	"regexp"
	"strings"
)

const runtimeArtifactURIPrefix = "vela-runtime-artifact:"

var runtimeArtifactIDPattern = regexp.MustCompile(`^[A-Za-z0-9_-]{1,64}$`)

// ProducedArtifact is one {artifact, ref} item in a request's
// producedArtifacts list (agent-artifacts.md §6). Artifact is the
// settlement-time metadata snapshot; Ref is the control-plane §7.2 reference.
type ProducedArtifact struct {
	Artifact Artifact    `json:"artifact"`
	Ref      ArtifactRef `json:"ref"`
}

// Ref returns the control-plane §7.2 reference for an imported artifact.
func (a Artifact) Ref() ArtifactRef {
	return ArtifactRef{
		URI: a.URI, MediaType: a.MediaType, Name: a.Name,
		Size: a.Size, Digest: a.Digest,
	}
}

// ProducedArtifactsFor builds the wire items for imported artifacts in the
// given order.
func ProducedArtifactsFor(imported []Artifact) []ProducedArtifact {
	items := make([]ProducedArtifact, 0, len(imported))
	for _, artifact := range imported {
		items = append(items, ProducedArtifact{Artifact: artifact, Ref: artifact.Ref()})
	}
	return items
}

// OrderProducedArtifacts returns imported rows in runtime publication order.
// The terminal result's artifacts[] list is authoritative when present: only
// uploaded rows whose vela-runtime-artifact URI appears in the list are
// returned, in list order, deduplicated and capped at MaxCallAgentArtifacts.
// Imported rows not referenced by the list are excluded. When the list is
// absent or malformed, uploaded rows keep store order.
func OrderProducedArtifacts(result json.RawMessage, imported []Artifact) []Artifact {
	uploaded := make([]Artifact, 0, len(imported))
	byRuntimeID := make(map[string]Artifact, len(imported))
	for _, artifact := range imported {
		if artifact.State != ArtifactStateUploaded {
			continue
		}
		uploaded = append(uploaded, artifact)
		byRuntimeID[artifact.RuntimeArtifactID] = artifact
	}
	if len(uploaded) == 0 {
		return nil
	}
	uris, ok := resultArtifactURIs(result)
	if !ok {
		return capProducedArtifacts(uploaded)
	}
	ordered := make([]Artifact, 0, len(uploaded))
	seen := make(map[string]bool, len(uploaded))
	for _, uri := range uris {
		id, valid := RuntimeArtifactID(uri)
		if !valid || seen[id] {
			continue
		}
		artifact, found := byRuntimeID[id]
		if !found {
			continue
		}
		seen[id] = true
		ordered = append(ordered, artifact)
		if len(ordered) == MaxCallAgentArtifacts {
			break
		}
	}
	return ordered
}

// resultArtifactURIs decodes the terminal result's artifacts[] list. The
// boolean is false when the field is absent or malformed; an empty array is
// authoritative and returns an empty slice.
func resultArtifactURIs(result json.RawMessage) ([]string, bool) {
	if len(result) == 0 {
		return nil, false
	}
	var envelope struct {
		Artifacts json.RawMessage `json:"artifacts"`
	}
	if err := json.Unmarshal(result, &envelope); err != nil {
		return nil, false
	}
	trimmed := bytes.TrimSpace(envelope.Artifacts)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return nil, false
	}
	var refs []struct {
		URI string `json:"uri"`
	}
	if err := json.Unmarshal(trimmed, &refs); err != nil {
		return nil, false
	}
	uris := make([]string, 0, len(refs))
	for _, ref := range refs {
		uris = append(uris, ref.URI)
	}
	return uris, true
}

// RuntimeArtifactID extracts the runtime-local artifact id from a
// vela-runtime-artifact URI. Other schemes never match.
func RuntimeArtifactID(uri string) (string, bool) {
	if !strings.HasPrefix(uri, runtimeArtifactURIPrefix) {
		return "", false
	}
	id := strings.TrimPrefix(uri, runtimeArtifactURIPrefix)
	if !runtimeArtifactIDPattern.MatchString(id) {
		return "", false
	}
	return id, true
}

func capProducedArtifacts(imported []Artifact) []Artifact {
	ordered := make([]Artifact, 0, len(imported))
	seen := make(map[string]bool, len(imported))
	for _, artifact := range imported {
		if seen[artifact.RuntimeArtifactID] {
			continue
		}
		seen[artifact.RuntimeArtifactID] = true
		ordered = append(ordered, artifact)
		if len(ordered) == MaxCallAgentArtifacts {
			break
		}
	}
	return ordered
}
