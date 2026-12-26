package worker

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"testing"

	"github.com/ai-hermes/vela/control-plane/internal/actor"
	"github.com/ai-hermes/vela/control-plane/internal/artifacts"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/google/uuid"
)

type artifactContent struct {
	mediaType string
	size      int64
	digest    string
	body      []byte
}

type artifactRuntime struct {
	capabilities actor.Capabilities
	content      map[string]artifactContent
	readyCalls   int
	noWakeCalls  int
	contentCalls []string
}

func (r *artifactRuntime) Ready(context.Context) error {
	r.readyCalls++
	return nil
}

func (r *artifactRuntime) ReadyWithoutWake(context.Context) error {
	r.noWakeCalls++
	return nil
}

func (r *artifactRuntime) Capabilities(context.Context) (actor.Capabilities, error) {
	return r.capabilities, nil
}

func (r *artifactRuntime) Submit(context.Context, string, string, string) (actor.Submission, error) {
	return actor.Submission{}, nil
}

func (r *artifactRuntime) Query(context.Context, int64) (json.RawMessage, string, error) {
	return nil, "", nil
}

func (r *artifactRuntime) ArtifactContent(_ context.Context, _ int64, id string) (actor.ArtifactContent, error) {
	r.contentCalls = append(r.contentCalls, id)
	content, ok := r.content[id]
	if !ok {
		return actor.ArtifactContent{}, actor.ErrArtifactContentNotFound
	}
	return actor.ArtifactContent{
		MediaType: content.mediaType, Size: content.size, Digest: content.digest,
		Body: io.NopCloser(bytes.NewReader(content.body)),
	}, nil
}

func newArtifactRuntime(content map[string]artifactContent) *artifactRuntime {
	return &artifactRuntime{
		capabilities: actor.Capabilities{Features: actor.CapabilitiesFeatures{Artifacts: true}},
		content:      content,
	}
}

type fakeAgentImporter struct {
	available   bool
	existing    map[string]bool
	imported    []string
	fail        map[string]error
	afterImport func()
}

func (f *fakeAgentImporter) ImportAvailable() bool { return f.available }

func (f *fakeAgentImporter) AgentArtifactImported(_ context.Context, _ uuid.UUID, id string) (bool, error) {
	return f.existing[id], nil
}

func (f *fakeAgentImporter) ImportAgentArtifact(_ context.Context, input artifacts.AgentArtifactImportInput) (domain.Artifact, error) {
	if err := f.fail[input.RuntimeArtifactID]; err != nil {
		return domain.Artifact{}, err
	}
	f.imported = append(f.imported, input.RuntimeArtifactID)
	if f.afterImport != nil {
		f.afterImport()
	}
	return domain.Artifact{ID: uuid.New(), Source: "agent", State: domain.ArtifactStateUploaded}, nil
}

func artifactDigest(payload []byte) string {
	sum := sha256.Sum256(payload)
	return "sha256:" + hex.EncodeToString(sum[:])
}

func artifactRef(id string, payload []byte) domain.ArtifactRef {
	size := int64(len(payload))
	return domain.ArtifactRef{
		URI: "vela-runtime-artifact:" + id, Name: id + ".txt", MediaType: "text/plain",
		Size: &size, Digest: artifactDigest(payload),
	}
}

func importRequest(t *testing.T, refs []domain.ArtifactRef, runtime actor.Runtime) HarvestRequest {
	t.Helper()
	raw, err := json.Marshal(map[string]any{"status": "done", "artifacts": refs})
	if err != nil {
		t.Fatal(err)
	}
	submissionID := int64(42)
	return HarvestRequest{
		Request: domain.Request{
			ID: uuid.New(), TenantID: "tenant-a", Status: "admitted", ActorSubmissionID: &submissionID,
		},
		Settlement: domain.SettleRequestInput{Status: "completed", Result: raw},
		Runtime: func(context.Context) (actor.Runtime, error) {
			return runtime, nil
		},
	}
}

func TestArtifactImportStepImportsInPublicationOrder(t *testing.T) {
	first := []byte("first")
	second := []byte("second")
	runtime := newArtifactRuntime(map[string]artifactContent{
		"art_1": {size: int64(len(first)), body: first},
		"art_2": {size: int64(len(second)), body: second},
	})
	importer := &fakeAgentImporter{available: true, existing: map[string]bool{}}
	step := NewArtifactImportStep(importer, 1024)
	result, err := step.Harvest(context.Background(), importRequest(t,
		[]domain.ArtifactRef{artifactRef("art_1", first), artifactRef("art_2", second)}, runtime))
	if err != nil {
		t.Fatal(err)
	}
	if result != "complete" {
		t.Fatalf("result = %q", result)
	}
	if len(importer.imported) != 2 || importer.imported[0] != "art_1" || importer.imported[1] != "art_2" {
		t.Fatalf("import order = %v", importer.imported)
	}
	if runtime.readyCalls != 1 {
		t.Fatalf("ready calls = %d, want 1", runtime.readyCalls)
	}
	if runtime.noWakeCalls != 0 {
		t.Fatalf("non-waking health calls = %d, want 0 for present refs", runtime.noWakeCalls)
	}
}

func TestArtifactImportStepImportsZeroByteArtifact(t *testing.T) {
	runtime := newArtifactRuntime(map[string]artifactContent{"art_empty": {size: 0}})
	importer := &fakeAgentImporter{available: true, existing: map[string]bool{}}
	step := NewArtifactImportStep(importer, 1024)
	result, err := step.Harvest(context.Background(), importRequest(t,
		[]domain.ArtifactRef{artifactRef("art_empty", nil)}, runtime))
	if err != nil {
		t.Fatal(err)
	}
	if result != "complete" || len(importer.imported) != 1 || importer.imported[0] != "art_empty" {
		t.Fatalf("empty import result=%q imports=%v", result, importer.imported)
	}
}

func TestArtifactImportStepAlreadyImportedDoesNotResolveRuntime(t *testing.T) {
	payload := []byte("already imported")
	importer := &fakeAgentImporter{available: true, existing: map[string]bool{"art_1": true}}
	step := NewArtifactImportStep(importer, 1024)
	request := importRequest(t, []domain.ArtifactRef{artifactRef("art_1", payload)}, newArtifactRuntime(nil))
	request.Runtime = nil
	result, err := step.Harvest(context.Background(), request)
	if err != nil {
		t.Fatal(err)
	}
	if result != "complete" || len(importer.imported) != 0 {
		t.Fatalf("already-imported result=%q imports=%v", result, importer.imported)
	}
}

func TestArtifactImportStepCanceledBeforeImportRemainsPartial(t *testing.T) {
	payload := []byte("pending")
	importer := &fakeAgentImporter{available: true, existing: map[string]bool{}}
	step := NewArtifactImportStep(importer, 1024)
	request := importRequest(t, []domain.ArtifactRef{artifactRef("art_1", payload)}, newArtifactRuntime(nil))
	resolverCalls := 0
	request.Runtime = func(context.Context) (actor.Runtime, error) {
		resolverCalls++
		return nil, errors.New("runtime must not be resolved")
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	result, err := step.Harvest(ctx, request)
	if err != nil {
		t.Fatal(err)
	}
	if result != "partial" || resolverCalls != 0 || len(importer.imported) != 0 {
		t.Fatalf("canceled result=%q resolver=%d imports=%v", result, resolverCalls, importer.imported)
	}
}

func TestArtifactImportStepBoundsRuntimeRefList(t *testing.T) {
	payload := []byte("payload")
	refs := make([]domain.ArtifactRef, 65)
	existing := make(map[string]bool, 65)
	for i := range refs {
		id := fmt.Sprintf("art_%02d", i)
		refs[i] = artifactRef(id, payload)
		existing[id] = true
	}
	runtime := newArtifactRuntime(nil)
	importer := &fakeAgentImporter{available: true, existing: existing}
	step := NewArtifactImportStep(importer, 1024)
	result, err := step.Harvest(context.Background(), importRequest(t, refs, runtime))
	if err != nil {
		t.Fatal(err)
	}
	if result != "partial" || len(runtime.contentCalls) != 0 || len(importer.imported) != 0 {
		t.Fatalf("oversized list result=%q content=%v imports=%v", result, runtime.contentCalls, importer.imported)
	}
}

func TestArtifactImportStepAbsentRefsChecksCapabilityWithoutWaking(t *testing.T) {
	raw := json.RawMessage(`{"status":"done"}`)
	submissionID := int64(42)
	runtime := &artifactRuntime{capabilities: actor.Capabilities{Features: actor.CapabilitiesFeatures{Artifacts: true}}}
	request := HarvestRequest{
		Request:    domain.Request{ID: uuid.New(), TenantID: "tenant-a", ActorSubmissionID: &submissionID},
		Settlement: domain.SettleRequestInput{Status: "completed", Result: raw},
		Runtime:    func(context.Context) (actor.Runtime, error) { return runtime, nil },
	}
	step := NewArtifactImportStep(nil, 1024)
	result, err := step.Harvest(context.Background(), request)
	if err != nil {
		t.Fatal(err)
	}
	if result != "none" {
		t.Fatalf("result = %q, want none", result)
	}
	if runtime.readyCalls != 0 || runtime.noWakeCalls != 1 {
		t.Fatalf("ready=%d noWake=%d, want 0/1", runtime.readyCalls, runtime.noWakeCalls)
	}
	request.Settlement.Result = json.RawMessage(`{"status":"done","artifacts":[]}`)
	result, err = step.Harvest(context.Background(), request)
	if err != nil {
		t.Fatal(err)
	}
	if result != "none" || runtime.noWakeCalls != 2 || runtime.readyCalls != 0 {
		t.Fatalf("empty refs result=%q ready=%d noWake=%d", result, runtime.readyCalls, runtime.noWakeCalls)
	}

	request.Settlement.Result = raw
	runtime = &artifactRuntime{}
	request.Runtime = func(context.Context) (actor.Runtime, error) { return runtime, nil }
	result, err = step.Harvest(context.Background(), request)
	if err != nil {
		t.Fatal(err)
	}
	if result != "unavailable" {
		t.Fatalf("unsupported result = %q", result)
	}
}

func TestArtifactImportStepSkipsExistingAndRecordsPartial(t *testing.T) {
	first := []byte("first")
	second := []byte("second")
	runtime := newArtifactRuntime(map[string]artifactContent{
		"art_2": {size: int64(len(second)), body: second},
	})
	importer := &fakeAgentImporter{
		available: true,
		existing:  map[string]bool{"art_1": true},
		fail:      map[string]error{"art_2": errors.New("boom")},
	}
	step := NewArtifactImportStep(importer, 1024)
	result, err := step.Harvest(context.Background(), importRequest(t,
		[]domain.ArtifactRef{artifactRef("art_1", first), artifactRef("art_2", second)}, runtime))
	if err != nil {
		t.Fatal(err)
	}
	if result != "partial" {
		t.Fatalf("result = %q", result)
	}
	if len(importer.imported) != 0 {
		t.Fatalf("unexpected imports: %v", importer.imported)
	}
	if len(runtime.contentCalls) != 1 || runtime.contentCalls[0] != "art_2" {
		t.Fatalf("content calls = %v", runtime.contentCalls)
	}
}

func TestArtifactImportStepTimeoutKeepsImportsAndFailsRemainder(t *testing.T) {
	first := []byte("first")
	second := []byte("second")
	runtime := newArtifactRuntime(map[string]artifactContent{
		"art_1": {size: int64(len(first)), body: first},
		"art_2": {size: int64(len(second)), body: second},
	})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	importer := &fakeAgentImporter{available: true, existing: map[string]bool{}}
	importer.afterImport = cancel
	step := NewArtifactImportStep(importer, 1024)
	result, err := step.Harvest(ctx, importRequest(t,
		[]domain.ArtifactRef{artifactRef("art_1", first), artifactRef("art_2", second)}, runtime))
	if err != nil {
		t.Fatal(err)
	}
	if result != "partial" {
		t.Fatalf("result = %q", result)
	}
	if len(importer.imported) != 1 || importer.imported[0] != "art_1" {
		t.Fatalf("imports = %v", importer.imported)
	}
	if len(runtime.contentCalls) != 1 {
		t.Fatalf("content calls = %v", runtime.contentCalls)
	}
}

func TestArtifactImportStepRejectsInvalidRefs(t *testing.T) {
	payload := []byte("payload")
	badURI := artifactRef("art_1", payload)
	badURI.URI = "https://example.test/art_1"
	badSize := artifactRef("art_2", payload)
	negative := int64(-1)
	badSize.Size = &negative
	badDigest := artifactRef("art_3", payload)
	badDigest.Digest = "md5:abc"
	runtime := newArtifactRuntime(nil)
	importer := &fakeAgentImporter{available: true, existing: map[string]bool{}}
	step := NewArtifactImportStep(importer, 1024)
	result, err := step.Harvest(context.Background(), importRequest(t,
		[]domain.ArtifactRef{badURI, badSize, badDigest}, runtime))
	if err != nil {
		t.Fatal(err)
	}
	if result != "partial" {
		t.Fatalf("result = %q", result)
	}
	if len(runtime.contentCalls) != 0 || len(importer.imported) != 0 {
		t.Fatalf("invalid refs reached content/import: %v %v", runtime.contentCalls, importer.imported)
	}
}

func TestArtifactImportStepPresentRefsRequireCapability(t *testing.T) {
	payload := []byte("payload")
	runtime := &artifactRuntime{content: map[string]artifactContent{
		"art_1": {size: int64(len(payload)), body: payload},
	}}
	importer := &fakeAgentImporter{available: true, existing: map[string]bool{}}
	step := NewArtifactImportStep(importer, 1024)
	result, err := step.Harvest(context.Background(), importRequest(t,
		[]domain.ArtifactRef{artifactRef("art_1", payload)}, runtime))
	if err != nil {
		t.Fatal(err)
	}
	if result != "unavailable" || len(runtime.contentCalls) != 0 || len(importer.imported) != 0 {
		t.Fatalf("unsupported present refs result=%q content=%v imports=%v",
			result, runtime.contentCalls, importer.imported)
	}
}

func TestArtifactImportStepAbsentSubmissionIsNone(t *testing.T) {
	step := NewArtifactImportStep(nil, 1024)
	result, err := step.Harvest(context.Background(), HarvestRequest{
		Request:    domain.Request{ID: uuid.New()},
		Settlement: domain.SettleRequestInput{Status: "failed", Result: json.RawMessage(`{"status":"failed"}`)},
	})
	if err != nil {
		t.Fatal(err)
	}
	if result != "none" {
		t.Fatalf("result = %q", result)
	}
}
