package worker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"regexp"
	"strings"

	"github.com/ai-hermes/vela/control-plane/internal/actor"
	"github.com/ai-hermes/vela/control-plane/internal/artifacts"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/google/uuid"
)

const runtimeArtifactURIPrefix = "vela-runtime-artifact:"

var (
	runtimeArtifactIDPattern = regexp.MustCompile(`^[A-Za-z0-9_-]{1,64}$`)
	agentDigestPattern       = regexp.MustCompile(`^sha256:[0-9a-f]{64}$`)
)

// AgentArtifactImporter is the artifact-service surface used by the harvest
// step. The concrete service stages bytes, validates size/digest and persists
// the uploaded agent row.
type AgentArtifactImporter interface {
	ImportAvailable() bool
	AgentArtifactImported(context.Context, uuid.UUID, string) (bool, error)
	ImportAgentArtifact(context.Context, artifacts.AgentArtifactImportInput) (domain.Artifact, error)
}

type capabilitiesRuntime interface {
	Capabilities(context.Context) (actor.Capabilities, error)
}

type nonWakingRuntime interface {
	ReadyWithoutWake(context.Context) error
}

// ArtifactImportStep imports the terminal GET's runtime-published artifacts
// into the control-plane artifact store. It runs after the tool snapshot and
// before settlement, in publication order. Already-imported pairs are skipped,
// so a lost lease or a partial timeout can be retried without duplicates.
type ArtifactImportStep struct {
	Importer AgentArtifactImporter
	MaxBytes int64
	Logger   *slog.Logger
}

func NewArtifactImportStep(importer AgentArtifactImporter, maxBytes int64) *ArtifactImportStep {
	return &ArtifactImportStep{Importer: importer, MaxBytes: maxBytes}
}

func (s *ArtifactImportStep) Name() string { return "artifacts" }

func (s *ArtifactImportStep) Harvest(ctx context.Context, request HarvestRequest) (string, error) {
	refs, present, err := publishedArtifactRefs(request.Settlement.Result)
	if err != nil {
		return "unavailable", fmt.Errorf("decode published artifacts: %w", err)
	}
	if !present || len(refs) == 0 {
		if request.Request.ActorSubmissionID == nil {
			return "none", nil
		}
		supported, err := s.supportsArtifacts(ctx, request)
		if err != nil {
			return "unavailable", err
		}
		if !supported {
			return "unavailable", nil
		}
		return "none", nil
	}
	failed := 0
	if len(refs) > 64 {
		failed = len(refs) - 64
		refs = refs[:64]
	}
	if s == nil || s.Importer == nil || !s.Importer.ImportAvailable() {
		return "unavailable", errors.New("agent artifact import is not configured")
	}
	imported := 0
	seen := make(map[string]bool, len(refs))
	pending := make([]int, 0, len(refs))
	for index, ref := range refs {
		if ctx.Err() != nil {
			failed += len(refs) - index
			break
		}
		id, ok := runtimeArtifactID(ref.URI)
		if !ok || ref.Size == nil || *ref.Size <= 0 || *ref.Size > s.maxBytes() || !agentDigestPattern.MatchString(ref.Digest) {
			failed++
			continue
		}
		if seen[id] {
			continue
		}
		seen[id] = true
		exists, err := s.Importer.AgentArtifactImported(ctx, request.Request.ID, id)
		if err != nil {
			failed++
			s.logger().Warn("check imported agent artifact",
				"request_id", request.Request.ID, "runtime_artifact_id", id, "error", err)
			continue
		}
		if exists {
			imported++
			continue
		}
		pending = append(pending, index)
	}
	if ctx.Err() != nil {
		failed += len(pending)
		pending = nil
	}
	if len(pending) == 0 {
		if failed > 0 || imported == 0 {
			return "partial", nil
		}
		return "complete", nil
	}
	if request.Request.ActorSubmissionID == nil {
		return "unavailable", errors.New("request has no actor submission")
	}
	if request.Runtime == nil {
		return "unavailable", errors.New("harvest runtime resolver is not configured")
	}
	runtime, err := request.Runtime(ctx)
	if err != nil {
		return "unavailable", err
	}
	// The request is still admitted and non-idle during harvest, so the Actor
	// is awake. Ready verifies the pinned identity and harness before content
	// is read; absent and already-imported refs never take this path.
	if err := runtime.Ready(ctx); err != nil {
		return "unavailable", err
	}
	supported, err := artifactCapabilities(ctx, runtime)
	if err != nil {
		return "unavailable", err
	}
	if !supported {
		return "unavailable", nil
	}
	source, ok := runtime.(actor.ArtifactContentRuntime)
	if !ok {
		return "unavailable", errors.New("actor runtime does not expose artifact content")
	}
	for position, index := range pending {
		if ctx.Err() != nil {
			failed += len(pending) - position
			break
		}
		ref := refs[index]
		id, _ := runtimeArtifactID(ref.URI)
		content, err := source.ArtifactContent(ctx, *request.Request.ActorSubmissionID, id)
		if err != nil {
			failed++
			s.logger().Warn("read agent artifact content",
				"request_id", request.Request.ID, "runtime_artifact_id", id, "error", err)
			continue
		}
		if content.Size >= 0 && content.Size != *ref.Size {
			_ = content.Body.Close()
			failed++
			continue
		}
		_, err = s.Importer.ImportAgentArtifact(ctx, artifacts.AgentArtifactImportInput{
			TenantID: request.Request.TenantID, RequestID: request.Request.ID,
			RuntimeArtifactID: id, Name: ref.Name, MediaType: ref.MediaType,
			Size: *ref.Size, Digest: ref.Digest, Content: content.Body,
		})
		_ = content.Body.Close()
		if err != nil {
			failed++
			s.logger().Warn("import agent artifact",
				"request_id", request.Request.ID, "runtime_artifact_id", id, "error", err)
			continue
		}
		imported++
	}
	if failed > 0 || imported == 0 {
		return "partial", nil
	}
	return "complete", nil
}

func (s *ArtifactImportStep) supportsArtifacts(ctx context.Context, request HarvestRequest) (bool, error) {
	if request.Runtime == nil {
		return false, errors.New("harvest runtime resolver is not configured")
	}
	runtime, err := request.Runtime(ctx)
	if err != nil {
		return false, err
	}
	// Capabilities and health are static and must not wake a suspended Actor.
	// ReadyWithoutWake still verifies the complete pinned Actor identity.
	nonWaking, ok := runtime.(nonWakingRuntime)
	if !ok {
		return false, errors.New("actor runtime does not support non-waking readiness")
	}
	if err := nonWaking.ReadyWithoutWake(ctx); err != nil {
		return false, err
	}
	return artifactCapabilities(ctx, runtime)
}

func artifactCapabilities(ctx context.Context, runtime actor.Runtime) (bool, error) {
	provider, ok := runtime.(capabilitiesRuntime)
	if !ok {
		return false, errors.New("actor runtime does not expose capabilities")
	}
	capabilities, err := provider.Capabilities(ctx)
	if err != nil {
		return false, err
	}
	return capabilities.Features.Artifacts, nil
}

func (s *ArtifactImportStep) maxBytes() int64 {
	if s == nil || s.MaxBytes <= 0 {
		return artifacts.DefaultMaxBytes
	}
	return s.MaxBytes
}

func (s *ArtifactImportStep) logger() *slog.Logger {
	if s == nil || s.Logger == nil {
		return slog.Default()
	}
	return s.Logger
}

func publishedArtifactRefs(raw json.RawMessage) ([]domain.ArtifactRef, bool, error) {
	if len(raw) == 0 {
		return nil, false, nil
	}
	var envelope struct {
		Artifacts json.RawMessage `json:"artifacts"`
	}
	if err := json.Unmarshal(raw, &envelope); err != nil {
		return nil, false, err
	}
	if len(envelope.Artifacts) == 0 {
		return nil, false, nil
	}
	var refs []domain.ArtifactRef
	if err := json.Unmarshal(envelope.Artifacts, &refs); err != nil {
		return nil, false, err
	}
	return refs, true, nil
}

func runtimeArtifactID(uri string) (string, bool) {
	if !strings.HasPrefix(uri, runtimeArtifactURIPrefix) {
		return "", false
	}
	id := strings.TrimPrefix(uri, runtimeArtifactURIPrefix)
	if !runtimeArtifactIDPattern.MatchString(id) {
		return "", false
	}
	return id, true
}
