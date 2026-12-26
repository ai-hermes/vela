package main

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/artifacts"
	"github.com/ai-hermes/vela/control-plane/internal/config"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/ai-hermes/vela/control-plane/internal/worker"
)

type artifactWiringStore struct {
	artifacts.Store
}

func (artifactWiringStore) ExpirePendingArtifacts(context.Context, time.Time, int) (int, error) {
	return 0, nil
}

func (artifactWiringStore) MarkDueAgentArtifactsDeleting(context.Context, time.Time, int) ([]domain.Artifact, error) {
	return nil, nil
}

func (artifactWiringStore) ListDeletingArtifacts(context.Context, int) ([]domain.Artifact, error) {
	return nil, nil
}

func TestArtifactWiringSupportsImportWithoutSigningKey(t *testing.T) {
	for _, mode := range []string{"all", "api", "reconciler"} {
		t.Run(mode, func(t *testing.T) {
			cfg := config.Config{
				Mode: mode, ArtifactDir: t.TempDir(),
				ArtifactMaxBytes: 4096, ArtifactURLTTL: 60, AgentArtifactTTL: 120,
			}
			service, err := newArtifactService(cfg, artifactWiringStore{})
			if err != nil {
				t.Fatal(err)
			}
			if service == nil || !service.ImportAvailable() || service.Available() {
				t.Fatalf("artifact service = %+v", service)
			}
			if service.MaxBytes != cfg.ArtifactMaxBytes || service.URLTTL != cfg.ArtifactURLTTL ||
				service.AgentArtifactTTL != cfg.AgentArtifactTTL {
				t.Fatalf("artifact limits not wired: %+v", service)
			}
			if err := service.Maintain(context.Background()); err != nil {
				t.Fatalf("maintenance without signing key: %v", err)
			}
		})
	}
}

func TestArtifactWiringModeAndStorageBounds(t *testing.T) {
	for _, mode := range []string{"relay", "dispatcher", "migrate"} {
		service, err := newArtifactService(config.Config{Mode: mode}, artifactWiringStore{})
		if err != nil || service != nil {
			t.Fatalf("mode %q service=%+v err=%v", mode, service, err)
		}
	}

	path := filepath.Join(t.TempDir(), "not-a-directory")
	if err := os.WriteFile(path, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	_, err := newArtifactService(config.Config{Mode: "reconciler", ArtifactDir: path}, artifactWiringStore{})
	if err == nil {
		t.Fatal("invalid artifact storage root accepted")
	}
}

func TestHarvestWiringUsesLazyStepsInOrder(t *testing.T) {
	cfg := config.Config{
		ToolSnapshotMaxRecords: 12, ToolSnapshotMaxBytes: 2048, ArtifactMaxBytes: 4096,
	}
	toolSnapshotStep, artifactImportStep, steps := newHarvestSteps(cfg)
	if toolSnapshotStep.Store != nil || artifactImportStep.Importer != nil {
		t.Fatal("harvest dependencies must be injected after store and artifact service construction")
	}
	if toolSnapshotStep.MaxRecords != cfg.ToolSnapshotMaxRecords || toolSnapshotStep.MaxBytes != cfg.ToolSnapshotMaxBytes ||
		artifactImportStep.MaxBytes != cfg.ArtifactMaxBytes {
		t.Fatal("harvest step limits not wired")
	}
	if len(steps) != 2 || steps[0] != toolSnapshotStep || steps[1] != artifactImportStep {
		t.Fatalf("unexpected shared harvest steps: %#v", steps)
	}
	if names := worker.HarvestStepNames(steps); len(names) != 2 ||
		names[0] != "toolCalls" || names[1] != "artifacts" {
		t.Fatalf("harvest step names = %v", names)
	}
}
