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
