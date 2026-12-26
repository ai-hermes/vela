package main

import (
	"github.com/ai-hermes/vela/control-plane/internal/artifacts"
	"github.com/ai-hermes/vela/control-plane/internal/config"
	"github.com/ai-hermes/vela/control-plane/internal/worker"
)

func newArtifactService(cfg config.Config, db artifacts.Store) (*artifacts.Service, error) {
	if cfg.Mode != "all" && cfg.Mode != "api" && cfg.Mode != "reconciler" {
		return nil, nil
	}
	blobStore, err := artifacts.NewFileStore(cfg.ArtifactDir)
	if err != nil {
		return nil, err
	}
	return &artifacts.Service{
		Store: db, Blobs: blobStore, Keys: cfg.ArtifactKeys,
		MaxBytes: cfg.ArtifactMaxBytes, URLTTL: cfg.ArtifactURLTTL,
		AgentArtifactTTL: cfg.AgentArtifactTTL,
	}, nil
}

func newHarvestSteps(cfg config.Config) (*worker.ToolSnapshotStep, *worker.ArtifactImportStep, []worker.HarvestStep) {
	toolSnapshotStep := worker.NewToolSnapshotStep(nil, cfg.ToolSnapshotMaxRecords, cfg.ToolSnapshotMaxBytes)
	artifactImportStep := worker.NewArtifactImportStep(nil, cfg.ArtifactMaxBytes)
	return toolSnapshotStep, artifactImportStep, []worker.HarvestStep{toolSnapshotStep, artifactImportStep}
}
