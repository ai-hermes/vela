package main

import (
	"github.com/ai-hermes/vela/control-plane/internal/artifacts"
	"github.com/ai-hermes/vela/control-plane/internal/config"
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
