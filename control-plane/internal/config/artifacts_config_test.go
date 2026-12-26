package config

import (
	"encoding/base64"
	"strings"
	"testing"
	"time"
)

func artifactKey(fill byte) string {
	raw := make([]byte, 32)
	for i := range raw {
		raw[i] = fill
	}
	return base64.StdEncoding.EncodeToString(raw)
}

func TestArtifactConfigDefaultsAndOptionalKey(t *testing.T) {
	t.Setenv("CONTROL_ARTIFACT_SIGNING_KEY", "")
	t.Setenv("CONTROL_ARTIFACT_SIGNING_KEY_PREVIOUS", "")
	t.Setenv("CONTROL_ARTIFACT_SIGNING_KEY_VERSION", "")
	t.Setenv("CONTROL_ARTIFACT_SIGNING_KEY_PREVIOUS_VERSION", "")
	cfg := loadDefaults(t)
	if cfg.ArtifactMaxBytes != 64<<20 {
		t.Fatalf("ArtifactMaxBytes = %d", cfg.ArtifactMaxBytes)
	}
	if cfg.ArtifactURLTTL != 15*time.Minute {
		t.Fatalf("ArtifactURLTTL = %v", cfg.ArtifactURLTTL)
	}
	if cfg.AgentArtifactTTL != 720*time.Hour {
		t.Fatalf("AgentArtifactTTL = %v", cfg.AgentArtifactTTL)
	}
	if cfg.ArtifactDir != "/var/lib/vela/artifacts" {
		t.Fatalf("ArtifactDir = %q", cfg.ArtifactDir)
	}
	if cfg.ArtifactSigningKeyVersion != 0 {
		t.Fatalf("ArtifactSigningKeyVersion = %d, want 0 when key absent", cfg.ArtifactSigningKeyVersion)
	}
}

func TestArtifactConfigImportModesDoNotRequireSigningKey(t *testing.T) {
	loadDefaults(t)
	t.Setenv("CONTROL_ARTIFACT_SIGNING_KEY", "")
	t.Setenv("CONTROL_ARTIFACT_SIGNING_KEY_PREVIOUS", "")
	t.Setenv("CONTROL_ARTIFACT_SIGNING_KEY_VERSION", "")
	t.Setenv("CONTROL_ARTIFACT_SIGNING_KEY_PREVIOUS_VERSION", "")
	for _, mode := range []string{"all", "api", "reconciler"} {
		t.Setenv("CONTROL_MODE", mode)
		cfg, err := Load()
		if err != nil {
			t.Fatalf("mode %q: %v", mode, err)
		}
		if cfg.ArtifactKeys != nil || cfg.ArtifactDir == "" {
			t.Fatalf("mode %q artifact config = %+v", mode, cfg)
		}
	}
}

func TestArtifactConfigOverridesRotationAndValidation(t *testing.T) {
	t.Setenv("CONTROL_ARTIFACT_SIGNING_KEY", artifactKey(1))
	t.Setenv("CONTROL_ARTIFACT_SIGNING_KEY_PREVIOUS", "")
	t.Setenv("CONTROL_ARTIFACT_SIGNING_KEY_VERSION", "")
	t.Setenv("CONTROL_ARTIFACT_SIGNING_KEY_PREVIOUS_VERSION", "")
	t.Setenv("CONTROL_ARTIFACT_MAX_BYTES", "2048")
	t.Setenv("CONTROL_ARTIFACT_URL_TTL", "2m")
	t.Setenv("CONTROL_AGENT_ARTIFACT_TTL", "48h")
	t.Setenv("CONTROL_ARTIFACT_DIR", "/tmp/vela-artifacts-test")
	cfg := loadDefaults(t)
	if cfg.ArtifactMaxBytes != 2048 || cfg.ArtifactURLTTL != 2*time.Minute || cfg.AgentArtifactTTL != 48*time.Hour ||
		cfg.ArtifactDir != "/tmp/vela-artifacts-test" || cfg.ArtifactSigningKeyVersion != 1 {
		t.Fatalf("artifact overrides = %+v", cfg)
	}

	// Previous key without an explicit version selects version 2 and maps the
	// previous key to version 1.
	t.Setenv("CONTROL_ARTIFACT_SIGNING_KEY_PREVIOUS", artifactKey(2))
	cfg = loadDefaults(t)
	if cfg.ArtifactSigningKeyVersion != 2 || cfg.ArtifactSigningKeyPreviousVersion != 1 {
		t.Fatalf("version with previous = %d previous %d, want 2/1",
			cfg.ArtifactSigningKeyVersion, cfg.ArtifactSigningKeyPreviousVersion)
	}
	t.Setenv("CONTROL_ARTIFACT_SIGNING_KEY_VERSION", "3")
	cfg = loadDefaults(t)
	if cfg.ArtifactSigningKeyVersion != 3 || cfg.ArtifactSigningKeyPreviousVersion != 2 {
		t.Fatalf("explicit version = %d previous %d, want 3/2",
			cfg.ArtifactSigningKeyVersion, cfg.ArtifactSigningKeyPreviousVersion)
	}
	// Explicit previous version supports non-contiguous rotation mappings.
	t.Setenv("CONTROL_ARTIFACT_SIGNING_KEY_PREVIOUS_VERSION", "1")
	cfg = loadDefaults(t)
	if cfg.ArtifactSigningKeyVersion != 3 || cfg.ArtifactSigningKeyPreviousVersion != 1 {
		t.Fatalf("explicit previous version = %d/%d, want 3/1",
			cfg.ArtifactSigningKeyVersion, cfg.ArtifactSigningKeyPreviousVersion)
	}
	// Previous version must be positive and less than current.
	for _, invalid := range []string{"0", "-1", "3", "4", "x"} {
		t.Setenv("CONTROL_ARTIFACT_SIGNING_KEY_PREVIOUS_VERSION", invalid)
		if _, err := Load(); err == nil {
			t.Fatalf("invalid previous version %q accepted", invalid)
		}
	}
	t.Setenv("CONTROL_ARTIFACT_SIGNING_KEY_PREVIOUS_VERSION", "")

	for _, invalid := range []string{"short", strings.Repeat("0", 62)} {
		t.Setenv("CONTROL_ARTIFACT_SIGNING_KEY", invalid)
		if _, err := Load(); err == nil {
			t.Fatalf("malformed artifact signing key %q accepted", invalid)
		}
	}
	t.Setenv("CONTROL_ARTIFACT_SIGNING_KEY", artifactKey(1))
	t.Setenv("CONTROL_ARTIFACT_SIGNING_KEY_VERSION", "0")
	if _, err := Load(); err == nil {
		t.Fatal("version 0 accepted")
	}
	t.Setenv("CONTROL_ARTIFACT_SIGNING_KEY_VERSION", "1")
	t.Setenv("CONTROL_ARTIFACT_SIGNING_KEY_PREVIOUS", artifactKey(2))
	if _, err := Load(); err == nil {
		t.Fatal("previous key with version 1 accepted")
	}

	t.Setenv("CONTROL_ARTIFACT_SIGNING_KEY", "")
	t.Setenv("CONTROL_ARTIFACT_SIGNING_KEY_PREVIOUS", artifactKey(2))
	t.Setenv("CONTROL_ARTIFACT_SIGNING_KEY_VERSION", "")
	if _, err := Load(); err == nil {
		t.Fatal("previous key without current key accepted")
	}
	t.Setenv("CONTROL_ARTIFACT_SIGNING_KEY_PREVIOUS", "")
	t.Setenv("CONTROL_ARTIFACT_SIGNING_KEY_PREVIOUS_VERSION", "1")
	if _, err := Load(); err == nil {
		t.Fatal("previous version without previous key accepted")
	}
	t.Setenv("CONTROL_ARTIFACT_SIGNING_KEY_VERSION", "2")
	t.Setenv("CONTROL_ARTIFACT_SIGNING_KEY_PREVIOUS_VERSION", "")
	if _, err := Load(); err == nil {
		t.Fatal("version without current key accepted")
	}
	t.Setenv("CONTROL_ARTIFACT_SIGNING_KEY_VERSION", "")
	t.Setenv("CONTROL_ARTIFACT_MAX_BYTES", "0")
	if _, err := Load(); err == nil {
		t.Fatal("zero max bytes accepted")
	}
	t.Setenv("CONTROL_ARTIFACT_MAX_BYTES", "1024")
	t.Setenv("CONTROL_ARTIFACT_URL_TTL", "0s")
	if _, err := Load(); err == nil {
		t.Fatal("zero URL TTL accepted")
	}
	t.Setenv("CONTROL_ARTIFACT_URL_TTL", "2m")
	t.Setenv("CONTROL_AGENT_ARTIFACT_TTL", "0")
	cfg = loadDefaults(t)
	if cfg.AgentArtifactTTL != 0 {
		t.Fatalf("zero Agent artifact TTL = %v", cfg.AgentArtifactTTL)
	}
	t.Setenv("CONTROL_AGENT_ARTIFACT_TTL", "-1h")
	if _, err := Load(); err == nil {
		t.Fatal("negative Agent artifact TTL accepted")
	}
}
