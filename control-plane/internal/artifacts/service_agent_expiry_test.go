package artifacts

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/google/uuid"
)

func agentArtifactForExpiry(now time.Time, ttl time.Duration) domain.Artifact {
	artifact := domain.Artifact{
		ID: uuid.New(), TenantID: "tenant-a", URI: "vela-artifact://artifacts/tenant-a/expiring",
		Name: "expiring.txt", MediaType: "text/plain", State: domain.ArtifactStateUploaded,
		Source: domain.ArtifactSourceAgent, CreatedAt: now, UpdatedAt: now,
		UploadExpiresAt: now, UploadedAt: &now,
	}
	if ttl > 0 {
		expiresAt := now.Add(ttl)
		artifact.ExpiresAt = &expiresAt
	}
	return artifact
}

func TestAgentArtifactExpiryBeforeAndAfterSweep(t *testing.T) {
	now := time.Date(2026, 12, 26, 12, 0, 0, 0, time.UTC)
	service, store, _ := newTestService(t, func() time.Time { return now })
	ctx := context.Background()
	artifact := agentArtifactForExpiry(now, time.Hour)
	store.items[artifact.ID] = artifact

	if _, err := service.Get(ctx, artifact.TenantID, artifact.ID); err != nil {
		t.Fatalf("get before expiry: %v", err)
	}
	if _, err := service.DownloadIntent(ctx, artifact.TenantID, artifact.ID); err != nil {
		t.Fatalf("download intent before expiry: %v", err)
	}

	now = now.Add(2 * time.Hour)
	if _, err := service.Get(ctx, artifact.TenantID, artifact.ID); !errors.Is(err, domain.ErrArtifactExpired) {
		t.Fatalf("get after expiry = %v, want expired", err)
	}
	if _, err := service.DownloadIntent(ctx, artifact.TenantID, artifact.ID); !errors.Is(err, domain.ErrArtifactExpired) {
		t.Fatalf("download intent after expiry = %v, want expired", err)
	}

	if _, err := service.SweepExpiredAgentArtifacts(ctx, 10); err != nil {
		t.Fatal(err)
	}
	if got := store.items[artifact.ID].State; got != domain.ArtifactStateDeleted {
		t.Fatalf("state after sweep = %s, want deleted", got)
	}
	if _, err := service.Get(ctx, artifact.TenantID, artifact.ID); !errors.Is(err, domain.ErrArtifactExpired) {
		t.Fatalf("get after sweep = %v, want expired", err)
	}
	if _, err := service.DownloadIntent(ctx, artifact.TenantID, artifact.ID); !errors.Is(err, domain.ErrArtifactExpired) {
		t.Fatalf("download intent after sweep = %v, want expired", err)
	}
}

func TestAgentArtifactExplicitDeleteBeforeExpiryStaysNotFound(t *testing.T) {
	now := time.Date(2026, 12, 26, 12, 0, 0, 0, time.UTC)
	service, store, _ := newTestService(t, func() time.Time { return now })
	ctx := context.Background()
	artifact := agentArtifactForExpiry(now, time.Hour)
	store.items[artifact.ID] = artifact

	if _, _, err := service.Delete(ctx, artifact.TenantID, artifact.ID); err != nil {
		t.Fatal(err)
	}
	if got := store.items[artifact.ID].State; got != domain.ArtifactStateDeleted {
		t.Fatalf("state after explicit delete = %s, want deleted", got)
	}

	now = now.Add(2 * time.Hour)
	if _, err := service.Get(ctx, artifact.TenantID, artifact.ID); !errors.Is(err, domain.ErrArtifactNotFound) {
		t.Fatalf("get after pre-expiry delete = %v, want not found", err)
	}
	if _, err := service.DownloadIntent(ctx, artifact.TenantID, artifact.ID); !errors.Is(err, domain.ErrArtifactNotFound) {
		t.Fatalf("download intent after pre-expiry delete = %v, want not found", err)
	}
}

func stringsReader(value string) *strings.Reader {
	return strings.NewReader(value)
}
