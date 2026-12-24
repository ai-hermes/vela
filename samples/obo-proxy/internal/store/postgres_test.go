package store

import (
	"context"
	"os"
	"testing"
	"time"
)

// TestPostgresStore runs when OBO_TEST_POSTGRES_URL points at a reachable
// PostgreSQL (e.g. the runtime pg:up compose instance). It is skipped
// otherwise, keeping the default `go test ./...` free of external services.
func TestPostgresStore(t *testing.T) {
	url := os.Getenv("OBO_TEST_POSTGRES_URL")
	if url == "" {
		t.Skip("OBO_TEST_POSTGRES_URL not set; skipping Postgres store tests")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	// Use a dedicated, disposable schema suffix to avoid clobbering anything.
	store, err := NewPostgres(ctx, url, true)
	if err != nil {
		t.Fatalf("NewPostgres: %v", err)
	}
	defer store.Close()

	runStoreTests(t, func(t *testing.T) Store {
		sub, err := NewPostgres(ctx, url, true)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { sub.Close() })
		return sub
	})
}
