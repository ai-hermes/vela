package artifacts

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
)

func TestFileStoreStageOpenDeleteAndBounds(t *testing.T) {
	root := t.TempDir()
	store, err := NewFileStore(root)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	key := StorageKey("tenant-a", uuid.New())
	payload := []byte("artifact bytes")
	staged, err := store.Stage(ctx, key, bytes.NewReader(payload), int64(len(payload)))
	if err != nil {
		t.Fatal(err)
	}
	if staged.Size() != int64(len(payload)) || len(staged.SHA256()) != 64 {
		t.Fatalf("stage size=%d sha=%q", staged.Size(), staged.SHA256())
	}
	if err := staged.Commit(); err != nil {
		t.Fatal(err)
	}
	reader, size, err := store.Open(ctx, key)
	if err != nil {
		t.Fatal(err)
	}
	got, _ := io.ReadAll(reader)
	_ = reader.Close()
	if size != int64(len(payload)) || !bytes.Equal(got, payload) {
		t.Fatalf("open size=%d body=%q", size, got)
	}
	info, err := os.Stat(filepath.Join(root, filepath.FromSlash(key)))
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode().Perm() != 0o640 {
		t.Fatalf("file mode = %v, want 0640", info.Mode().Perm())
	}

	// Oversize and empty uploads fail without leaving temporary files.
	if _, err := store.Stage(ctx, key, strings.NewReader("12345"), 4); !errors.Is(err, ErrBlobTooLarge) {
		t.Fatalf("oversize error = %v", err)
	}
	if _, err := store.Stage(ctx, key, bytes.NewReader(nil), 4); !errors.Is(err, ErrBlobEmpty) {
		t.Fatalf("empty error = %v", err)
	}
	// Abort removes the staged temp file.
	aborted, err := store.Stage(ctx, key, strings.NewReader("replacement"), 100)
	if err != nil {
		t.Fatal(err)
	}
	if err := aborted.Abort(); err != nil {
		t.Fatal(err)
	}
	entries, err := os.ReadDir(filepath.Dir(filepath.Join(root, filepath.FromSlash(key))))
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range entries {
		if strings.HasPrefix(entry.Name(), ".tmp-") {
			t.Fatalf("temporary file left behind: %s", entry.Name())
		}
	}

	if err := store.Delete(ctx, key); err != nil {
		t.Fatal(err)
	}
	if _, _, err := store.Open(ctx, key); !errors.Is(err, ErrBlobNotFound) {
		t.Fatalf("open deleted error = %v", err)
	}
	if err := store.Delete(ctx, key); !errors.Is(err, ErrBlobNotFound) {
		t.Fatalf("delete missing error = %v", err)
	}
}

func TestFileStoreStageEmpty(t *testing.T) {
	store, err := NewFileStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	key := StorageKey("tenant-a", uuid.New())
	staged, err := store.StageEmpty(ctx, key, bytes.NewReader(nil))
	if err != nil {
		t.Fatal(err)
	}
	if staged.Size() != 0 || staged.SHA256() != "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855" {
		t.Fatalf("empty stage size=%d sha=%q", staged.Size(), staged.SHA256())
	}
	if err := staged.Commit(); err != nil {
		t.Fatal(err)
	}
	reader, size, err := store.Open(ctx, key)
	if err != nil {
		t.Fatal(err)
	}
	body, err := io.ReadAll(reader)
	_ = reader.Close()
	if err != nil || size != 0 || len(body) != 0 {
		t.Fatalf("empty open size=%d body=%q err=%v", size, body, err)
	}
	if _, err := store.StageEmpty(ctx, StorageKey("tenant-a", uuid.New()), strings.NewReader("x")); !errors.Is(err, ErrBlobNotEmpty) {
		t.Fatalf("nonempty stage error = %v", err)
	}
}

func TestFileStoreRejectsTraversalAndSymlinks(t *testing.T) {
	root := t.TempDir()
	store, err := NewFileStore(root)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	for _, key := range []string{
		"../escape", "a/../../escape", "/absolute", "a//b", ".hidden", "a/.hidden",
		`a\b`, "a\x00b", "",
	} {
		if _, err := store.Stage(ctx, key, strings.NewReader("x"), 10); !errors.Is(err, ErrStorageUnavailable) {
			t.Fatalf("Stage(%q) error = %v, want storage unavailable", key, err)
		}
		if _, _, err := store.Open(ctx, key); !errors.Is(err, ErrStorageUnavailable) {
			t.Fatalf("Open(%q) error = %v, want storage unavailable", key, err)
		}
	}

	// A symlink at the final object path is never followed.
	outside := filepath.Join(t.TempDir(), "secret.txt")
	if err := os.WriteFile(outside, []byte("outside"), 0o600); err != nil {
		t.Fatal(err)
	}
	key := StorageKey("tenant-a", uuid.New())
	finalPath := filepath.Join(root, filepath.FromSlash(key))
	if err := os.MkdirAll(filepath.Dir(finalPath), 0o750); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outside, finalPath); err != nil {
		t.Fatal(err)
	}
	if _, _, err := store.Open(ctx, key); !errors.Is(err, ErrBlobNotFound) {
		t.Fatalf("symlink open error = %v, want blob not found", err)
	}
}

func TestFileStoreCleanupStaleTemps(t *testing.T) {
	root := t.TempDir()
	store, err := NewFileStore(root)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	now := time.Date(2026, 12, 22, 12, 0, 0, 0, time.UTC)
	dir := filepath.Join(root, "tenant", "artifact")
	if err := os.MkdirAll(dir, 0o750); err != nil {
		t.Fatal(err)
	}
	stale := filepath.Join(dir, ".tmp-stale")
	fresh := filepath.Join(dir, ".tmp-fresh")
	normal := filepath.Join(dir, "object-file")
	for _, path := range []string{stale, fresh, normal} {
		if err := os.WriteFile(path, []byte("x"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	oldTime := now.Add(-2 * time.Hour)
	if err := os.Chtimes(stale, oldTime, oldTime); err != nil {
		t.Fatal(err)
	}
	if err := os.Chtimes(fresh, now.Add(-time.Minute), now.Add(-time.Minute)); err != nil {
		t.Fatal(err)
	}
	if err := os.Chtimes(normal, oldTime, oldTime); err != nil {
		t.Fatal(err)
	}
	// Symlinks inside the root are never followed or removed, and an outside
	// file is never touched.
	outsideDir := t.TempDir()
	outside := filepath.Join(outsideDir, ".tmp-outside")
	if err := os.WriteFile(outside, []byte("outside"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Chtimes(outside, oldTime, oldTime); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outsideDir, filepath.Join(root, "escape-link")); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outside, filepath.Join(dir, ".tmp-link")); err != nil {
		t.Fatal(err)
	}

	removed, err := store.CleanupStaleTemps(ctx, time.Hour, now)
	if err != nil || removed != 1 {
		t.Fatalf("cleanup removed=%d err=%v, want 1 nil", removed, err)
	}
	if _, err := os.Lstat(stale); !os.IsNotExist(err) {
		t.Fatalf("stale temp still exists: %v", err)
	}
	for _, kept := range []string{fresh, normal, outside} {
		if _, err := os.Lstat(kept); err != nil {
			t.Fatalf("cleanup removed %s: %v", kept, err)
		}
	}
	if _, err := os.Lstat(filepath.Join(dir, ".tmp-link")); err != nil {
		t.Fatalf("symlink temp affected: %v", err)
	}
	if _, err := store.CleanupStaleTemps(ctx, 0, now); !errors.Is(err, ErrStorageUnavailable) {
		t.Fatalf("zero maxAge error = %v", err)
	}
}

func TestMemoryBlobStoreMatchesBounds(t *testing.T) {
	store := NewMemoryBlobStore()
	ctx := context.Background()
	key := StorageKey("tenant-a", uuid.New())
	staged, err := store.Stage(ctx, key, strings.NewReader("hello"), 10)
	if err != nil {
		t.Fatal(err)
	}
	if err := staged.Commit(); err != nil {
		t.Fatal(err)
	}
	reader, size, err := store.Open(ctx, key)
	if err != nil || size != 5 {
		t.Fatalf("open size=%d err=%v", size, err)
	}
	body, _ := io.ReadAll(reader)
	_ = reader.Close()
	if string(body) != "hello" {
		t.Fatalf("body = %q", body)
	}
	if _, err := store.Stage(ctx, key, strings.NewReader("hello"), 4); !errors.Is(err, ErrBlobTooLarge) {
		t.Fatalf("oversize error = %v", err)
	}
}
