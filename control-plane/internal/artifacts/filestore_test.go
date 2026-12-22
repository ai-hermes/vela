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
