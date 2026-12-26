package artifacts

import (
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"
)

// FileStore stores artifacts as regular files beneath a configured root.
// Keys are validated and confined to the root; local paths never appear in
// returned errors so they cannot leak into API responses or audit logs.
// Multiple API replicas require this root to be a shared volume mounted on
// every replica (e.g. ReadWriteMany PVC): with separate local directories,
// Delete on one replica treats a missing local file as success while bytes
// remain untracked on peer replicas.
type FileStore struct {
	root string
}

func NewFileStore(root string) (*FileStore, error) {
	root = strings.TrimSpace(root)
	if root == "" {
		return nil, ErrStorageUnavailable
	}
	absolute, err := filepath.Abs(root)
	if err != nil {
		return nil, ErrStorageUnavailable
	}
	absolute = filepath.Clean(absolute)
	if err := os.MkdirAll(absolute, 0o750); err != nil {
		return nil, ErrStorageUnavailable
	}
	info, err := os.Lstat(absolute)
	if err != nil || !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
		return nil, ErrStorageUnavailable
	}
	return &FileStore{root: absolute}, nil
}

func validStorageKey(key string) bool {
	if key == "" || len(key) > 256 || strings.ContainsAny(key, "\\\x00") || strings.HasPrefix(key, "/") {
		return false
	}
	for _, segment := range strings.Split(key, "/") {
		if segment == "" || segment == "." || segment == ".." || strings.HasPrefix(segment, ".") || len(segment) > 128 {
			return false
		}
		for i := 0; i < len(segment); i++ {
			c := segment[i]
			if (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '-' || c == '_' || c == '.' {
				continue
			}
			return false
		}
	}
	return true
}

func (s *FileStore) resolve(key string) (string, error) {
	if s == nil || s.root == "" || !validStorageKey(key) {
		return "", ErrStorageUnavailable
	}
	target := filepath.Join(s.root, filepath.FromSlash(key))
	rel, err := filepath.Rel(s.root, target)
	if err != nil || rel == "." || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) || filepath.IsAbs(rel) {
		return "", ErrStorageUnavailable
	}
	return target, nil
}

type contextReader struct {
	ctx    context.Context
	reader io.Reader
}

func (r contextReader) Read(p []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	return r.reader.Read(p)
}

type fileStagedBlob struct {
	store     *FileStore
	finalPath string
	tempPath  string
	size      int64
	sha       string
	closed    bool
}

func (b *fileStagedBlob) Size() int64    { return b.size }
func (b *fileStagedBlob) SHA256() string { return b.sha }

func (b *fileStagedBlob) Commit() error {
	if b.closed {
		return ErrStorageUnavailable
	}
	b.closed = true
	if err := os.Chmod(b.tempPath, 0o640); err != nil {
		_ = os.Remove(b.tempPath)
		return ErrStorageUnavailable
	}
	if err := os.Rename(b.tempPath, b.finalPath); err != nil {
		_ = os.Remove(b.tempPath)
		return ErrStorageUnavailable
	}
	return nil
}

func (b *fileStagedBlob) Abort() error {
	if b.closed {
		return nil
	}
	b.closed = true
	_ = os.Remove(b.tempPath)
	return nil
}

func (s *FileStore) Stage(ctx context.Context, key string, reader io.Reader, maxBytes int64) (StagedBlob, error) {
	return s.stage(ctx, key, reader, maxBytes, false)
}

func (s *FileStore) StageEmpty(ctx context.Context, key string, reader io.Reader) (StagedBlob, error) {
	return s.stage(ctx, key, reader, 0, true)
}

func (s *FileStore) stage(ctx context.Context, key string, reader io.Reader, maxBytes int64, allowEmpty bool) (StagedBlob, error) {
	if s == nil || (!allowEmpty && maxBytes <= 0) {
		return nil, ErrStorageUnavailable
	}
	finalPath, err := s.resolve(key)
	if err != nil {
		return nil, err
	}
	dir := filepath.Dir(finalPath)
	if err := os.MkdirAll(dir, 0o750); err != nil {
		return nil, ErrStorageUnavailable
	}
	if info, err := os.Lstat(dir); err != nil || !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
		return nil, ErrStorageUnavailable
	}
	temp, err := os.CreateTemp(dir, ".tmp-*")
	if err != nil {
		return nil, ErrStorageUnavailable
	}
	tempPath := temp.Name()
	cleanup := func() {
		_ = temp.Close()
		_ = os.Remove(tempPath)
	}
	hasher := newSHA256()
	limited := io.LimitReader(contextReader{ctx: ctx, reader: reader}, maxBytes+1)
	written, copyErr := io.Copy(io.MultiWriter(temp, hasher), limited)
	if copyErr != nil {
		cleanup()
		if errors.Is(copyErr, context.Canceled) || errors.Is(copyErr, context.DeadlineExceeded) {
			return nil, copyErr
		}
		return nil, ErrStorageUnavailable
	}
	if allowEmpty && written > 0 {
		cleanup()
		return nil, ErrBlobNotEmpty
	}
	if written > maxBytes {
		cleanup()
		return nil, ErrBlobTooLarge
	}
	if !allowEmpty && written == 0 {
		cleanup()
		return nil, ErrBlobEmpty
	}
	if err := temp.Sync(); err != nil {
		cleanup()
		return nil, ErrStorageUnavailable
	}
	if err := temp.Close(); err != nil {
		_ = os.Remove(tempPath)
		return nil, ErrStorageUnavailable
	}
	return &fileStagedBlob{
		store: s, finalPath: finalPath, tempPath: tempPath,
		size: written, sha: digestHex(hasher.Sum(nil)),
	}, nil
}

func (s *FileStore) Open(ctx context.Context, key string) (io.ReadCloser, int64, error) {
	if err := ctx.Err(); err != nil {
		return nil, 0, err
	}
	target, err := s.resolve(key)
	if err != nil {
		return nil, 0, err
	}
	info, err := os.Lstat(target)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, 0, ErrBlobNotFound
		}
		return nil, 0, ErrStorageUnavailable
	}
	if !info.Mode().IsRegular() || info.Mode()&os.ModeSymlink != 0 {
		return nil, 0, ErrBlobNotFound
	}
	file, err := os.Open(target)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, 0, ErrBlobNotFound
		}
		return nil, 0, ErrStorageUnavailable
	}
	return file, info.Size(), nil
}

func (s *FileStore) Delete(ctx context.Context, key string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	target, err := s.resolve(key)
	if err != nil {
		return err
	}
	if err := os.Remove(target); err != nil {
		if os.IsNotExist(err) {
			return ErrBlobNotFound
		}
		return ErrStorageUnavailable
	}
	return nil
}

// CleanupStaleTemps removes crash-left `.tmp-*` staging files older than
// maxAge beneath the configured root. Only regular files contained in the root
// are considered; symlinks, directories and files outside containment are
// never followed or removed.
func (s *FileStore) CleanupStaleTemps(ctx context.Context, maxAge time.Duration, now time.Time) (int, error) {
	if s == nil || s.root == "" || maxAge <= 0 {
		return 0, ErrStorageUnavailable
	}
	cutoff := now.Add(-maxAge)
	removed := 0
	var firstErr error
	var walk func(dir string) error
	walk = func(dir string) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		entries, err := os.ReadDir(dir)
		if err != nil {
			if firstErr == nil {
				firstErr = ErrStorageUnavailable
			}
			return nil
		}
		for _, entry := range entries {
			if err := ctx.Err(); err != nil {
				return err
			}
			path := filepath.Join(dir, entry.Name())
			rel, err := filepath.Rel(s.root, path)
			if err != nil || rel == "." || rel == ".." || filepath.IsAbs(rel) ||
				strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
				continue
			}
			info, err := os.Lstat(path)
			if err != nil || info.Mode()&os.ModeSymlink != 0 {
				continue
			}
			if info.IsDir() {
				if err := walk(path); err != nil {
					return err
				}
				continue
			}
			if !info.Mode().IsRegular() || !strings.HasPrefix(entry.Name(), ".tmp-") {
				continue
			}
			if !info.ModTime().Before(cutoff) {
				continue
			}
			if err := os.Remove(path); err != nil {
				if firstErr == nil {
					firstErr = ErrStorageUnavailable
				}
				continue
			}
			removed++
		}
		return nil
	}
	if err := walk(s.root); err != nil {
		return removed, err
	}
	return removed, firstErr
}
