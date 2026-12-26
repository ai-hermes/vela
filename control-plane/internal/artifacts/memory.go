package artifacts

import (
	"bytes"
	"context"
	"io"
	"sync"
)

// MemoryBlobStore is an in-memory BlobStore for tests. It enforces the same
// size/empty bounds and staging semantics as FileStore.
type MemoryBlobStore struct {
	mu      sync.Mutex
	objects map[string][]byte
}

func NewMemoryBlobStore() *MemoryBlobStore {
	return &MemoryBlobStore{objects: make(map[string][]byte)}
}

type memoryStagedBlob struct {
	store   *MemoryBlobStore
	key     string
	data    []byte
	sha     string
	aborted bool
}

func (b *memoryStagedBlob) Size() int64    { return int64(len(b.data)) }
func (b *memoryStagedBlob) SHA256() string { return b.sha }
func (b *memoryStagedBlob) Abort() error   { b.aborted = true; b.data = nil; return nil }
func (b *memoryStagedBlob) Commit() error {
	if b.aborted || b.data == nil {
		return ErrStorageUnavailable
	}
	b.store.mu.Lock()
	b.store.objects[b.key] = append([]byte(nil), b.data...)
	b.store.mu.Unlock()
	b.data = nil
	return nil
}

func (s *MemoryBlobStore) Stage(ctx context.Context, key string, reader io.Reader, maxBytes int64) (StagedBlob, error) {
	return s.stage(ctx, key, reader, maxBytes, false)
}

func (s *MemoryBlobStore) StageEmpty(ctx context.Context, key string, reader io.Reader) (StagedBlob, error) {
	return s.stage(ctx, key, reader, 0, true)
}

func (s *MemoryBlobStore) stage(ctx context.Context, key string, reader io.Reader, maxBytes int64, allowEmpty bool) (StagedBlob, error) {
	if s == nil || (!allowEmpty && maxBytes <= 0) || !validStorageKey(key) {
		return nil, ErrStorageUnavailable
	}
	hasher := newSHA256()
	var buffer bytes.Buffer
	limited := io.LimitReader(contextReader{ctx: ctx, reader: reader}, maxBytes+1)
	written, err := io.Copy(io.MultiWriter(&buffer, hasher), limited)
	if err != nil {
		return nil, err
	}
	if allowEmpty && written > 0 {
		return nil, ErrBlobNotEmpty
	}
	if written > maxBytes {
		return nil, ErrBlobTooLarge
	}
	if !allowEmpty && written == 0 {
		return nil, ErrBlobEmpty
	}
	data := append([]byte{}, buffer.Bytes()...)
	return &memoryStagedBlob{store: s, key: key, data: data, sha: digestHex(hasher.Sum(nil))}, nil
}

func (s *MemoryBlobStore) Open(ctx context.Context, key string) (io.ReadCloser, int64, error) {
	if err := ctx.Err(); err != nil {
		return nil, 0, err
	}
	s.mu.Lock()
	data, ok := s.objects[key]
	copyData := append([]byte(nil), data...)
	s.mu.Unlock()
	if !ok {
		return nil, 0, ErrBlobNotFound
	}
	return io.NopCloser(bytes.NewReader(copyData)), int64(len(copyData)), nil
}

func (s *MemoryBlobStore) Delete(ctx context.Context, key string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.objects[key]; !ok {
		return ErrBlobNotFound
	}
	delete(s.objects, key)
	return nil
}
