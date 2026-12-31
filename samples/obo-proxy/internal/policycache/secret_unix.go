//go:build unix

package policycache

import (
	"context"
	"io"
	"maps"
	"os"
	"path/filepath"
	"strings"

	"golang.org/x/sys/unix"
)

type DirectorySecretReader struct {
	root  string
	files map[Credential]string
}

// NewDirectorySecretReader binds each reference and version to a relative file
// in a trusted, read-only mount. Each version must have an immutable file key.
func NewDirectorySecretReader(root string, files map[Credential]string) (*DirectorySecretReader, error) {
	resolved, err := filepath.EvalSymlinks(root)
	if err != nil {
		return nil, ErrCredentialUnavailable
	}
	resolved, err = filepath.Abs(resolved)
	if err != nil {
		return nil, ErrCredentialUnavailable
	}
	for credential, name := range files {
		if !credential.valid() || !filepath.IsLocal(name) || filepath.Clean(name) != name || name == "." {
			return nil, ErrCredentialUnavailable
		}
	}
	return &DirectorySecretReader{resolved, maps.Clone(files)}, nil
}

func (r *DirectorySecretReader) ReadSecret(ctx context.Context, credential Credential) (Sensitive, error) {
	name, ok := r.files[credential]
	if !ok || ctx.Err() != nil {
		return Sensitive{}, ErrCredentialUnavailable
	}
	// Resolve kubelet's symlinks first. The descriptor walk rejects any link
	// introduced after resolution, including links in intermediate directories.
	resolved, err := filepath.EvalSymlinks(filepath.Join(r.root, name))
	if err != nil {
		return Sensitive{}, ErrCredentialUnavailable
	}
	relative, err := filepath.Rel(r.root, resolved)
	if err != nil || !filepath.IsLocal(relative) {
		return Sensitive{}, ErrCredentialUnavailable
	}
	file := openProjectedFile(r.root, relative)
	if file == nil {
		return Sensitive{}, ErrCredentialUnavailable
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil || !info.Mode().IsRegular() {
		return Sensitive{}, ErrCredentialUnavailable
	}
	const maxSecretSize = 1 << 20
	data, err := io.ReadAll(io.LimitReader(file, maxSecretSize+1))
	if err != nil || len(data) == 0 || len(data) > maxSecretSize || ctx.Err() != nil {
		return Sensitive{}, ErrCredentialUnavailable
	}
	defer clear(data)
	return NewSensitive(string(data)), nil
}

func openProjectedFile(root, relative string) *os.File {
	const flags = unix.O_RDONLY | unix.O_CLOEXEC | unix.O_NOFOLLOW | unix.O_NONBLOCK
	fd, err := unix.Open(root, flags|unix.O_DIRECTORY, 0)
	if err != nil {
		return nil
	}
	for {
		name, rest, more := strings.Cut(relative, string(filepath.Separator))
		mode := flags
		if more {
			mode |= unix.O_DIRECTORY
		}
		next, err := unix.Openat(fd, name, mode, 0)
		unix.Close(fd)
		if err != nil {
			return nil
		}
		if !more {
			return os.NewFile(uintptr(next), name)
		}
		fd, relative = next, rest
	}
}
