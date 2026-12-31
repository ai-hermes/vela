//go:build unix

package policycache

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestDirectorySecretReader(t *testing.T) {
	root := t.TempDir()
	const plaintext = "fixture-secret"
	versionDir := filepath.Join(root, "..version")
	if err := os.Mkdir(versionDir, 0700); err != nil {
		t.Fatal(err)
	}
	outside := filepath.Join(t.TempDir(), "outside")
	for _, file := range []string{filepath.Join(versionDir, "secret-v1"), outside} {
		if err := os.WriteFile(file, []byte(plaintext), 0600); err != nil {
			t.Fatal(err)
		}
	}
	for link, target := range map[string]string{"..data": "..version", "key": "..data/secret-v1", "escape": outside} {
		if err := os.Symlink(target, filepath.Join(root, link)); err != nil {
			t.Fatal(err)
		}
	}
	allowed, escape := Credential{"ref", "1"}, Credential{"ref", "2"}
	r, err := NewDirectorySecretReader(root, map[Credential]string{allowed: "key", escape: "escape"})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	value, err := r.ReadSecret(ctx, allowed)
	if err != nil || value.Reveal() != plaintext || strings.Contains(fmt.Sprintf("%v %#v %q", value, value, value), plaintext) {
		t.Fatalf("projected secret read or redaction failed, error %v", err)
	}
	for _, credential := range []Credential{escape, {plaintext, "1"}} {
		if value, err := r.ReadSecret(ctx, credential); err == nil || value.Reveal() != "" || strings.Contains(err.Error(), plaintext) {
			t.Fatal("escaping or unbound credential read was not safely denied")
		}
	}
}
