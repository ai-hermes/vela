package security

import (
	"bytes"
	"crypto/rand"
	"encoding/base64"
	"encoding/hex"
	"testing"
)

func mustKey(t *testing.T) []byte {
	t.Helper()
	k := make([]byte, KeySize)
	if _, err := rand.Read(k); err != nil {
		t.Fatal(err)
	}
	return k
}

func TestParseKeyFormats(t *testing.T) {
	k := mustKey(t)
	encodings := []string{
		base64.StdEncoding.EncodeToString(k),
		base64.RawStdEncoding.EncodeToString(k),
		base64.URLEncoding.EncodeToString(k),
		base64.RawURLEncoding.EncodeToString(k),
		hex.EncodeToString(k),
	}
	for i, enc := range encodings {
		got, err := ParseKey(enc)
		if err != nil {
			t.Fatalf("ParseKey(format %d): %v", i, err)
		}
		if !bytes.Equal(got, k) {
			t.Fatalf("ParseKey(format %d) mismatch", i)
		}
	}
	// wrong size
	if _, err := ParseKey(base64.StdEncoding.EncodeToString([]byte("short"))); err == nil {
		t.Fatal("ParseKey(short) = nil, want error")
	}
	if _, err := ParseKey("not-base64!!"); err == nil {
		t.Fatal("ParseKey(garbage) = nil, want error")
	}
}

func TestKeyRingEncryptDecrypt(t *testing.T) {
	ring, err := NewKeyRing(map[int][]byte{1: mustKey(t)}, 1)
	if err != nil {
		t.Fatal(err)
	}
	plain := []byte("super-secret-client-secret")
	aad := ProviderAAD("tenant-a", "provider-1")
	version, sealed, err := ring.Encrypt(plain, aad)
	if err != nil {
		t.Fatal(err)
	}
	if version != 1 {
		t.Fatalf("version = %d, want 1", version)
	}
	if bytes.Contains(sealed, plain) {
		t.Fatal("ciphertext contains plaintext")
	}
	got, err := ring.Decrypt(version, sealed, aad)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, plain) {
		t.Fatalf("roundtrip mismatch: got %q want %q", got, plain)
	}
}

func TestKeyRingAADBindsProvider(t *testing.T) {
	ring, err := NewKeyRing(map[int][]byte{1: mustKey(t)}, 1)
	if err != nil {
		t.Fatal(err)
	}
	version, sealed, err := ring.Encrypt([]byte("secret"), ProviderAAD("tenant-a", "p1"))
	if err != nil {
		t.Fatal(err)
	}
	// Same key/version but a different provider/tenant must not decrypt.
	if _, err := ring.Decrypt(version, sealed, ProviderAAD("tenant-a", "p2")); err == nil {
		t.Fatal("decrypt with different provider AAD succeeded")
	}
	if _, err := ring.Decrypt(version, sealed, ProviderAAD("tenant-b", "p1")); err == nil {
		t.Fatal("decrypt with different tenant AAD succeeded")
	}
	if _, err := ring.Decrypt(version, sealed, nil); err == nil {
		t.Fatal("decrypt with nil AAD succeeded")
	}
}

func TestKeyRingRotation(t *testing.T) {
	k1, k2 := mustKey(t), mustKey(t)
	ring, err := NewKeyRing(map[int][]byte{1: k1, 2: k2}, 1)
	if err != nil {
		t.Fatal(err)
	}
	aad := ProviderAAD("tenant-a", "p1")
	_, sealed, err := ring.Encrypt([]byte("old-secret"), aad)
	if err != nil {
		t.Fatal(err)
	}

	// Rotate: previous key becomes version 1, current becomes version 2.
	ring2, err := NewKeyRing(map[int][]byte{1: k1, 2: k2}, 2)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := ring2.Decrypt(1, sealed, aad); err != nil || string(got) != "old-secret" {
		t.Fatalf("decrypt with previous key = %q, %v; want old-secret", got, err)
	}
	// New encryption uses the current (version 2) key.
	v2, sealed2, err := ring2.Encrypt([]byte("new-secret"), aad)
	if err != nil || v2 != 2 {
		t.Fatalf("encrypt after rotation version = %d, %v; want 2", v2, err)
	}
	if got, err := ring2.Decrypt(2, sealed2, aad); err != nil || string(got) != "new-secret" {
		t.Fatalf("decrypt new = %q, %v", got, err)
	}
}

func TestKeyRingUnknownVersionAndCorruption(t *testing.T) {
	ring, _ := NewKeyRing(map[int][]byte{1: mustKey(t)}, 1)
	aad := ProviderAAD("tenant-a", "p1")
	if _, err := ring.Decrypt(9, []byte("whatever"), aad); err == nil {
		t.Fatal("Decrypt(unknown version) = nil, want ErrKeyUnavailable")
	}
	_, sealed, _ := ring.Encrypt([]byte("plain"), aad)
	// flip a byte in the ciphertext
	corrupt := append([]byte(nil), sealed...)
	corrupt[len(corrupt)-1] ^= 0xff
	if _, err := ring.Decrypt(1, corrupt, aad); err == nil {
		t.Fatal("Decrypt(corrupt) = nil, want ErrKeyUnavailable")
	}
	if _, err := ring.Decrypt(1, []byte("tooshort"), aad); err == nil {
		t.Fatal("Decrypt(short) = nil, want ErrKeyUnavailable")
	}
}

func TestKeyRingNilSafe(t *testing.T) {
	var ring *KeyRing
	if v := ring.CurrentVersion(); v != 0 {
		t.Fatalf("nil CurrentVersion = %d, want 0", v)
	}
	if _, _, err := ring.Encrypt([]byte("plain"), []byte("aad")); err != ErrKeyUnavailable {
		t.Fatalf("nil Encrypt err = %v, want ErrKeyUnavailable", err)
	}
	if _, err := ring.Decrypt(1, []byte("cipher"), []byte("aad")); err != ErrKeyUnavailable {
		t.Fatalf("nil Decrypt err = %v, want ErrKeyUnavailable", err)
	}
	empty := &KeyRing{current: 1, keys: map[int][]byte{}}
	if _, _, err := empty.Encrypt([]byte("plain"), []byte("aad")); err != ErrKeyUnavailable {
		t.Fatalf("empty Encrypt err = %v, want ErrKeyUnavailable", err)
	}
	if _, err := empty.Decrypt(1, []byte("cipher"), []byte("aad")); err != ErrKeyUnavailable {
		t.Fatalf("empty Decrypt err = %v, want ErrKeyUnavailable", err)
	}
}

func TestNewKeyRingValidation(t *testing.T) {
	if _, err := NewKeyRing(nil, 1); err == nil {
		t.Fatal("NewKeyRing(empty) = nil, want error")
	}
	if _, err := NewKeyRing(map[int][]byte{1: mustKey(t)}, 2); err == nil {
		t.Fatal("NewKeyRing(missing current) = nil, want error")
	}
	if _, err := NewKeyRing(map[int][]byte{1: []byte("short")}, 1); err == nil {
		t.Fatal("NewKeyRing(wrong size) = nil, want error")
	}
}
