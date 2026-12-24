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
	version, sealed, err := ring.Encrypt(plain)
	if err != nil {
		t.Fatal(err)
	}
	if version != 1 {
		t.Fatalf("version = %d, want 1", version)
	}
	if bytes.Contains(sealed, plain) {
		t.Fatal("ciphertext contains plaintext")
	}
	got, err := ring.Decrypt(version, sealed)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, plain) {
		t.Fatalf("roundtrip mismatch: got %q want %q", got, plain)
	}
}

func TestKeyRingRotation(t *testing.T) {
	k1, k2 := mustKey(t), mustKey(t)
	ring, err := NewKeyRing(map[int][]byte{1: k1, 2: k2}, 1)
	if err != nil {
		t.Fatal(err)
	}
	_, sealed, err := ring.Encrypt([]byte("old-secret"))
	if err != nil {
		t.Fatal(err)
	}

	// Rotate: previous key becomes version 1, current becomes version 2.
	ring2, err := NewKeyRing(map[int][]byte{1: k1, 2: k2}, 2)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := ring2.Decrypt(1, sealed); err != nil || string(got) != "old-secret" {
		t.Fatalf("decrypt with previous key = %q, %v; want old-secret", got, err)
	}
	// New encryption uses the current (version 2) key.
	v2, sealed2, err := ring2.Encrypt([]byte("new-secret"))
	if err != nil || v2 != 2 {
		t.Fatalf("encrypt after rotation version = %d, %v; want 2", v2, err)
	}
	if got, err := ring2.Decrypt(2, sealed2); err != nil || string(got) != "new-secret" {
		t.Fatalf("decrypt new = %q, %v", got, err)
	}
}

func TestKeyRingUnknownVersionAndCorruption(t *testing.T) {
	ring, _ := NewKeyRing(map[int][]byte{1: mustKey(t)}, 1)
	if _, err := ring.Decrypt(9, []byte("whatever")); err == nil {
		t.Fatal("Decrypt(unknown version) = nil, want ErrKeyUnavailable")
	}
	_, sealed, _ := ring.Encrypt([]byte("plain"))
	// flip a byte in the ciphertext
	corrupt := append([]byte(nil), sealed...)
	corrupt[len(corrupt)-1] ^= 0xff
	if _, err := ring.Decrypt(1, corrupt); err == nil {
		t.Fatal("Decrypt(corrupt) = nil, want ErrKeyUnavailable")
	}
	if _, err := ring.Decrypt(1, []byte("tooshort")); err == nil {
		t.Fatal("Decrypt(short) = nil, want ErrKeyUnavailable")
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
