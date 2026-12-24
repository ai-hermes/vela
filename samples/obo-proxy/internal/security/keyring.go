package security

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
)

// ErrKeyUnavailable is the safe error returned when a ciphertext cannot be
// decrypted (unknown version, missing key, malformed/corrupt data). It never
// reveals key material or plaintext.
var ErrKeyUnavailable = errors.New("secret encryption key unavailable")

const (
	KeySize  = 32 // AES-256
	nonceLen = 12 // GCM standard nonce size
)

// ParseKey decodes a 32-byte key from base64 (standard, raw or URL) or a
// 64-character hex string.
func ParseKey(s string) ([]byte, error) {
	if s == "" {
		return nil, errors.New("empty key")
	}
	// A 64-character hex string is the unambiguous hex form (32 bytes); it
	// must be checked before base64 because 64 hex chars are also valid raw
	// base64 (which would decode to 48 bytes and be rejected).
	if len(s) == 64 {
		if raw, err := hex.DecodeString(s); err == nil {
			return requireKeySize(raw)
		}
	}
	for _, enc := range []*base64.Encoding{
		base64.StdEncoding, base64.RawStdEncoding,
		base64.URLEncoding, base64.RawURLEncoding,
	} {
		if raw, err := enc.DecodeString(s); err == nil {
			return requireKeySize(raw)
		}
	}
	return nil, errors.New("key is not valid base64 or hex")
}

func requireKeySize(raw []byte) ([]byte, error) {
	if len(raw) != KeySize {
		return nil, fmt.Errorf("key length %d, want %d bytes", len(raw), KeySize)
	}
	return raw, nil
}

// ProviderAAD binds a provider's encrypted client secret to its tenant and
// provider id so ciphertext copied between provider rows cannot be decrypted.
func ProviderAAD(tenant, providerID string) []byte {
	return []byte("obo-provider:v1\x00" + tenant + "\x00" + providerID)
}

// KeyRing holds the current and previous AES-256 keys. New secrets are sealed
// with the current key; decryption selects the key by the version recorded on
// the ciphertext, allowing rotation without re-encrypting in place.
type KeyRing struct {
	current int
	keys    map[int][]byte
}

// NewKeyRing builds a ring from version -> key material. At least the current
// version must be present; optional previous versions are used only for
// decryption.
func NewKeyRing(keys map[int][]byte, current int) (*KeyRing, error) {
	if len(keys) == 0 {
		return nil, errors.New("no keys provided")
	}
	if current < 1 {
		return nil, errors.New("current version must be >= 1")
	}
	if _, ok := keys[current]; !ok {
		return nil, errors.New("current key missing from key ring")
	}
	normalized := make(map[int][]byte, len(keys))
	for v, k := range keys {
		if len(k) != KeySize {
			return nil, fmt.Errorf("key version %d has length %d, want %d", v, len(k), KeySize)
		}
		normalized[v] = append([]byte(nil), k...)
	}
	return &KeyRing{current: current, keys: normalized}, nil
}

// CurrentVersion reports the version used for new encryption.
func (k *KeyRing) CurrentVersion() int {
	if k == nil {
		return 0
	}
	return k.current
}

// Encrypt seals plaintext with the current key and the supplied additional
// authenticated data (AAD), returning the key version and the ciphertext
// (nonce || GCM ciphertext). A nil or empty key ring returns ErrKeyUnavailable
// instead of panicking.
func (k *KeyRing) Encrypt(plaintext, aad []byte) (int, []byte, error) {
	if k == nil || len(k.keys) == 0 {
		return 0, nil, ErrKeyUnavailable
	}
	key, ok := k.keys[k.current]
	if !ok {
		return 0, nil, ErrKeyUnavailable
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		return 0, nil, ErrKeyUnavailable
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return 0, nil, ErrKeyUnavailable
	}
	nonce := make([]byte, nonceLen)
	if _, err := io.ReadFull(rand.Reader, nonce); err != nil {
		return 0, nil, err
	}
	sealed := gcm.Seal(nonce, nonce, plaintext, aad)
	return k.current, sealed, nil
}

// Decrypt opens a ciphertext produced by Encrypt using the key recorded in
// version (current or previous) and the same AAD. A nil or empty key ring
// returns ErrKeyUnavailable instead of panicking.
func (k *KeyRing) Decrypt(version int, ciphertext, aad []byte) ([]byte, error) {
	if k == nil || len(k.keys) == 0 {
		return nil, ErrKeyUnavailable
	}
	key, ok := k.keys[version]
	if !ok {
		return nil, ErrKeyUnavailable
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, ErrKeyUnavailable
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return nil, ErrKeyUnavailable
	}
	if len(ciphertext) < nonceLen+gcm.Overhead() {
		return nil, ErrKeyUnavailable
	}
	nonce := ciphertext[:nonceLen]
	sealed := ciphertext[nonceLen:]
	plain, err := gcm.Open(nil, nonce, sealed, aad)
	if err != nil {
		return nil, ErrKeyUnavailable
	}
	return plain, nil
}
