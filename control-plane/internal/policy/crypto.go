package policy

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"strings"
)

const secretKeyBytes = 32

var (
	ErrInvalidSecretKey = errors.New("invalid policy secret key")
	ErrSecretKeyMissing = errors.New("policy secret key is unavailable")
	ErrKeyVersion       = errors.New("policy secret key version is unknown")
)

// KeyRing holds versioned AES-256-GCM keys for policy hook secrets. New
// secrets are encrypted with the current key and stamped with its version;
// decryption uses the version stored alongside the ciphertext so rotation only
// requires keeping the previous key configured.
type KeyRing struct {
	currentVersion int
	keys           map[int][]byte
}

// ParseSecretKey validates a 32-byte policy encryption key encoded as base64
// (standard or raw) or 64 hex characters. Error messages never include key
// material.
func ParseSecretKey(raw string) ([]byte, error) {
	value := strings.TrimSpace(raw)
	if value == "" {
		return nil, ErrSecretKeyMissing
	}
	if len(value) == secretKeyBytes*2 {
		if decoded, err := hex.DecodeString(value); err == nil && len(decoded) == secretKeyBytes {
			return decoded, nil
		}
	}
	for _, encoding := range []*base64.Encoding{base64.StdEncoding, base64.RawStdEncoding, base64.URLEncoding, base64.RawURLEncoding} {
		if decoded, err := encoding.DecodeString(value); err == nil && len(decoded) == secretKeyBytes {
			return decoded, nil
		}
	}
	return nil, ErrInvalidSecretKey
}

// NewKeyRing builds a key ring from the current key and optional previous key.
// Versions must be positive and distinct.
func NewKeyRing(current []byte, currentVersion int, previous []byte, previousVersion int) (*KeyRing, error) {
	if len(current) != secretKeyBytes {
		return nil, ErrInvalidSecretKey
	}
	if currentVersion <= 0 {
		return nil, fmt.Errorf("%w: current version must be positive", ErrInvalidSecretKey)
	}
	keys := map[int][]byte{currentVersion: append([]byte(nil), current...)}
	if len(previous) > 0 {
		if len(previous) != secretKeyBytes {
			return nil, ErrInvalidSecretKey
		}
		if previousVersion <= 0 || previousVersion == currentVersion {
			return nil, fmt.Errorf("%w: previous version must be positive and distinct", ErrInvalidSecretKey)
		}
		keys[previousVersion] = append([]byte(nil), previous...)
	}
	return &KeyRing{currentVersion: currentVersion, keys: keys}, nil
}

// ParseKeyRing parses raw config values into a validated key ring. When a
// previous key is configured, currentVersion must be at least 2 and the
// previous key is assigned currentVersion-1.
func ParseKeyRing(currentRaw, previousRaw string, currentVersion int) (*KeyRing, error) {
	current, err := ParseSecretKey(currentRaw)
	if err != nil {
		return nil, err
	}
	var previous []byte
	previousVersion := 0
	if strings.TrimSpace(previousRaw) != "" {
		previous, err = ParseSecretKey(previousRaw)
		if err != nil {
			return nil, err
		}
		if currentVersion < 2 {
			return nil, fmt.Errorf("%w: current version must be >= 2 when a previous key is configured", ErrInvalidSecretKey)
		}
		previousVersion = currentVersion - 1
	}
	return NewKeyRing(current, currentVersion, previous, previousVersion)
}

func (r *KeyRing) CurrentVersion() int {
	if r == nil {
		return 0
	}
	return r.currentVersion
}

func (r *KeyRing) currentKey() ([]byte, error) {
	if r == nil || len(r.keys[r.currentVersion]) != secretKeyBytes {
		return nil, ErrSecretKeyMissing
	}
	return r.keys[r.currentVersion], nil
}

func (r *KeyRing) keyForVersion(version int) ([]byte, error) {
	if r == nil {
		return nil, ErrSecretKeyMissing
	}
	key, ok := r.keys[version]
	if !ok || len(key) != secretKeyBytes {
		return nil, ErrKeyVersion
	}
	return key, nil
}

// Encrypt encrypts plaintext with the current key and returns ciphertext and
// the key version that must be stored with it.
func (r *KeyRing) Encrypt(plaintext []byte) ([]byte, int, error) {
	key, err := r.currentKey()
	if err != nil {
		return nil, 0, err
	}
	ciphertext, err := EncryptSecret(key, plaintext)
	if err != nil {
		return nil, 0, err
	}
	return ciphertext, r.currentVersion, nil
}

// Decrypt decrypts ciphertext using the key identified by version.
func (r *KeyRing) Decrypt(ciphertext []byte, version int) ([]byte, error) {
	key, err := r.keyForVersion(version)
	if err != nil {
		return nil, err
	}
	return DecryptSecret(key, ciphertext)
}

// EncryptSecret encrypts a hook signing secret with AES-256-GCM. The random
// nonce is prefixed to the ciphertext.
func EncryptSecret(key, plaintext []byte) ([]byte, error) {
	if len(key) != secretKeyBytes {
		return nil, ErrInvalidSecretKey
	}
	if len(plaintext) == 0 {
		return nil, errors.New("policy secret is empty")
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, errors.New("policy secret encryption unavailable")
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return nil, errors.New("policy secret encryption unavailable")
	}
	nonce := make([]byte, gcm.NonceSize())
	if _, err := io.ReadFull(rand.Reader, nonce); err != nil {
		return nil, errors.New("policy secret encryption unavailable")
	}
	return gcm.Seal(nonce, nonce, plaintext, nil), nil
}

// DecryptSecret decrypts a stored hook signing secret.
func DecryptSecret(key, ciphertext []byte) ([]byte, error) {
	if len(key) != secretKeyBytes {
		return nil, ErrInvalidSecretKey
	}
	if len(ciphertext) == 0 {
		return nil, errors.New("policy secret decryption unavailable")
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, errors.New("policy secret decryption unavailable")
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return nil, errors.New("policy secret decryption unavailable")
	}
	nonceSize := gcm.NonceSize()
	if len(ciphertext) < nonceSize {
		return nil, errors.New("policy secret decryption unavailable")
	}
	plaintext, err := gcm.Open(nil, ciphertext[:nonceSize], ciphertext[nonceSize:], nil)
	if err != nil {
		return nil, errors.New("policy secret decryption unavailable")
	}
	return plaintext, nil
}
