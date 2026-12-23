// Package artifacts implements presigned artifact URL signing and object
// storage. Tokens are HMAC-SHA256 capabilities scoped to one operation,
// tenant, artifact and expiry; the signing key never leaves configuration.
package artifacts

import (
	"crypto/hmac"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
	"time"

	"github.com/google/uuid"
)

const (
	signingKeyBytes = 32
	tokenPrefix     = "vela-artifact-v1."
	maxTokenLength  = 4096
)

const (
	TokenOpUpload   = "put"
	TokenOpDownload = "get"
)

var (
	ErrInvalidSigningKey  = errors.New("invalid artifact signing key")
	ErrSigningUnavailable = errors.New("artifact signing is unavailable")
	ErrInvalidToken       = errors.New("invalid or expired artifact token")
	ErrTokenExpired       = errors.New("artifact token expired")
)

// ParseSigningKey validates a 32-byte HMAC key encoded as base64
// (standard/raw/URL) or 64 hex characters. Error messages never contain key
// material.
func ParseSigningKey(raw string) ([]byte, error) {
	value := strings.TrimSpace(raw)
	if value == "" {
		return nil, ErrSigningUnavailable
	}
	if len(value) == signingKeyBytes*2 {
		if decoded, err := hex.DecodeString(value); err == nil && len(decoded) == signingKeyBytes {
			return decoded, nil
		}
	}
	for _, encoding := range []*base64.Encoding{
		base64.StdEncoding, base64.RawStdEncoding,
		base64.URLEncoding, base64.RawURLEncoding,
	} {
		if decoded, err := encoding.DecodeString(value); err == nil && len(decoded) == signingKeyBytes {
			return decoded, nil
		}
	}
	return nil, ErrInvalidSigningKey
}

// KeyRing holds versioned HMAC keys. New tokens are signed with the current
// version; verification selects the key by the token's embedded version so a
// previous key can be kept during rotation.
type KeyRing struct {
	currentVersion int
	keys           map[int][]byte
}

func NewKeyRing(current []byte, currentVersion int, previous []byte, previousVersion int) (*KeyRing, error) {
	if len(current) != signingKeyBytes {
		return nil, ErrInvalidSigningKey
	}
	if currentVersion <= 0 {
		return nil, fmt.Errorf("%w: current version must be positive", ErrInvalidSigningKey)
	}
	keys := map[int][]byte{currentVersion: append([]byte(nil), current...)}
	if len(previous) > 0 {
		if len(previous) != signingKeyBytes {
			return nil, ErrInvalidSigningKey
		}
		if previousVersion <= 0 || previousVersion >= currentVersion {
			return nil, fmt.Errorf("%w: previous version must be positive and less than current version", ErrInvalidSigningKey)
		}
		keys[previousVersion] = append([]byte(nil), previous...)
	}
	return &KeyRing{currentVersion: currentVersion, keys: keys}, nil
}

// ParseKeyRing parses raw configuration values. When a previous key is
// configured without an explicit version, it is assigned version
// currentVersion-1 (contiguous rotation); current version must then be >= 2.
func ParseKeyRing(currentRaw, previousRaw string, currentVersion int) (*KeyRing, error) {
	return ParseKeyRingWithVersions(currentRaw, previousRaw, currentVersion, 0)
}

// ParseKeyRingWithVersions parses raw configuration values with an optional
// explicit previous key version. An explicit version supports non-contiguous
// rotation sequences and must be positive and less than the current version.
func ParseKeyRingWithVersions(currentRaw, previousRaw string, currentVersion, previousVersion int) (*KeyRing, error) {
	current, err := ParseSigningKey(currentRaw)
	if err != nil {
		return nil, err
	}
	if strings.TrimSpace(previousRaw) == "" {
		if previousVersion != 0 {
			return nil, fmt.Errorf("%w: previous key version requires a previous key", ErrInvalidSigningKey)
		}
		return NewKeyRing(current, currentVersion, nil, 0)
	}
	previous, err := ParseSigningKey(previousRaw)
	if err != nil {
		return nil, err
	}
	if previousVersion == 0 {
		if currentVersion < 2 {
			return nil, fmt.Errorf("%w: current version must be >= 2 when a previous key is configured", ErrInvalidSigningKey)
		}
		previousVersion = currentVersion - 1
	}
	if previousVersion <= 0 || previousVersion >= currentVersion {
		return nil, fmt.Errorf("%w: previous version must be positive and less than current version", ErrInvalidSigningKey)
	}
	return NewKeyRing(current, currentVersion, previous, previousVersion)
}

func (r *KeyRing) CurrentVersion() int {
	if r == nil {
		return 0
	}
	return r.currentVersion
}

type tokenPayload struct {
	Version  int    `json:"v"`
	Op       string `json:"op"`
	Tenant   string `json:"t"`
	Artifact string `json:"a"`
	Expires  int64  `json:"e"`
}

// TokenClaims is the verified content of a presigned URL token.
type TokenClaims struct {
	Op        string
	TenantID  string
	Artifact  uuid.UUID
	ExpiresAt time.Time
}

func (r *KeyRing) keyForVersion(version int) ([]byte, bool) {
	if r == nil || version <= 0 {
		return nil, false
	}
	key, ok := r.keys[version]
	if !ok || len(key) != signingKeyBytes {
		return nil, false
	}
	return key, true
}

func tokenMAC(key []byte, encodedPayload string) string {
	mac := hmac.New(sha256.New, key)
	_, _ = mac.Write([]byte(tokenPrefix))
	_, _ = mac.Write([]byte(encodedPayload))
	return base64.RawURLEncoding.EncodeToString(mac.Sum(nil))
}

// Sign creates a token for one operation/tenant/artifact with an expiry.
// Expiry is rounded down to whole Unix seconds, matching verification.
func (r *KeyRing) Sign(op, tenantID string, artifactID uuid.UUID, expiresAt time.Time) (string, error) {
	if r == nil || len(r.keys[r.currentVersion]) != signingKeyBytes {
		return "", ErrSigningUnavailable
	}
	if op != TokenOpUpload && op != TokenOpDownload {
		return "", errors.New("invalid artifact token operation")
	}
	if tenantID == "" || artifactID == uuid.Nil {
		return "", errors.New("invalid artifact token scope")
	}
	expiresAt = expiresAt.UTC().Truncate(time.Second)
	if expiresAt.IsZero() {
		return "", errors.New("invalid artifact token expiry")
	}
	payload, err := json.Marshal(tokenPayload{
		Version: r.currentVersion, Op: op, Tenant: tenantID,
		Artifact: artifactID.String(), Expires: expiresAt.Unix(),
	})
	if err != nil {
		return "", err
	}
	encoded := base64.RawURLEncoding.EncodeToString(payload)
	key := r.keys[r.currentVersion]
	return encoded + "." + tokenMAC(key, encoded), nil
}

// Verify checks token structure, HMAC, expiry and operation. It never exposes
// which check failed to callers beyond ErrTokenExpired/ErrInvalidToken.
func (r *KeyRing) Verify(token, expectedOp string, now time.Time) (TokenClaims, error) {
	if r == nil {
		return TokenClaims{}, ErrSigningUnavailable
	}
	if token == "" || len(token) > maxTokenLength {
		return TokenClaims{}, ErrInvalidToken
	}
	parts := strings.Split(token, ".")
	if len(parts) != 2 || parts[0] == "" || parts[1] == "" {
		return TokenClaims{}, ErrInvalidToken
	}
	payloadBytes, err := base64.RawURLEncoding.DecodeString(parts[0])
	if err != nil {
		return TokenClaims{}, ErrInvalidToken
	}
	var payload tokenPayload
	decoder := json.NewDecoder(strings.NewReader(string(payloadBytes)))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&payload); err != nil {
		return TokenClaims{}, ErrInvalidToken
	}
	if err := decoder.Decode(new(any)); err != io.EOF {
		return TokenClaims{}, ErrInvalidToken
	}
	key, ok := r.keyForVersion(payload.Version)
	if !ok {
		// Never distinguish an unknown/missing key version from a forged
		// token, and never expose the attacker-controlled version value in
		// errors, logs or audit fields before the MAC is verified.
		return TokenClaims{}, ErrInvalidToken
	}
	expected := tokenMAC(key, parts[0])
	if len(expected) != len(parts[1]) || subtle.ConstantTimeCompare([]byte(expected), []byte(parts[1])) != 1 {
		return TokenClaims{}, ErrInvalidToken
	}
	if payload.Op != expectedOp || payload.Tenant == "" || payload.Expires <= 0 {
		return TokenClaims{}, ErrInvalidToken
	}
	artifactID, err := uuid.Parse(payload.Artifact)
	if err != nil || artifactID == uuid.Nil {
		return TokenClaims{}, ErrInvalidToken
	}
	expiresAt := time.Unix(payload.Expires, 0).UTC()
	claims := TokenClaims{
		Op: payload.Op, TenantID: payload.Tenant,
		Artifact: artifactID, ExpiresAt: expiresAt,
	}
	if !now.UTC().Before(expiresAt) {
		// Return verified claims alongside the expiry error so callers can
		// attribute the failure in audit logs without trusting unverified data.
		return claims, ErrTokenExpired
	}
	return claims, nil
}
