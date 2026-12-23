package artifacts

import (
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
)

func testKey(fill byte) string {
	raw := make([]byte, 32)
	for i := range raw {
		raw[i] = fill
	}
	return base64.StdEncoding.EncodeToString(raw)
}

func TestParseSigningKeyAndRotation(t *testing.T) {
	if _, err := ParseSigningKey("short"); !errors.Is(err, ErrInvalidSigningKey) {
		t.Fatalf("short key error = %v", err)
	}
	if _, err := ParseSigningKey(base64.StdEncoding.EncodeToString(make([]byte, 31))); !errors.Is(err, ErrInvalidSigningKey) {
		t.Fatalf("31-byte key error = %v", err)
	}
	hexKey := hex.EncodeToString([]byte(strings.Repeat("k", 32)))
	if _, err := ParseSigningKey(hexKey); err != nil {
		t.Fatalf("hex key rejected: %v", err)
	}
	ring1, err := ParseKeyRing(testKey(1), "", 1)
	if err != nil {
		t.Fatal(err)
	}
	artifactID := uuid.New()
	expires := time.Now().UTC().Add(time.Minute)
	token, err := ring1.Sign(TokenOpUpload, "tenant-a", artifactID, expires)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(token, testKey(1)) {
		t.Fatal("token contains signing key")
	}
	claims, err := ring1.Verify(token, TokenOpUpload, time.Now().UTC())
	if err != nil || claims.TenantID != "tenant-a" || claims.Artifact != artifactID {
		t.Fatalf("verify claims=%+v err=%v", claims, err)
	}
	if _, err := ring1.Verify(token, TokenOpDownload, time.Now().UTC()); !errors.Is(err, ErrInvalidToken) {
		t.Fatalf("wrong op error = %v", err)
	}
	if _, err := ring1.Verify(token+"x", TokenOpUpload, time.Now().UTC()); !errors.Is(err, ErrInvalidToken) {
		t.Fatalf("tampered token error = %v", err)
	}
	if _, err := ring1.Verify(token, TokenOpUpload, expires.Add(time.Second)); !errors.Is(err, ErrTokenExpired) {
		t.Fatalf("expired token error = %v", err)
	}

	ring2, err := ParseKeyRing(testKey(2), testKey(1), 2)
	if err != nil {
		t.Fatal(err)
	}
	// Previous key still verifies during rotation; new tokens use v2.
	if _, err := ring2.Verify(token, TokenOpUpload, time.Now().UTC()); err != nil {
		t.Fatalf("previous version token rejected: %v", err)
	}
	newToken, err := ring2.Sign(TokenOpDownload, "tenant-a", artifactID, expires)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ring1.Verify(newToken, TokenOpDownload, time.Now().UTC()); err == nil {
		t.Fatal("v2 token verified by v1-only ring")
	}
	if _, err := ring2.Verify(newToken, TokenOpDownload, time.Now().UTC()); err != nil {
		t.Fatalf("v2 token rejected: %v", err)
	}
	if _, err := ParseKeyRing(testKey(2), testKey(1), 1); err == nil {
		t.Fatal("previous key with version 1 accepted")
	}
	// Explicit previous version supports non-contiguous rotation mappings and
	// validates that the previous version is positive and older than current.
	ringExplicit, err := ParseKeyRingWithVersions(testKey(3), testKey(1), 3, 1)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ringExplicit.Verify(token, TokenOpUpload, time.Now().UTC()); err != nil {
		t.Fatalf("explicit previous version rejected v1 token: %v", err)
	}
	for _, tc := range []struct {
		current, previous int
	}{
		{3, 0}, {3, -1}, {3, 3}, {3, 4},
	} {
		if _, err := ParseKeyRingWithVersions(testKey(3), testKey(1), tc.current, tc.previous); err == nil && tc.previous != 0 {
			t.Fatalf("invalid previous version mapping %d/%d accepted", tc.current, tc.previous)
		}
	}
	if _, err := ParseKeyRingWithVersions(testKey(3), "", 3, 2); err == nil {
		t.Fatal("previous version without previous key accepted")
	}
	var missing *KeyRing
	if _, err := missing.Sign(TokenOpUpload, "tenant-a", artifactID, expires); !errors.Is(err, ErrSigningUnavailable) {
		t.Fatalf("nil ring sign error = %v", err)
	}
	if _, err := missing.Verify(token, TokenOpUpload, time.Now()); !errors.Is(err, ErrSigningUnavailable) {
		t.Fatalf("nil ring verify error = %v", err)
	}

	// A rotation gap (version 1 dropped while current is 3 with previous 2)
	// rejects the old token with the same generic invalid-token error as a
	// forged token; the untrusted version value is never exposed.
	ring3, err := ParseKeyRing(testKey(3), testKey(2), 3)
	if err != nil {
		t.Fatal(err)
	}
	_, gapErr := ring3.Verify(token, TokenOpUpload, time.Now().UTC())
	if !errors.Is(gapErr, ErrInvalidToken) {
		t.Fatalf("missing version error = %v, want generic invalid token", gapErr)
	}
	if strings.Contains(gapErr.Error(), "1") {
		t.Fatalf("missing version error leaked version: %v", gapErr)
	}
	// A forged token with an arbitrary huge/random version is rejected
	// generically without surfacing the attacker-controlled version.
	forgedPayload := base64.RawURLEncoding.EncodeToString([]byte(fmt.Sprintf(
		`{"v":%d,"op":"put","t":"tenant-a","a":"%s","e":%d}`,
		987654321, artifactID, expires.Unix())))
	_, forgedErr := ring3.Verify(forgedPayload+".bogus", TokenOpUpload, time.Now().UTC())
	if !errors.Is(forgedErr, ErrInvalidToken) || forgedErr.Error() != ErrInvalidToken.Error() {
		t.Fatalf("forged random version error = %v, want generic invalid token", forgedErr)
	}
	// An expired token returns verified claims alongside ErrTokenExpired so
	// callers can attribute the failure.
	expiredClaims, expiredErr := ring2.Verify(token, TokenOpUpload, expires.Add(time.Second))
	if !errors.Is(expiredErr, ErrTokenExpired) || expiredClaims.TenantID != "tenant-a" || expiredClaims.Artifact != artifactID {
		t.Fatalf("expired claims=%+v err=%v", expiredClaims, expiredErr)
	}
}
