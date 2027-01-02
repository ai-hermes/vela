package actor

import (
	"fmt"
	"io"
	"os"
	"strings"
)

const (
	// maxCredentialFileBytes bounds operator-provisioned inbound credential files.
	maxCredentialFileBytes = 64 << 10
	// minActorTokenLength matches the Runtime's VELA_API_TOKEN minimum.
	minActorTokenLength = 16
)

// loadProfileCredentials resolves the inbound bearer token for every credential
// reference exposed by a profile. CredentialFiles is the controlled-file
// source; CredentialEnv is the legacy compatibility source kept until the
// legacy removal phase. Errors never include token values or file paths.
func loadProfileCredentials(profileID string, profile Profile) (map[string]string, error) {
	tokens := make(map[string]string, len(profile.CredentialFiles)+len(profile.CredentialEnv))
	for ref, path := range profile.CredentialFiles {
		if _, duplicate := profile.CredentialEnv[ref]; duplicate {
			return nil, fmt.Errorf("actor profile %q credential reference %q is configured by both credentialFiles and credentialEnv", profileID, ref)
		}
		token, err := readCredentialFile(ref, path)
		if err != nil {
			return nil, err
		}
		tokens[ref] = token
	}
	for ref, env := range profile.CredentialEnv {
		if ref == "" {
			return nil, fmt.Errorf("actor credential reference %q is not configured", ref)
		}
		token, err := loadLegacyCredentialEnv(env)
		if err != nil {
			return nil, fmt.Errorf("actor credential reference %q is not configured", ref)
		}
		tokens[ref] = token
	}
	return tokens, nil
}

// loadLegacyCredentialEnv isolates the deprecated environment-variable source
// so the Resolver no longer resolves credential values inline.
func loadLegacyCredentialEnv(env string) (string, error) {
	if env == "" {
		return "", fmt.Errorf("empty credential environment variable")
	}
	token := os.Getenv(env)
	if len(token) < minActorTokenLength {
		return "", fmt.Errorf("credential environment variable is not configured")
	}
	return token, nil
}

func readCredentialFile(ref, path string) (string, error) {
	unavailable := fmt.Errorf("actor credential reference %q is not configured", ref)
	if ref == "" || path == "" || strings.ContainsRune(path, 0) {
		return "", unavailable
	}
	info, err := os.Stat(path)
	if err != nil || !info.Mode().IsRegular() || info.Size() > maxCredentialFileBytes {
		return "", unavailable
	}
	file, err := os.Open(path)
	if err != nil {
		return "", unavailable
	}
	defer file.Close()
	data, err := io.ReadAll(io.LimitReader(file, maxCredentialFileBytes+1))
	if err != nil || len(data) > maxCredentialFileBytes {
		return "", unavailable
	}
	token := strings.TrimSpace(string(data))
	if len(token) < minActorTokenLength || strings.ContainsAny(token, "\r\n\x00") {
		return "", unavailable
	}
	return token, nil
}
