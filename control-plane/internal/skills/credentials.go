package skills

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"regexp"
	"strings"
)

const maxCredentialFileBytes = 1 << 20

var credentialRefPattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$`)

// Credential is an optional registry credential resolved from a credential
// reference. Host scopes the credential to one registry host or origin; the
// secret is only placed in an Authorization request header sent to that
// registry origin (or an allowed token realm for it).
type Credential struct {
	Host     string `json:"host"`
	Username string `json:"username"`
	Password string `json:"password"`
	Token    string `json:"token"`
}

func (c Credential) empty() bool {
	return c.Username == "" && c.Password == "" && c.Token == ""
}

func normalizeCredential(credential *Credential) *Credential {
	if credential == nil {
		return nil
	}
	cleaned := Credential{
		Host: credential.Host, Username: credential.Username,
		Password: credential.Password, Token: credential.Token,
	}
	if cleaned.empty() {
		return nil
	}
	return &cleaned
}

// credentialScope is the parsed value of Credential.Host. An entry with a
// scheme (an origin such as https://registry.example.com) matches that exact
// scheme/host/port; a bare host[:port] matches the host and, when present,
// the port.
type credentialScope struct {
	scheme string
	host   string
	port   string
}

func parseCredentialHost(raw string) (credentialScope, error) {
	if raw == "" || strings.TrimSpace(raw) != raw {
		return credentialScope{}, errors.New("invalid registry credential host")
	}
	if strings.Contains(raw, "://") {
		parsed, err := url.Parse(raw)
		if err != nil || parsed.Hostname() == "" || parsed.User != nil ||
			(parsed.Path != "" && parsed.Path != "/") || parsed.RawQuery != "" || parsed.Fragment != "" {
			return credentialScope{}, errors.New("invalid registry credential host")
		}
		scheme := strings.ToLower(parsed.Scheme)
		if scheme != "http" && scheme != "https" {
			return credentialScope{}, errors.New("invalid registry credential host")
		}
		port := parsed.Port()
		if port == "" {
			port = defaultPort(scheme)
		}
		return credentialScope{
			scheme: scheme, host: canonicalRegistryHostname(parsed.Hostname()), port: port,
		}, nil
	}
	if strings.ContainsAny(raw, "/?#") {
		return credentialScope{}, errors.New("invalid registry credential host")
	}
	parsed, err := url.Parse("https://" + raw)
	if err != nil || parsed.Hostname() == "" || parsed.User != nil || parsed.Path != "" ||
		parsed.RawQuery != "" || parsed.Fragment != "" {
		return credentialScope{}, errors.New("invalid registry credential host")
	}
	return credentialScope{
		host: canonicalRegistryHostname(parsed.Hostname()), port: parsed.Port(),
	}, nil
}

func (s credentialScope) matchesURL(target *url.URL) bool {
	if target == nil || target.Hostname() == "" {
		return false
	}
	if s.host != canonicalRegistryHostname(target.Hostname()) {
		return false
	}
	if s.scheme != "" && !strings.EqualFold(s.scheme, target.Scheme) {
		return false
	}
	if s.port != "" && s.port != effectivePort(target) {
		return false
	}
	return true
}

// LoadCredentials loads a credentialRef -> Credential map from either a JSON
// file or an inline JSON environment value (not both). The accepted shape is
// {"ref":{"host":"registry.example.com","username":"...","password":"...","token":"..."}}.
// Host is required so credentials cannot be sent to an unrelated registry.
// Errors never include secret values.
func LoadCredentials(path, inline string) (map[string]Credential, error) {
	if path != "" && inline != "" {
		return nil, errors.New("skill registry credentials must be configured by file or inline JSON, not both")
	}
	var data []byte
	var err error
	if path != "" {
		info, statErr := os.Stat(path)
		if statErr != nil {
			return nil, errors.New("skill registry credentials file is unavailable")
		}
		if info.Size() > maxCredentialFileBytes {
			return nil, errors.New("skill registry credentials file is too large")
		}
		data, err = os.ReadFile(path)
		if err != nil {
			return nil, errors.New("skill registry credentials file is unavailable")
		}
	} else if inline != "" {
		data = []byte(inline)
	} else {
		return map[string]Credential{}, nil
	}
	if len(data) > maxCredentialFileBytes {
		return nil, errors.New("skill registry credentials are too large")
	}
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	var credentials map[string]Credential
	if err := decoder.Decode(&credentials); err != nil {
		return nil, errors.New("invalid skill registry credentials JSON")
	}
	if err := decoder.Decode(new(any)); !errors.Is(err, io.EOF) {
		return nil, errors.New("invalid skill registry credentials JSON")
	}
	if credentials == nil {
		return nil, errors.New("invalid skill registry credentials JSON")
	}
	for ref, credential := range credentials {
		if !credentialRefPattern.MatchString(ref) {
			return nil, fmt.Errorf("invalid skill registry credential reference")
		}
		if _, err := parseCredentialHost(credential.Host); err != nil {
			return nil, errors.New("invalid skill registry credential host")
		}
	}
	return credentials, nil
}
