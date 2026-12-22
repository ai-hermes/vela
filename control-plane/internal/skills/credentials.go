package skills

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"regexp"
)

const maxCredentialFileBytes = 1 << 20

var credentialRefPattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$`)

// Credential is an optional registry credential resolved from a credential
// reference. Secrets are only placed in the Authorization request header.
type Credential struct {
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
	cleaned := Credential{Username: credential.Username, Password: credential.Password, Token: credential.Token}
	if cleaned.empty() {
		return nil
	}
	return &cleaned
}

// LoadCredentials loads a credentialRef -> Credential map from either a JSON
// file or an inline JSON environment value (not both). The accepted shape is
// {"ref":{"username":"...","password":"...","token":"..."}}. Errors never
// include secret values.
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
	for ref := range credentials {
		if !credentialRefPattern.MatchString(ref) {
			return nil, fmt.Errorf("invalid skill registry credential reference")
		}
	}
	return credentials, nil
}
