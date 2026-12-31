package policycache

import (
	"context"
	"errors"
	"log/slog"
)

var ErrCredentialUnavailable = errors.New("credential unavailable")

// Sensitive redacts credential and token values in common diagnostic formats.
type Sensitive struct{ plaintext *string }

func NewSensitive(plaintext string) Sensitive { return Sensitive{&plaintext} }
func (v Sensitive) Reveal() string {
	if v.plaintext == nil {
		return ""
	}
	return *v.plaintext
}
func (Sensitive) String() string         { return "[redacted]" }
func (v Sensitive) GoString() string     { return v.String() }
func (v Sensitive) LogValue() slog.Value { return slog.StringValue(v.String()) }

type SecretReader interface {
	ReadSecret(context.Context, Credential) (Sensitive, error)
}
