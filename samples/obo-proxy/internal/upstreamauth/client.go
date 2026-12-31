// Package upstreamauth sends credentials to operator-registered HTTPS destinations.
package upstreamauth

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"

	"github.com/ai-hermes/vela/samples/obo-proxy/internal/security"
)

var (
	ErrInvalidConfig   = errors.New("invalid upstream credential configuration")
	ErrNotAuthorized   = errors.New("upstream credential use not authorized")
	ErrUpstreamFailure = errors.New("upstream credential request failed")
)

// Secret is opaque to callers and redacted by fmt, including when nested.
type Secret struct {
	value  *string // Indirection also hides the value in unexported fields formatted by reflection.
	bearer bool
}

func NewSecret(value string) Secret { return Secret{value: &value} }

func (Secret) String() string { return "[redacted]" }

func (s Secret) Format(w fmt.State, _ rune) { _, _ = io.WriteString(w, s.String()) }

func httpsURL(raw string) (*url.URL, bool) {
	u, err := url.Parse(raw)
	return u, err == nil && u.Scheme == "https" && u.Hostname() != "" &&
		u.User == nil && u.Opaque == "" && !strings.Contains(raw, "#")
}

// Keep cancellation and deadlines without propagating HTTP trace hooks that
// can log credentials or receive unfiltered informational headers.
type outboundContext struct{ context.Context }

func (outboundContext) Value(any) any { return nil }

func newClient(hosts []string, roots *x509.CertPool) *http.Client {
	client := security.NewTokenClient(hosts, 0)
	transport := client.Transport.(*http.Transport)
	if roots != nil {
		transport.TLSClientConfig = &tls.Config{RootCAs: roots.Clone()}
	}
	// net/http can log raw HTTP/2 headers in debug mode and raw bytes on
	// unsolicited HTTP/1 responses after a connection goes idle.
	transport.TLSNextProto = map[string]func(string, *tls.Conn) http.RoundTripper{}
	transport.DisableKeepAlives = true
	return client
}
