package upstreamauth

import (
	"crypto/x509"
	"io"
	"maps"
	"net/http"
	"regexp"
	"slices"
	"strconv"
	"strings"
)

var (
	headerName  = regexp.MustCompile("^[!#$%&'*+.^_`|~0-9A-Za-z-]+$")
	headerValue = regexp.MustCompile(`^[\x21-\x7e](?:[\x20-\x7e]*[\x21-\x7e])?$`)
)

type Injector struct {
	client *http.Client
	host   string
	header string
}

// NewInjector binds a credential header to a single HTTPS origin. A nil roots
// pool uses the system trust store.
func NewInjector(origin, header string, roots *x509.CertPool) (*Injector, error) {
	u, ok := httpsURL(origin)
	if !ok || (u.EscapedPath() != "" && u.EscapedPath() != "/") || u.RawQuery != "" ||
		u.ForceQuery || !headerName.MatchString(header) {
		return nil, ErrInvalidConfig
	}
	header = http.CanonicalHeaderKey(header)
	switch header {
	case "Host", "Content-Length", "Transfer-Encoding", "Trailer", "Connection",
		"Proxy-Connection", "Proxy-Authorization", "Proxy-Authenticate", "Upgrade", "Te", "Expect", "Keep-Alive":
		return nil, ErrInvalidConfig
	}
	return &Injector{client: newClient([]string{u.Host}, roots), host: u.Host, header: header}, nil
}

// Do clones an outbound request, injects the credential, and sends it once.
// Redirects fail closed. Error responses retain their status with an empty body.
func (i *Injector) Do(req *http.Request, credential Secret) (*http.Response, error) {
	if req == nil || req.URL == nil || req.URL.Scheme != "https" || req.URL.Host != i.host ||
		req.URL.Opaque != "" || req.URL.User != nil || req.URL.Fragment != "" ||
		(req.Host != "" && req.Host != i.host) || req.RequestURI != "" || req.Method == http.MethodConnect ||
		credential.value == nil || !headerValue.MatchString(*credential.value) || (credential.bearer && i.header != "Authorization") {
		return nil, ErrNotAuthorized
	}
	out := req.Clone(outboundContext{req.Context()})
	out.GetBody = nil
	spoofed := func(key string, _ []string) bool { return strings.EqualFold(key, i.header) }
	maps.DeleteFunc(out.Header, spoofed)
	maps.DeleteFunc(out.Trailer, spoofed)
	if out.Header == nil {
		out.Header = make(http.Header)
	}
	value := *credential.value
	if credential.bearer {
		value = "Bearer " + value
	}
	out.Header.Set(i.header, value)

	resp, err := i.client.Do(out)
	if err != nil {
		return nil, ErrUpstreamFailure
	}
	if resp.StatusCode >= 300 && resp.StatusCode < 400 || resp.StatusCode == http.StatusSwitchingProtocols {
		resp.Body.Close()
		return nil, ErrUpstreamFailure
	}

	result := *resp
	result.Request = nil // The transport's request holds the injected credential.
	result.Trailer = nil
	result.Status = strings.TrimSpace(strconv.Itoa(resp.StatusCode) + " " + http.StatusText(resp.StatusCode))
	result.Header = resp.Header.Clone()
	foldedCredential := strings.ToLower(*credential.value)
	maps.DeleteFunc(result.Header, func(key string, values []string) bool {
		return strings.EqualFold(key, i.header) || strings.EqualFold(key, "Trailer") ||
			strings.Contains(strings.ToLower(key), foldedCredential) ||
			slices.ContainsFunc(values, func(value string) bool { return strings.Contains(value, *credential.value) })
	})
	if resp.StatusCode >= 400 {
		resp.Body.Close()
		result.Body = http.NoBody
		result.ContentLength = 0
		result.TransferEncoding = nil
		result.Header.Del("Content-Length")
		result.Header.Del("Content-Encoding")
	} else {
		result.Body = upstreamBody{resp.Body}
	}
	return &result, nil
}

type upstreamBody struct{ body io.ReadCloser }

func (b upstreamBody) Read(p []byte) (int, error) {
	n, err := b.body.Read(p)
	if err != nil && err != io.EOF {
		err = ErrUpstreamFailure
	}
	return n, err
}

func (b upstreamBody) Close() error {
	if b.body.Close() != nil {
		return ErrUpstreamFailure
	}
	return nil
}
