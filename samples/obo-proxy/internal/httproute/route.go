package httproute

import (
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"regexp"
	"strings"
	"unicode"
	"unicode/utf8"
)

var (
	ErrTarget = errors.New("request target is not allowed")
	routeID   = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9._-]*$`)
	method    = regexp.MustCompile("^[!#$%&'*+.^_`|~0-9A-Za-z-]+$")
)

type RouteConfig struct {
	ID, Origin, PathPrefix string
	Methods                []string
}

type Router struct{ routes map[string]route }

type route struct {
	host, prefix string
	methods      map[string]bool
}

func NewRouter(configs []RouteConfig) (*Router, error) {
	router := &Router{routes: make(map[string]route, len(configs))}
	for _, cfg := range configs {
		origin, err := url.Parse(cfg.Origin)
		if err != nil || origin.Scheme != "https" || origin.Hostname() == "" || origin.User != nil ||
			(origin.Path != "" && origin.Path != "/") || origin.RawPath != "" || origin.RawQuery != "" ||
			origin.ForceQuery || strings.Contains(cfg.Origin, "#") {
			return nil, fmt.Errorf("invalid origin for route %q", cfg.ID)
		}
		prefix, err := normalizePath(cfg.PathPrefix)
		if err != nil || !routeID.MatchString(cfg.ID) || len(cfg.Methods) == 0 {
			return nil, fmt.Errorf("invalid route %q", cfg.ID)
		}
		if _, exists := router.routes[cfg.ID]; exists {
			return nil, fmt.Errorf("duplicate route %q", cfg.ID)
		}
		methods := make(map[string]bool, len(cfg.Methods))
		for _, value := range cfg.Methods {
			if !method.MatchString(value) || strings.EqualFold(value, http.MethodConnect) {
				return nil, fmt.Errorf("invalid method for route %q", cfg.ID)
			}
			methods[value] = true
		}
		router.routes[cfg.ID] = route{host: origin.Host, prefix: prefix, methods: methods}
	}
	return router, nil
}

// Rewrite returns the registered route ID and an outbound request. The caller
// must check the Actor's grant and use a restricted HTTPS transport.
func (router *Router) Rewrite(r *http.Request) (string, *http.Request, error) {
	if router == nil || r == nil || r.URL == nil {
		return "", nil, ErrTarget
	}
	u := r.URL
	if u.Scheme != "" || u.Host != "" || u.Opaque != "" || u.User != nil || u.Fragment != "" ||
		(r.RequestURI != "" && r.RequestURI != u.RequestURI()) {
		return "", nil, ErrTarget
	}
	escaped := u.EscapedPath()
	path, ok := strings.CutPrefix(escaped, "/routes/")
	if !ok || (u.RawPath != "" && u.RawPath != escaped) {
		return "", nil, ErrTarget
	}
	id, rest, ok := strings.Cut(path, "/")
	target, found := router.routes[id]
	if !ok || !found || !target.methods[r.Method] {
		return "", nil, ErrTarget
	}
	path, err := normalizePath("/" + rest)
	if err != nil || (path != target.prefix && !strings.HasPrefix(path, strings.TrimSuffix(target.prefix, "/")+"/")) {
		return "", nil, ErrTarget
	}

	out := r.Clone(r.Context())
	out.URL = &url.URL{Scheme: "https", Host: target.host, Path: path, RawQuery: u.RawQuery, ForceQuery: u.ForceQuery}
	out.Host, out.RequestURI = target.host, ""
	out.Trailer, out.TransferEncoding, out.Close = nil, nil, false
	stripHeaders(out.Header)
	return id, out, nil
}

func normalizePath(escaped string) (string, error) {
	if !strings.HasPrefix(escaped, "/") || strings.Contains(escaped, "//") {
		return "", ErrTarget
	}
	segments := strings.Split(escaped, "/")
	for i, raw := range segments {
		segment, err := url.PathUnescape(raw)
		if err != nil || !utf8.ValidString(segment) || strings.Contains(strings.ToLower(raw), "%2e") ||
			segment == "." || segment == ".." || strings.ContainsAny(segment, `/\%;?#`) ||
			strings.IndexFunc(segment, unicode.IsControl) >= 0 {
			return "", ErrTarget
		}
		segments[i] = segment
	}
	return strings.Join(segments, "/"), nil
}

func stripHeaders(headers http.Header) {
	connectionFields := make(map[string]bool)
	for name, values := range headers {
		if strings.EqualFold(name, "Connection") {
			for _, value := range values {
				for _, field := range strings.Split(value, ",") {
					connectionFields[strings.ToLower(strings.TrimSpace(field))] = true
				}
			}
		}
	}
	for name := range headers {
		lower := strings.ToLower(name)
		switch lower {
		case "host", "forwarded", "x-real-ip", "x-original-url", "x-rewrite-url",
			"x-http-method-override", "x-http-method", "x-method-override",
			"authorization", "proxy-authorization", "proxy-authenticate",
			"connection", "proxy-connection", "keep-alive", "te", "trailer",
			"transfer-encoding", "upgrade", "x-vela-actor-jwt":
			delete(headers, name)
		default:
			if connectionFields[lower] || strings.HasPrefix(lower, "x-forwarded-") {
				delete(headers, name)
			}
		}
	}
}
