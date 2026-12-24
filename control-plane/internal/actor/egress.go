package actor

import (
	"errors"
	"fmt"
	"net"
	"net/url"
	"regexp"
	"strings"
)

// exactHostname matches a lowercase RFC 1034/1123 DNS name with no trailing
// dot and no wildcard. Each label starts and ends with an alphanumeric and the
// whole name is at most 253 bytes.
var exactHostname = regexp.MustCompile(`^[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?(?:\.[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?)*$`)

// reservedTokenExchangeParams are RFC 8693 parameter names the gateway sends
// itself, so profile authors must not override them via additionalParameters.
var reservedTokenExchangeParams = map[string]bool{
	"grant_type":           true,
	"subject_token":        true,
	"subject_token_type":   true,
	"actor_token":          true,
	"actor_token_type":     true,
	"resource":             true,
	"audience":             true,
	"scope":                true,
	"requested_token_type": true,
}

// ValidateEgressRules performs strict validation of a cluster profile's egress
// rules. It rejects malformed hostnames/ports/headers/audiences/urls and
// unsupported combinations without mutating the rules. An empty slice is valid;
// callers decide whether a profile may omit egress rules entirely.
func ValidateEgressRules(rules []EgressRule) error {
	for i, rule := range rules {
		switch {
		case rule.TlsPassthrough == nil && rule.Https == nil:
			return fmt.Errorf("egressRules[%d]: exactly one of tlsPassthrough or https must be set", i)
		case rule.TlsPassthrough != nil && rule.Https != nil:
			return fmt.Errorf("egressRules[%d]: tlsPassthrough and https cannot both be set", i)
		case rule.TlsPassthrough != nil:
			if err := validateTlsPassthrough(rule.TlsPassthrough); err != nil {
				return fmt.Errorf("egressRules[%d].tlsPassthrough: %w", i, err)
			}
		case rule.Https != nil:
			if err := validateHttps(rule.Https); err != nil {
				return fmt.Errorf("egressRules[%d].https: %w", i, err)
			}
		}
	}
	return nil
}

func validateTlsPassthrough(rule *TlsPassthroughRule) error {
	if len(rule.Hostnames) == 0 {
		return errors.New("hostnames are required")
	}
	for _, host := range rule.Hostnames {
		if host == "" {
			return errors.New("hostname is empty")
		}
	}
	return validateEgressPorts(rule.Ports.Numbers)
}

func validateHttps(rule *HttpsRule) error {
	if len(rule.Hostnames) == 0 {
		return errors.New("hostnames are required")
	}
	seenHosts := make(map[string]bool, len(rule.Hostnames))
	for _, host := range rule.Hostnames {
		if err := validateExactHostname(host); err != nil {
			return err
		}
		if seenHosts[host] {
			return fmt.Errorf("duplicate hostname %q", host)
		}
		seenHosts[host] = true
	}
	if rule.Ports != nil {
		if err := validateEgressPorts(rule.Ports.Numbers); err != nil {
			return err
		}
	}
	if len(rule.Effects.ReplaceHeaders) == 0 {
		return errors.New("effects.replaceHeaders is required")
	}
	if len(rule.Effects.ReplaceHeaders) > 16 {
		return errors.New("too many replaceHeaders (max 16)")
	}
	seenHeaders := make(map[string]bool, len(rule.Effects.ReplaceHeaders))
	for i, header := range rule.Effects.ReplaceHeaders {
		if err := validateCredentialHeader(header); err != nil {
			return fmt.Errorf("replaceHeaders[%d]: %w", i, err)
		}
		key := strings.ToLower(header.Header)
		if seenHeaders[key] {
			return fmt.Errorf("duplicate replaceHeaders header %q", header.Header)
		}
		seenHeaders[key] = true
	}
	return nil
}

func validateEgressPorts(numbers []int32) error {
	if len(numbers) == 0 {
		return errors.New("ports.numbers is required")
	}
	if len(numbers) > 16 {
		return errors.New("too many ports (max 16)")
	}
	seen := make(map[int32]bool, len(numbers))
	for _, port := range numbers {
		if port < 1 || port > 65535 {
			return fmt.Errorf("port %d is out of range (1-65535)", port)
		}
		if seen[port] {
			return fmt.Errorf("duplicate port %d", port)
		}
		seen[port] = true
	}
	return nil
}

func validateExactHostname(host string) error {
	if host == "" {
		return errors.New("hostname is empty")
	}
	if strings.Contains(host, "*") {
		return fmt.Errorf("hostname %q must be exact; wildcards are not allowed", host)
	}
	if len(host) > 253 {
		return fmt.Errorf("hostname %q is too long (max 253)", host)
	}
	if !exactHostname.MatchString(host) {
		return fmt.Errorf("hostname %q is not a valid lowercase DNS name", host)
	}
	return nil
}

func validateCredentialHeader(header CredentialHeader) error {
	if !validHTTPHeaderName(header.Header) {
		return fmt.Errorf("invalid header name %q", header.Header)
	}
	if !validHTTPHeaderValue(header.Prefix) {
		return errors.New("prefix contains invalid characters")
	}
	switch {
	case header.ActorJwt == nil && header.TokenExchange == nil:
		return errors.New("exactly one of actorJwt or tokenExchange must be set")
	case header.ActorJwt != nil && header.TokenExchange != nil:
		return errors.New("actorJwt and tokenExchange cannot both be set")
	case header.ActorJwt != nil:
		return validateActorJwtSource(header.ActorJwt)
	default:
		return validateTokenExchange(header.TokenExchange)
	}
}

func validateActorJwtSource(source *ActorJwtSource) error {
	if len(source.Audiences) == 0 {
		return errors.New("audiences are required")
	}
	if len(source.Audiences) > 16 {
		return errors.New("too many audiences (max 16)")
	}
	seen := make(map[string]bool, len(source.Audiences))
	for i, audience := range source.Audiences {
		if audience == "" {
			return fmt.Errorf("audiences[%d] is empty", i)
		}
		if len(audience) > 512 {
			return fmt.Errorf("audiences[%d] is too long (max 512)", i)
		}
		if seen[audience] {
			return fmt.Errorf("duplicate audience %q", audience)
		}
		seen[audience] = true
	}
	if source.ExpirationSeconds < 300 || source.ExpirationSeconds > 3600 {
		return fmt.Errorf("expirationSeconds must be between 300 and 3600, got %d", source.ExpirationSeconds)
	}
	return nil
}

func validateTokenExchange(exchange *TokenExchangeSource) error {
	if !validTokenURL(exchange.TokenUrl) {
		return fmt.Errorf("invalid tokenUrl %q", exchange.TokenUrl)
	}
	if exchange.SubjectActorJwt == nil {
		return errors.New("subjectActorJwt is required")
	}
	if err := validateActorJwtSource(exchange.SubjectActorJwt); err != nil {
		return fmt.Errorf("subjectActorJwt: %w", err)
	}
	if len(exchange.Audiences) > 16 {
		return errors.New("too many audiences (max 16)")
	}
	seenAudiences := make(map[string]bool, len(exchange.Audiences))
	for i, audience := range exchange.Audiences {
		if audience == "" {
			return fmt.Errorf("audiences[%d] is empty", i)
		}
		if len(audience) > 512 {
			return fmt.Errorf("audiences[%d] is too long (max 512)", i)
		}
		if seenAudiences[audience] {
			return fmt.Errorf("duplicate audience %q", audience)
		}
		seenAudiences[audience] = true
	}
	if len(exchange.Resources) > 16 {
		return errors.New("too many resources (max 16)")
	}
	seenResources := make(map[string]bool, len(exchange.Resources))
	for i, resource := range exchange.Resources {
		if !validAbsoluteURI(resource) {
			return fmt.Errorf("resources[%d] %q is not an absolute URI without a fragment", i, resource)
		}
		if seenResources[resource] {
			return fmt.Errorf("duplicate resource %q", resource)
		}
		seenResources[resource] = true
	}
	if len(exchange.Scopes) > 16 {
		return errors.New("too many scopes (max 16)")
	}
	seenScopes := make(map[string]bool, len(exchange.Scopes))
	for i, scope := range exchange.Scopes {
		if !validScopeToken(scope) {
			return fmt.Errorf("scopes[%d] %q contains invalid characters", i, scope)
		}
		if seenScopes[scope] {
			return fmt.Errorf("duplicate scope %q", scope)
		}
		seenScopes[scope] = true
	}
	if len(exchange.RequestedTokenType) > 512 {
		return errors.New("requestedTokenType is too long (max 512)")
	}
	if len(exchange.AdditionalParameters) > 16 {
		return errors.New("too many additionalParameters (max 16)")
	}
	for i, param := range exchange.AdditionalParameters {
		if param.Key == "" {
			return fmt.Errorf("additionalParameters[%d] key is empty", i)
		}
		if len(param.Key) > 128 {
			return fmt.Errorf("additionalParameters[%d] key is too long (max 128)", i)
		}
		if param.Value == "" {
			return fmt.Errorf("additionalParameters[%d] value is empty", i)
		}
		if len(param.Value) > 2048 {
			return fmt.Errorf("additionalParameters[%d] value is too long (max 2048)", i)
		}
		if reservedTokenExchangeParams[param.Key] {
			return fmt.Errorf("additionalParameters[%d] uses reserved RFC 8693 parameter %q", i, param.Key)
		}
	}
	return nil
}

func validTokenURL(raw string) bool {
	if raw == "" || len(raw) > 2048 {
		return false
	}
	parsed, err := url.Parse(raw)
	if err != nil || parsed.Scheme != "https" || parsed.Host == "" || parsed.Hostname() == "" ||
		parsed.User != nil || parsed.RawQuery != "" || parsed.Fragment != "" {
		return false
	}
	// The proto requires a DNS hostname: reject IP literals and any host that
	// is not a valid RFC 1034/1123 name. URL hosts are case-insensitive, so
	// lowercase before matching.
	if net.ParseIP(parsed.Hostname()) != nil {
		return false
	}
	if !exactHostname.MatchString(strings.ToLower(parsed.Hostname())) {
		return false
	}
	return true
}

func validAbsoluteURI(raw string) bool {
	if raw == "" || len(raw) > 2048 {
		return false
	}
	parsed, err := url.Parse(raw)
	if err != nil || parsed.Scheme == "" || parsed.Fragment != "" {
		return false
	}
	return true
}

// validScopeToken enforces RFC 6749 scope-token: %x21 / %x23-5B / %x5D-7E
// (excludes '"' and '\').
func validScopeToken(scope string) bool {
	if scope == "" || len(scope) > 256 {
		return false
	}
	for i := 0; i < len(scope); i++ {
		c := scope[i]
		switch {
		case c == 0x21:
		case c >= 0x23 && c <= 0x5B:
		case c >= 0x5D && c <= 0x7E:
		default:
			return false
		}
	}
	return true
}

// validHTTPHeaderValue rejects bytes that are invalid in an HTTP header field
// value (RFC 7230): control characters below 0x20 and DEL (0x7f).
func validHTTPHeaderValue(value string) bool {
	for i := 0; i < len(value); i++ {
		if c := value[i]; c < 0x20 || c == 0x7f {
			return false
		}
	}
	return true
}

// validHTTPHeaderName enforces RFC 7230 field-name (token).
func validHTTPHeaderName(name string) bool {
	if name == "" {
		return false
	}
	for i := 0; i < len(name); i++ {
		c := name[i]
		if (c >= '0' && c <= '9') || (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') {
			continue
		}
		switch c {
		case '!', '#', '$', '%', '&', '\'', '*', '+', '-', '.', '^', '_', '`', '|', '~':
		default:
			return false
		}
	}
	return true
}
