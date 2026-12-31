package domain

import (
	"encoding/json"
	"errors"
	"regexp"
	"strconv"
	"strings"
)

const MaxMCPServers = 8

var (
	ErrInvalidMCPServers = errors.New("invalid mcpServers")
	mcpPathSegment       = regexp.MustCompile(`^[A-Za-z0-9._~-]+$`)
	mcpCredentialShape   = regexp.MustCompile(`^(?:(?i:bearer)[ \t]|(?i:sk-|sk_live_|sk_test_|ghp_|github_pat_|xoxb-)[A-Za-z0-9_-]{16}|eyJ[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+$)`)
)

// validateMCPServers inspects the JCS parser's original number tokens.
func validateMCPServers(value any) error {
	config, ok := value.(map[string]any)
	if !ok {
		return ErrInvalidConfig
	}
	for key, value := range config {
		if !strings.EqualFold(key, "mcpServers") {
			continue
		}
		servers, ok := value.(map[string]any)
		if key != "mcpServers" || !ok || len(servers) > MaxMCPServers {
			return ErrInvalidMCPServers
		}
		for name, server := range servers {
			if !validMCPLabel(name) || !validMCPServer(server) {
				return ErrInvalidMCPServers
			}
		}
	}
	return nil
}

func validMCPServer(value any) bool {
	server, ok := value.(map[string]any)
	if !ok || server["transport"] != "http" {
		return false
	}
	endpoint, ok := server["url"].(string)
	if !ok || !validMCPURL(endpoint) {
		return false
	}
	for key, value := range server {
		switch key {
		case "transport", "url":
		case "auth":
			if !validMCPAuth(value) {
				return false
			}
		case "timeoutMs":
			if !validMCPInteger(value, 1, 60000) {
				return false
			}
		case "maxRetries":
			if !validMCPInteger(value, 0, 1) {
				return false
			}
		default:
			return false
		}
	}
	return true
}

func validMCPInteger(value any, min, max int) bool {
	number, ok := value.(json.Number)
	return ok && validMCPDecimal(string(number), min, max)
}

func validMCPDecimal(raw string, min, max int) bool {
	number, err := strconv.Atoi(raw)
	return err == nil && number >= min && number <= max && strconv.Itoa(number) == raw
}

func validMCPAuth(value any) bool {
	auth, ok := value.(map[string]any)
	if !ok || len(auth) != 1 {
		return false
	}
	if ref, ok := auth["credentialRef"].(string); ok {
		return credentialPattern.MatchString(ref) && !looksLikeMCPCredential(ref)
	}
	audience, ok := auth["audience"].(string)
	provider, hasPrefix := strings.CutPrefix(audience, "provider:")
	return ok && hasPrefix && validMCPLabel(provider)
}

func validMCPURL(raw string) bool {
	endpoint, ok := strings.CutPrefix(raw, "https://")
	if !ok || len(raw) > 2048 {
		return false
	}
	authority, path, ok := strings.Cut(endpoint, "/")
	if !ok {
		return false
	}
	host, port, hasPort := strings.Cut(authority, ":")
	if len(host) > 253 || (hasPort && !validMCPDecimal(port, 1, 65535)) {
		return false
	}
	labels := strings.Split(host, ".")
	if len(labels) < 2 {
		return false
	}
	for _, label := range labels {
		if !validMCPLabel(label) {
			return false
		}
	}
	if top := labels[len(labels)-1][0]; top < 'a' || top > 'z' {
		return false
	}
	if path == "" {
		return true
	}
	for _, segment := range strings.Split(path, "/") {
		if segment == "." || segment == ".." || !mcpPathSegment.MatchString(segment) || looksLikeMCPCredential(segment) {
			return false
		}
	}
	return true
}

func validMCPLabel(value string) bool {
	return labelPattern.MatchString(value) && !looksLikeMCPCredential(value)
}

func looksLikeMCPCredential(value string) bool {
	return mcpCredentialShape.MatchString(strings.Trim(value, " \t\r\n\v\f"))
}
