package auth

import (
	"errors"
	"fmt"
	"regexp"
	"strings"
	"unicode/utf8"

	"github.com/ai-hermes/vela/samples/memory-mcp/internal/store"
)

// ErrInvalidAggregate marks a missing/malformed X-Vela-Aggregate header for a
// shared actor (HTTP 400).
var ErrInvalidAggregate = errors.New("invalid X-Vela-Aggregate")

var dns1123LabelRe = regexp.MustCompile(`^[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?$`)

// ValidateDNS1123Label validates a single DNS-1123 label (lowercase, <=63).
func ValidateDNS1123Label(s string) error {
	if !dns1123LabelRe.MatchString(s) {
		return errors.New("must be a DNS-1123 label (lowercase alphanumeric or '-', start/end alphanumeric, <=63 chars)")
	}
	return nil
}

// ValidateCollection validates a collection sub-namespace name (1..64 bytes).
// Collections are a sub-namespace, not a security boundary, so the only
// constraints are a non-empty, valid UTF-8 name of at most 64 bytes.
func ValidateCollection(s string) error {
	if s == "" || len(s) > 64 || !utf8.ValidString(s) {
		return errors.New("collection must be a non-empty UTF-8 string of at most 64 bytes")
	}
	return nil
}

// ResolveScope derives the storage scope from the verified binding and, for
// shared actors only, the bridge-provided aggregate header.
//
// Dedicated actors ignore aggregateHeader completely and always use the
// binding's aggregateId. Shared actors require a valid DNS-1123 label in the
// header; a missing or invalid header fails closed with ErrInvalidAggregate
// (never falling back to a shared default aggregate).
func ResolveScope(b Binding, aggregateHeader string) (store.Scope, error) {
	switch b.Isolation {
	case IsolationDedicated:
		if err := ValidateDNS1123Label(b.AggregateID); err != nil {
			return store.Scope{}, fmt.Errorf("dedicated binding aggregateId: %w", err)
		}
		return store.Scope{Tenant: b.TenantID, Agent: b.AgentID, Aggregate: b.AggregateID}, nil
	case IsolationShared:
		if strings.TrimSpace(aggregateHeader) == "" {
			return store.Scope{}, fmt.Errorf("%w: missing header", ErrInvalidAggregate)
		}
		if err := ValidateDNS1123Label(aggregateHeader); err != nil {
			return store.Scope{}, fmt.Errorf("%w: %v", ErrInvalidAggregate, err)
		}
		return store.Scope{Tenant: b.TenantID, Agent: b.AgentID, Aggregate: aggregateHeader}, nil
	default:
		return store.Scope{}, fmt.Errorf("unsupported isolation %q", b.Isolation)
	}
}
