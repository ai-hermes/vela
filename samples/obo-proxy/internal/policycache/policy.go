// Package policycache verifies OBO grants against the authoritative policy version.
package policycache

import (
	"context"
	"errors"
	"path"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode"
	"unicode/utf8"
)

var (
	ErrDenied            = errors.New("authorization denied")
	ErrPolicyUnavailable = errors.New("policy unavailable")
	ErrInvalidSnapshot   = errors.New("invalid policy snapshot")
)

type AuthoritativeVersionChecker interface {
	CurrentVersion(context.Context) (int64, error)
}

type Binding struct{ TenantID, AgentID, BindingID, ActorUID string }

type Request struct {
	Binding
	// Host and path must be the normalized target that will be forwarded.
	TargetHost, Path string
}

type Credential struct{ Ref, Version string }

func (c Credential) valid() bool { return c.Ref != "" && c.Version != "" }

type Grant struct {
	TenantID, AgentID, TargetHost, PathPrefix string
	Credential                                Credential
	Scopes                                    []string
}

type Decision struct {
	snapshot   *snapshot
	binding    Binding
	credential Credential
	scopes     string
}

func (d Decision) Credential() Credential { return d.credential }
func (d Decision) Scopes() []string       { return strings.Fields(d.scopes) }

type snapshot struct {
	version int64
	grants  []Grant
	tokens  sync.Map
}

type Policy struct {
	current        atomic.Pointer[snapshot]
	versions       AuthoritativeVersionChecker
	verifyBinding  func(context.Context, Binding) error
	margin, maxTTL time.Duration
}

// NewPolicy expects verifyBinding to check the active binding and principal state.
func NewPolicy(versions AuthoritativeVersionChecker, verifyBinding func(context.Context, Binding) error, margin, maxTTL time.Duration) *Policy {
	return &Policy{versions: versions, verifyBinding: verifyBinding, margin: margin, maxTTL: maxTTL}
}

// Publish takes the complete set of enabled grants for a committed version.
// The loader verifies route ownership and each grant's credential scope limits.
func (p *Policy) Publish(version int64, grants []Grant) error {
	next := &snapshot{version: version, grants: slices.Clone(grants)}
	for i, grant := range next.grants {
		if grant.TenantID == "" || grant.AgentID == "" || grant.TargetHost == "" ||
			!validPath(grant.PathPrefix) || !grant.Credential.valid() {
			return ErrInvalidSnapshot
		}
		for _, scope := range grant.Scopes {
			if scope == "" || strings.ContainsFunc(scope, unicode.IsSpace) {
				return ErrInvalidSnapshot
			}
		}
		scopes := slices.Clone(grant.Scopes)
		slices.Sort(scopes)
		next.grants[i].Scopes = slices.Compact(scopes)
	}
	for {
		current := p.current.Load()
		if version <= 0 || (current != nil && current.version >= version) {
			return ErrInvalidSnapshot
		}
		if p.current.CompareAndSwap(current, next) {
			if current != nil {
				current.tokens.Clear()
			}
			return nil
		}
	}
}

func (p *Policy) Evaluate(ctx context.Context, req Request) (Decision, error) {
	snap := p.current.Load()
	if !validPath(req.Path) || req.BindingID == "" || req.ActorUID == "" {
		return Decision{}, ErrDenied
	}
	if err := p.ReverifyBeforeInject(ctx, Decision{snapshot: snap, binding: req.Binding}); err != nil {
		return Decision{}, err
	}
	var decision Decision
	for _, grant := range snap.grants {
		if grant.TenantID != req.TenantID || grant.AgentID != req.AgentID ||
			grant.TargetHost != req.TargetHost || !matchesPath(grant.PathPrefix, req.Path) {
			continue
		}
		if decision.snapshot != nil {
			return Decision{}, ErrDenied
		}
		decision = Decision{snap, req.Binding, grant.Credential, strings.Join(grant.Scopes, " ")}
	}
	if decision.snapshot == nil {
		return Decision{}, ErrDenied
	}
	return decision, nil
}

// ReverifyBeforeInject must run after obtaining the credential and just before injection.
func (p *Policy) ReverifyBeforeInject(ctx context.Context, d Decision) error {
	if p.verifyBinding == nil || p.verifyBinding(ctx, d.binding) != nil {
		return ErrDenied
	}
	snap := d.snapshot
	if p.versions == nil || snap == nil {
		return ErrPolicyUnavailable
	}
	// A decision refers to an immutable grant, including its credential version.
	version, err := p.versions.CurrentVersion(ctx)
	if err != nil || ctx.Err() != nil || version != snap.version || p.current.Load() != snap {
		return ErrPolicyUnavailable
	}
	return nil
}

func validPath(value string) bool {
	return value == "/" || strings.HasPrefix(value, "/") && utf8.ValidString(value) && !strings.ContainsAny(value, "\\%;?#") &&
		!strings.ContainsFunc(value, unicode.IsControl) && path.Clean(value) == strings.TrimSuffix(value, "/")
}

func matchesPath(prefix, value string) bool {
	return value == prefix || strings.HasPrefix(value, strings.TrimSuffix(prefix, "/")+"/")
}
