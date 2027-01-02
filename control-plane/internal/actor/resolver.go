package actor

import (
	"bytes"
	"container/list"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"regexp"
	"slices"
	"sync"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/google/uuid"
)

type Runtime interface {
	Ready(context.Context) error
	Submit(context.Context, SubmitRequest) (Submission, error)
	Query(context.Context, int64) (json.RawMessage, string, error)
}

type RequestResolver interface {
	Resolve(context.Context, domain.Request) (Runtime, error)
}

type BindingStore interface {
	GetBinding(context.Context, uuid.UUID) (domain.Binding, error)
	GetAgent(context.Context, string, uuid.UUID) (domain.Agent, error)
}

func (r *Resolver) SubstrateVersion(clusterID string) string {
	return r.profiles[clusterID].SubstrateVersion
}

// Profiles are operator-controlled; credential values are never read from PG.
type Profile struct {
	RouterAddr string   `json:"routerAddr"`
	Port       int      `json:"port"`
	Atespaces  []string `json:"atespaces"`
	// CredentialEnv is the legacy inbound bearer source: it maps a credential
	// reference to a control-plane process environment variable. New and
	// migrated profiles use CredentialFiles instead; this compatibility source
	// remains until the legacy removal phase.
	CredentialEnv map[string]string `json:"credentialEnv"`
	// CredentialFiles maps a credential reference to a controlled, read-only
	// file containing the Actor inbound bearer token. It keeps the Runtime v1
	// Authorization: Bearer wire unchanged while moving the control-plane
	// source off process environment variables.
	CredentialFiles map[string]string `json:"credentialFiles,omitempty"`
	AteAPIAddr      string            `json:"ateApiAddr,omitempty"`
	ActorTemplate   string            `json:"actorTemplate,omitempty"`
	// AdapterTemplates maps an operator-defined harness adapter name to the
	// ActorTemplate used for lazily created dedicated Actors. It may be omitted
	// entirely; pi-durable then falls back to ActorTemplate while any other
	// adapter has no fallback and fails closed during registration/provisioning.
	AdapterTemplates map[string]string `json:"adapterTemplates,omitempty"`
	EgressRules      []EgressRule      `json:"egressRules,omitempty"`
	SubstrateVersion string            `json:"substrateVersion,omitempty"`
	// RuntimeStateLocation declares whether the Actor keeps durable submission
	// state inside its snapshot or in external storage. Empty defaults to snapshot.
	RuntimeStateLocation string `json:"runtimeStateLocation,omitempty"`
}

// RuntimeLocation returns the configured runtime state location, defaulting to
// snapshot per the #176 deployment contract.
func (p Profile) RuntimeLocation() string {
	if p.RuntimeStateLocation == "" {
		return "snapshot"
	}
	return p.RuntimeStateLocation
}

// AdapterTemplate resolves the ActorTemplate for a harness adapter on this
// profile. pi-durable falls back to the legacy ActorTemplate when the mapping
// is absent; any other adapter requires an explicit mapping. An empty result
// means the profile cannot provision that harness and callers must fail closed.
func (p Profile) AdapterTemplate(harnessAdapter string) string {
	adapter := domain.NormalizeHarnessAdapter(harnessAdapter)
	if template := p.AdapterTemplates[adapter]; template != "" {
		return template
	}
	if adapter == domain.HarnessAdapterPiDurable {
		return p.ActorTemplate
	}
	return ""
}

type EgressRule struct {
	TlsPassthrough *TlsPassthroughRule `json:"tlsPassthrough,omitempty"`
	// Https allows HTTPS that the gateway intercepts (MITM) so it can inject
	// credentials into request headers. Every Actor behind such a rule must
	// trust the gateway CA. Field names mirror Substrate ateapipb.HttpsRule.
	Https *HttpsRule `json:"https,omitempty"`
}

type TlsPassthroughRule struct {
	Hostnames []string    `json:"hostnames"`
	Ports     EgressPorts `json:"ports"`
}

type EgressPorts struct {
	Numbers []int32 `json:"numbers,omitempty"`
}

// HttpsRule mirrors Substrate ateapipb.HttpsRule, restricted to the credential
// injection surface this batch supports: hostnames, ports (defaults to 443
// when omitted) and effects.replaceHeaders. tlsEffects and credentialUri are
// intentionally not represented.
type HttpsRule struct {
	Hostnames []string     `json:"hostnames"`
	Ports     *EgressPorts `json:"ports,omitempty"`
	Effects   HttpsEffects `json:"effects"`
}

// HttpsEffects holds the effects applied when an https rule decides a request.
type HttpsEffects struct {
	ReplaceHeaders []CredentialHeader `json:"replaceHeaders"`
}

// CredentialHeader replaces a placeholder request header with a credential. It
// mirrors ateapipb.CredentialHeader except credentialUri, which is disallowed
// for this batch (credential providers authorize by atespace and cannot do
// tenant isolation). Exactly one of actorJwt and tokenExchange must be set.
type CredentialHeader struct {
	Header        string               `json:"header"`
	Prefix        string               `json:"prefix,omitempty"`
	ActorJwt      *ActorJwtSource      `json:"actorJwt,omitempty"`
	TokenExchange *TokenExchangeSource `json:"tokenExchange,omitempty"`
}

// ActorJwtSource has the gateway mint a JWT for the Actor that sent the request.
type ActorJwtSource struct {
	Audiences         []string `json:"audiences"`
	ExpirationSeconds int64    `json:"expirationSeconds"`
}

// TokenExchangeSource has the gateway mint an actor JWT and exchange it at
// tokenUrl (RFC 8693). The returned token becomes the header value.
type TokenExchangeSource struct {
	TokenUrl             string          `json:"tokenUrl"`
	SubjectActorJwt      *ActorJwtSource `json:"subjectActorJwt"`
	Resources            []string        `json:"resources,omitempty"`
	Audiences            []string        `json:"audiences,omitempty"`
	Scopes               []string        `json:"scopes,omitempty"`
	RequestedTokenType   string          `json:"requestedTokenType,omitempty"`
	AdditionalParameters []FormEntry     `json:"additionalParameters,omitempty"`
}

// FormEntry is a single key-value entry in an application/x-www-form-urlencoded
// request body.
type FormEntry struct {
	Key   string `json:"key"`
	Value string `json:"value"`
}

type cachedClient struct {
	binding        domain.Binding
	client         *Client
	harnessAdapter string
}
type Resolver struct {
	store     BindingStore
	profiles  map[string]Profile
	tokens    map[string]map[string]string
	timeout   time.Duration
	routerTLS *RouterTLS
	// responseMaxBytes bounds JSON bodies read from Actor /submissions/:id.
	responseMaxBytes int64
	// credentialEnvExemptions is the operator-approved legacy CredentialEnv
	// list with expiry. The zero value denies every profile using the legacy
	// source, which is the fail-closed baseline for the transition period.
	credentialEnvExemptions CredentialEnvExemptions
	mu                      sync.Mutex
	cache                   map[uuid.UUID]*list.Element
	lru                     *list.List
}

var label = regexp.MustCompile(`^[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?$`)
var ErrRoute = errors.New("invalid or unavailable actor route")

// ErrInvalidHarnessAdapter means the registration named a malformed adapter or
// a dedicated Agent's adapter has no ActorTemplate configured for its cluster.
var ErrInvalidHarnessAdapter = errors.New("invalid harnessAdapter")

func LoadProfiles(path string) (map[string]Profile, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, errors.New("cannot read actor profiles file")
	}
	decoder := json.NewDecoder(bytes.NewReader(data))
	// Strict decoding rejects unknown fields anywhere in a profile, which is
	// what enforces the design rule that unsupported egress fields (for example
	// credentialUri on a replaceHeaders entry) never silently pass through.
	decoder.DisallowUnknownFields()
	var result map[string]Profile
	if err := decoder.Decode(&result); err != nil {
		return nil, errors.New("invalid actor profiles JSON")
	}
	if _, err := decoder.Token(); err != io.EOF {
		return nil, errors.New("invalid actor profiles JSON")
	}
	for id, profile := range result {
		if err := ValidateEgressRules(profile.EgressRules); err != nil {
			return nil, fmt.Errorf("invalid actor profile %q egressRules: %w", id, err)
		}
		switch profile.RuntimeStateLocation {
		case "", "snapshot", "external":
		default:
			return nil, fmt.Errorf("invalid actor profile %q runtimeStateLocation %q", id, profile.RuntimeStateLocation)
		}
	}
	return result, nil
}

// ResolverOption customizes runtime clients created by the resolver.
type ResolverOption func(*Resolver)

// WithResponseMaxBytes bounds actor JSON response bodies read by Client.Query.
// A non-positive value keeps the default (defaultResponseMaxBytes).
func WithResponseMaxBytes(bytes int64) ResolverOption {
	return func(r *Resolver) {
		if bytes > 0 {
			r.responseMaxBytes = bytes
		}
	}
}

// WithCredentialEnvExemptions restricts legacy CredentialEnv use to the
// operator-approved profile/ref pairs until their expiry. The zero value
// (default) denies every profile using CredentialEnv at startup.
func WithCredentialEnvExemptions(exemptions CredentialEnvExemptions) ResolverOption {
	return func(r *Resolver) { r.credentialEnvExemptions = exemptions }
}

func NewResolver(store BindingStore, profiles map[string]Profile, timeout time.Duration, routerTLS *RouterTLS, options ...ResolverOption) (*Resolver, error) {
	if routerTLS == nil {
		return nil, errors.New("router TLS material is required")
	}
	r := &Resolver{store: store, profiles: profiles, timeout: timeout, routerTLS: routerTLS, tokens: make(map[string]map[string]string),
		responseMaxBytes: defaultResponseMaxBytes,
		cache:            make(map[uuid.UUID]*list.Element), lru: list.New()}
	for _, option := range options {
		option(r)
	}
	if len(profiles) == 0 {
		return nil, ErrRoute
	}
	now := time.Now()
	for id, p := range profiles {
		if id == "" || p.RouterAddr == "" || p.Port < 1 || p.Port > 65535 || len(p.Atespaces) == 0 ||
			(len(p.CredentialFiles) == 0 && len(p.CredentialEnv) == 0) {
			return nil, ErrRoute
		}
		// Fail closed: legacy CredentialEnv use is only loaded for approved
		// profile/ref pairs whose expiry has not passed. The error never
		// includes reference names, environment variable names, or values.
		if len(p.CredentialEnv) > 0 {
			status := r.credentialEnvExemptions.Status(id, p.CredentialEnv, now)
			if status != CredentialEnvApprovedActive {
				return nil, fmt.Errorf("actor profile %q credentialEnv use is %s", id, status)
			}
		}
		tokens, err := loadProfileCredentials(id, p)
		if err != nil {
			return nil, err
		}
		r.tokens[id] = tokens
		// adapterTemplates is optional, but when present every key must be a
		// valid adapter name with a non-empty ActorTemplate so a typo fails at
		// startup instead of during the first dedicated request.
		for adapter, template := range p.AdapterTemplates {
			if !domain.ValidHarnessAdapterName(adapter) || template == "" {
				return nil, fmt.Errorf("actor profile %q has an invalid adapterTemplates entry %q", id, adapter)
			}
		}
	}
	return r, nil
}

func (r *Resolver) clientFor(b domain.Binding) (*Client, error) {
	p, ok := r.profiles[b.ClusterID]
	if !ok || !label.MatchString(b.Atespace) || !label.MatchString(b.ActorName) || !slices.Contains(p.Atespaces, b.Atespace) {
		return nil, ErrRoute
	}
	token := r.tokens[b.ClusterID][b.CredentialRef]
	if token == "" {
		return nil, ErrRoute
	}
	client, err := NewClient(p.RouterAddr, b.Atespace+"/"+b.ActorName,
		fmt.Sprintf("http://%s:%d", b.ActorName, p.Port), token, r.timeout, r.routerTLS)
	if err != nil {
		return nil, err
	}
	client.maxResponseBytes = r.responseMaxBytes
	return client, nil
}

func (r *Resolver) Probe(ctx context.Context, input domain.Registration) (domain.Binding, error) {
	// Fail closed: the requested adapter name must be well-formed. A dedicated
	// Agent also needs a configured ActorTemplate for its adapter; shared
	// Agents reuse an existing Actor and do not depend on actorTemplates (a
	// shared-only profile may legitimately omit actorTemplate entirely).
	requested := domain.NormalizeHarnessAdapter(input.HarnessAdapter)
	if !domain.ValidHarnessAdapterName(requested) {
		return domain.Binding{}, ErrInvalidHarnessAdapter
	}
	if input.IsolationPolicy == "dedicated" {
		profile, ok := r.profiles[input.ClusterID]
		if !ok {
			return domain.Binding{}, ErrRoute
		}
		if profile.AdapterTemplate(requested) == "" {
			return domain.Binding{}, fmt.Errorf("%w: harnessAdapter %q is not configured for cluster %q", ErrInvalidHarnessAdapter, requested, input.ClusterID)
		}
	}
	b := domain.Binding{ClusterID: input.ClusterID, Atespace: input.Atespace, ActorName: input.ActorName, CredentialRef: input.CredentialRef}
	c, err := r.clientFor(b)
	if err != nil {
		return domain.Binding{}, err
	}
	defer c.Close()
	health, err := c.Inspect(ctx)
	if err != nil {
		return domain.Binding{}, err
	}
	if health.Identity.Atespace != b.Atespace || health.Identity.Name != b.ActorName {
		return domain.Binding{}, ErrRoute
	}
	// Fail closed: the declared harnessAdapter must match the Actor's
	// /capabilities.harness. A missing/errored capabilities document is a
	// retryable 503; a mismatch is a permanent 409.
	capabilities, err := c.Capabilities(ctx)
	if err != nil {
		return domain.Binding{}, err
	}
	if capabilities.Harness != requested {
		return domain.Binding{}, fmt.Errorf("%w: requested %q observed %q", ErrHarnessConflict, requested, capabilities.Harness)
	}
	b.ActorUID, b.HarnessID = health.Identity.UID, health.HarnessID
	b.ConfigGate = capabilities.Features.configGate(r.profiles[b.ClusterID].SubstrateVersion)
	return b, nil
}

// ProbeConfigWithoutWake measures config capability on the pinned running Actor.
func (r *Resolver) ProbeConfigWithoutWake(ctx context.Context, b domain.Binding, adapter string) (domain.BindingConfigGate, error) {
	var gate domain.BindingConfigGate
	c, err := r.clientFor(b)
	if err != nil {
		return gate, err
	}
	defer c.Close()
	c.expected = &b
	if err := c.ReadyWithoutWake(ctx); err != nil {
		return gate, err
	}
	caps, err := c.Capabilities(ctx)
	if err != nil {
		return gate, err
	}
	if caps.Harness != adapter {
		return gate, ErrHarnessConflict
	}
	return caps.Features.configGate(r.profiles[b.ClusterID].SubstrateVersion), nil
}

func (r *Resolver) cachedClientLocked(b domain.Binding, expectedHarness string) (*Client, error) {
	if entry := r.cache[b.ID]; entry != nil {
		cached := entry.Value.(cachedClient)
		if cached.binding != b {
			return nil, errors.New("binding changed unexpectedly")
		}
		if expectedHarness == "" || cached.client.expectedHarness == expectedHarness {
			r.lru.MoveToFront(entry)
			return cached.client, nil
		}
		// A client cached without a harness expectation (for example through
		// ClientForBinding) must be replaced rather than mutated while other
		// callers may be using it.
		c, err := r.clientFor(b)
		if err != nil {
			return nil, err
		}
		c.expected = &b
		c.expectedHarness = expectedHarness
		old := cached.client
		entry.Value = cachedClient{binding: b, client: c, harnessAdapter: expectedHarness}
		r.lru.MoveToFront(entry)
		old.Close()
		return c, nil
	}
	c, err := r.clientFor(b)
	if err != nil {
		return nil, err
	}
	c.expected = &b
	c.expectedHarness = expectedHarness
	r.cache[b.ID] = r.lru.PushFront(cachedClient{binding: b, client: c, harnessAdapter: expectedHarness})
	if r.lru.Len() > 128 {
		last := r.lru.Back()
		old := last.Value.(cachedClient)
		old.client.Close()
		delete(r.cache, old.binding.ID)
		r.lru.Remove(last)
	}
	return c, nil
}

// ClientForBinding returns a client for an already-loaded binding, reusing the
// same bounded LRU cache as Resolve. It does not perform request binding
// checks; the caller owns that authorization. The client still pins the
// binding identity, so Ready fails closed on UID/Harness drift.
func (r *Resolver) ClientForBinding(ctx context.Context, b domain.Binding) (*Client, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if b.ID == uuid.Nil {
		c, err := r.clientFor(b)
		if err != nil {
			return nil, err
		}
		c.expected = &b
		return c, nil
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.cachedClientLocked(b, "")
}

type BindingMismatchError struct{ field string }

func (e BindingMismatchError) Error() string {
	return "request does not match pinned binding: " + e.field + " differs"
}

func CheckPinnedBinding(req domain.Request, b domain.Binding) error {
	switch {
	case b.ID != req.BindingID:
		return BindingMismatchError{field: "bindingId"}
	case b.TenantID != req.TenantID:
		return BindingMismatchError{field: "tenantId"}
	case b.AgentID != req.AgentID:
		return BindingMismatchError{field: "agentId"}
	case b.HarnessID != req.HarnessID:
		return BindingMismatchError{field: "harnessId"}
	default:
		return nil
	}
}

func (r *Resolver) Resolve(ctx context.Context, req domain.Request) (Runtime, error) {
	b, err := r.store.GetBinding(ctx, req.BindingID)
	if err != nil {
		return nil, err
	}
	if err := CheckPinnedBinding(req, b); err != nil {
		return nil, err
	}
	// The Agent's harnessAdapter is immutable after registration, so a cached
	// client that already carries a harness expectation can skip the extra PG
	// lookup on the hot path. A client cached without one (ClientForBinding)
	// still resolves the Agent below and gets replaced under the lock.
	r.mu.Lock()
	if entry := r.cache[b.ID]; entry != nil {
		cached := entry.Value.(cachedClient)
		if cached.binding != b {
			r.mu.Unlock()
			return nil, errors.New("binding changed unexpectedly")
		}
		if cached.client.expectedHarness != "" {
			r.lru.MoveToFront(entry)
			r.mu.Unlock()
			return cached.client, nil
		}
	}
	r.mu.Unlock()
	agent, err := r.store.GetAgent(ctx, req.TenantID, req.AgentID)
	if err != nil {
		return nil, fmt.Errorf("load agent for binding: %w", err)
	}
	expectedHarness := domain.NormalizeHarnessAdapter(agent.HarnessAdapter)
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.cachedClientLocked(b, expectedHarness)
}

func (r *Resolver) Close() {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, entry := range r.cache {
		entry.Value.(cachedClient).client.Close()
	}
	r.cache = make(map[uuid.UUID]*list.Element)
	r.lru.Init()
}
