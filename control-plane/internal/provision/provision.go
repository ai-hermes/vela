package provision

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"regexp"
	"slices"
	"sync"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/actor"
	"github.com/ai-hermes/vela/control-plane/internal/ateapi"
	"github.com/ai-hermes/vela/control-plane/internal/audit"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/ai-hermes/vela/control-plane/internal/metrics"
	"github.com/ai-hermes/vela/control-plane/internal/store"
	"github.com/ai-hermes/vela/control-plane/internal/toolsnapshot"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

var (
	ErrProvisionTimeout = errors.New("dedicated actor provisioning timed out")
	ErrProvisionFailed  = errors.New("dedicated actor provisioning failed")
	// ErrQuota means the Agent has reached its configured per-agent aggregate
	// limit. The API still maps any provisioning failure to 503.
	ErrQuota = errors.New("dedicated actor aggregate quota exceeded")
)

var label = regexp.MustCompile(`^[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?$`)

type AteAPI interface {
	GetActor(ctx context.Context, atespace, name string) (ateapi.Actor, error)
	CreateActor(ctx context.Context, atespace, name, templateName string) (ateapi.Actor, error)
	CreateActorEgressPolicy(ctx context.Context, atespace, actorName string, rules []actor.EgressRule) error
	GetActorEgressPolicy(ctx context.Context, atespace, actorName string) (ateapi.EgressPolicy, error)
	UpdateActorEgressPolicy(ctx context.Context, atespace, actorName string, rules []actor.EgressRule) error
	ResumeActor(ctx context.Context, atespace, name string) (ateapi.Actor, bool, error)
	SuspendActor(ctx context.Context, atespace, name string) (ateapi.Actor, error)
	DeleteActor(ctx context.Context, atespace, name string) error
	DeleteActorWithUID(ctx context.Context, atespace, name, uid string) error
}

type Prober interface {
	Probe(context.Context, domain.Registration) (domain.Binding, error)
}

type Store interface {
	aggregateLeaseStore
	GetAgent(context.Context, string, uuid.UUID) (domain.Agent, error)
	GetAgentBinding(context.Context, string, uuid.UUID) (domain.Binding, error)
	ClaimAggregateBinding(context.Context, string, uuid.UUID, string, string, string, time.Duration, int) (domain.AggregateClaim, error)
	GetAggregateBinding(context.Context, string, uuid.UUID, string) (domain.AggregateBindingRecord, error)
	GetBinding(context.Context, uuid.UUID) (domain.Binding, error)
	CommitAggregateBinding(context.Context, domain.Binding, domain.AggregateLease, string) (uuid.UUID, error)
	ObserveConfigGateUnderLease(context.Context, domain.Binding, domain.BindingConfigGate, domain.AggregateLease) error
	CheckAggregateResumeLease(context.Context, string, uuid.UUID, string, string, uuid.UUID, int64) error
	CommitAggregateResume(context.Context, string, uuid.UUID, string, string, uuid.UUID, int64) error
	FailAggregateBinding(context.Context, domain.AggregateLease, string, time.Duration, time.Duration) error
	FailAggregateResume(context.Context, string, uuid.UUID, string, string, uuid.UUID, int64, string) error
	GetAggregateBindingView(context.Context, string, uuid.UUID, string) (domain.AggregateBinding, error)
	AggregateHasInFlight(context.Context, string, uuid.UUID, string) (bool, error)
	RetireAggregateBinding(context.Context, string, uuid.UUID, string) (domain.AggregateBindingRecord, error)
	ResetAggregateBinding(context.Context, string, uuid.UUID, string) (domain.AggregateBindingRecord, error)
	SuspendAggregateBinding(context.Context, string, uuid.UUID, string, uuid.UUID) (int64, error)
	ClaimAggregateSuspending(context.Context, string, uuid.UUID, string, uuid.UUID, string, time.Duration, *time.Time) (bool, error)
	RestoreAggregateSuspending(context.Context, domain.AggregateLease) (bool, error)
	CommitAggregateSuspending(context.Context, domain.AggregateLease) (int64, error)
	ReclaimExpiredSuspending(context.Context) (int, error)
}

type Provisioner struct {
	Store    Store
	Ate      AteAPI
	Prober   Prober
	Resolver BindingResolver
	Profiles map[string]actor.Profile
	Logger   *slog.Logger
	Lease    time.Duration
	WaitPoll time.Duration
	Now      func() time.Time

	// PrepareTimeout and OperationTimeout bound the actor prepare-sleep and
	// ate-api suspend RPCs during manual/admin suspension. Zero uses defaults.
	PrepareTimeout   time.Duration
	OperationTimeout time.Duration
	// ToolSnapshotMaxRecords and ToolSnapshotMaxBytes bound suspend
	// snapshots. Zero uses the request-harvest.md §3.3 defaults.
	ToolSnapshotMaxRecords int
	ToolSnapshotMaxBytes   int64
	DrainToolAudit         func(context.Context, uuid.UUID)

	MaxAggregatesPerAgent int
	RetryBase             time.Duration
	RetryMax              time.Duration

	// DefaultAteAddr is the address of Ate. A cluster profile may override it
	// with ateApiAddr; NewAte lazily creates a client for such overrides.
	DefaultAteAddr string
	NewAte         func(addr string) (AteAPI, error)

	mu    sync.Mutex
	extra map[string]AteAPI
}

func (p *Provisioner) Close() {
	p.mu.Lock()
	defer p.mu.Unlock()
	for addr, client := range p.extra {
		if closer, ok := client.(interface{ Close() }); ok {
			closer.Close()
		}
		delete(p.extra, addr)
	}
}

func (p *Provisioner) logger() *slog.Logger {
	if p.Logger != nil {
		return p.Logger
	}
	return slog.Default()
}

func (p *Provisioner) now() time.Time {
	if p.Now != nil {
		return p.Now()
	}
	return time.Now()
}

func (p *Provisioner) owner() string {
	host, err := os.Hostname()
	if err != nil || host == "" {
		host = "control-plane"
	}
	return fmt.Sprintf("%s/%d/%s", host, os.Getpid(), uuid.NewString())
}

func (p *Provisioner) lease() time.Duration {
	if p.Lease > 0 {
		return p.Lease
	}
	return 90 * time.Second
}

func (p *Provisioner) poll() time.Duration {
	if p.WaitPoll > 0 {
		return p.WaitPoll
	}
	return 250 * time.Millisecond
}

func (p *Provisioner) prepareTimeout() time.Duration {
	if p.PrepareTimeout > 0 {
		return p.PrepareTimeout
	}
	return 5 * time.Second
}

func (p *Provisioner) operationTimeout() time.Duration {
	if p.OperationTimeout > 0 {
		return p.OperationTimeout
	}
	return 30 * time.Second
}

func (p *Provisioner) retryBase() time.Duration {
	if p.RetryBase > 0 {
		return p.RetryBase
	}
	return 30 * time.Second
}

func (p *Provisioner) retryMax() time.Duration {
	limit := p.RetryMax
	if limit <= 0 {
		limit = 10 * time.Minute
	}
	base := p.retryBase()
	if limit < base {
		limit = base
	}
	return limit
}

func (p *Provisioner) ateFor(profile actor.Profile) (AteAPI, error) {
	addr := profile.AteAPIAddr
	if addr == "" || addr == p.DefaultAteAddr || p.NewAte == nil {
		if p.Ate == nil {
			return nil, errors.New("ate-api client is not configured")
		}
		return p.Ate, nil
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if client := p.extra[addr]; client != nil {
		return client, nil
	}
	client, err := p.NewAte(addr)
	if err != nil {
		return nil, err
	}
	if p.extra == nil {
		p.extra = make(map[string]AteAPI)
	}
	p.extra[addr] = client
	return client, nil
}

// EgressTemplateHash returns a stable SHA-256 hex digest of a cluster
// profile's egress rules. Rules keep their order and hostname order; port
// numbers are sorted so equivalent configs hash identically. Pre-existing
// tlsPassthrough rules keep the same canonical JSON, so their hash is
// unchanged by the https extension.
func EgressTemplateHash(rules []actor.EgressRule) (string, error) {
	if len(rules) == 0 {
		return "", errors.New("egress rules are required")
	}
	if err := actor.ValidateEgressRules(rules); err != nil {
		return "", err
	}
	type canonicalPorts struct {
		Numbers []int32 `json:"numbers"`
	}
	type canonicalTLS struct {
		Hostnames []string       `json:"hostnames"`
		Ports     canonicalPorts `json:"ports"`
	}
	type canonicalActorJwt struct {
		Audiences         []string `json:"audiences"`
		ExpirationSeconds int64    `json:"expirationSeconds"`
	}
	type canonicalFormEntry struct {
		Key   string `json:"key"`
		Value string `json:"value"`
	}
	type canonicalTokenExchange struct {
		TokenUrl             string               `json:"tokenUrl"`
		SubjectActorJwt      canonicalActorJwt    `json:"subjectActorJwt"`
		Resources            []string             `json:"resources,omitempty"`
		Audiences            []string             `json:"audiences,omitempty"`
		Scopes               []string             `json:"scopes,omitempty"`
		RequestedTokenType   string               `json:"requestedTokenType,omitempty"`
		AdditionalParameters []canonicalFormEntry `json:"additionalParameters,omitempty"`
	}
	type canonicalCredentialHeader struct {
		Header        string                  `json:"header"`
		Prefix        string                  `json:"prefix,omitempty"`
		ActorJwt      *canonicalActorJwt      `json:"actorJwt,omitempty"`
		TokenExchange *canonicalTokenExchange `json:"tokenExchange,omitempty"`
	}
	type canonicalHttpsEffects struct {
		ReplaceHeaders []canonicalCredentialHeader `json:"replaceHeaders"`
	}
	type canonicalHttps struct {
		Hostnames []string              `json:"hostnames"`
		Ports     *canonicalPorts       `json:"ports,omitempty"`
		Effects   canonicalHttpsEffects `json:"effects"`
	}
	type canonicalRule struct {
		TlsPassthrough *canonicalTLS   `json:"tlsPassthrough,omitempty"`
		Https          *canonicalHttps `json:"https,omitempty"`
	}
	canonical := make([]canonicalRule, 0, len(rules))
	for _, rule := range rules {
		switch {
		case rule.TlsPassthrough != nil:
			ports := append([]int32(nil), rule.TlsPassthrough.Ports.Numbers...)
			slices.Sort(ports)
			canonical = append(canonical, canonicalRule{
				TlsPassthrough: &canonicalTLS{
					Hostnames: append([]string(nil), rule.TlsPassthrough.Hostnames...),
					Ports:     canonicalPorts{Numbers: ports},
				},
			})
		case rule.Https != nil:
			https := &canonicalHttps{
				Hostnames: append([]string(nil), rule.Https.Hostnames...),
				Effects:   canonicalHttpsEffects{ReplaceHeaders: make([]canonicalCredentialHeader, 0, len(rule.Https.Effects.ReplaceHeaders))},
			}
			if rule.Https.Ports != nil {
				ports := append([]int32(nil), rule.Https.Ports.Numbers...)
				slices.Sort(ports)
				https.Ports = &canonicalPorts{Numbers: ports}
			}
			for _, header := range rule.Https.Effects.ReplaceHeaders {
				converted := canonicalCredentialHeader{Header: header.Header, Prefix: header.Prefix}
				if header.ActorJwt != nil {
					converted.ActorJwt = &canonicalActorJwt{
						Audiences:         append([]string(nil), header.ActorJwt.Audiences...),
						ExpirationSeconds: header.ActorJwt.ExpirationSeconds,
					}
				}
				if header.TokenExchange != nil {
					exchange := header.TokenExchange
					te := canonicalTokenExchange{
						TokenUrl:             exchange.TokenUrl,
						SubjectActorJwt:      canonicalActorJwt{Audiences: append([]string(nil), exchange.SubjectActorJwt.Audiences...), ExpirationSeconds: exchange.SubjectActorJwt.ExpirationSeconds},
						Resources:            append([]string(nil), exchange.Resources...),
						Audiences:            append([]string(nil), exchange.Audiences...),
						Scopes:               append([]string(nil), exchange.Scopes...),
						RequestedTokenType:   exchange.RequestedTokenType,
						AdditionalParameters: make([]canonicalFormEntry, 0, len(exchange.AdditionalParameters)),
					}
					for _, param := range exchange.AdditionalParameters {
						te.AdditionalParameters = append(te.AdditionalParameters, canonicalFormEntry{Key: param.Key, Value: param.Value})
					}
					converted.TokenExchange = &te
				}
				https.Effects.ReplaceHeaders = append(https.Effects.ReplaceHeaders, converted)
			}
			canonical = append(canonical, canonicalRule{Https: https})
		}
	}
	encoded, err := json.Marshal(canonical)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(encoded)
	return hex.EncodeToString(sum[:]), nil
}

type target struct {
	agentBinding domain.Binding
	profile      actor.Profile
	ate          AteAPI
	actorName    string
	// harnessAdapter is the Agent's declared harness adapter name.
	harnessAdapter string
	// template is the ActorTemplate selected for the Agent's harnessAdapter.
	template string
}

// HarnessAdapter returns the Agent's declared harness adapter (normalized), for
// callers (reconciler/maintainer) that probe or resume the Actor outside the
// request path.
func (p *Provisioner) HarnessAdapter(ctx context.Context, tenantID string, agentID uuid.UUID) (string, error) {
	agent, err := p.Store.GetAgent(ctx, tenantID, agentID)
	if err != nil {
		return "", fmt.Errorf("load agent: %w", err)
	}
	adapter := domain.NormalizeHarnessAdapter(agent.HarnessAdapter)
	if !domain.ValidHarnessAdapterName(adapter) {
		return "", fmt.Errorf("agent %s has an invalid harnessAdapter %q", agentID, agent.HarnessAdapter)
	}
	return adapter, nil
}

func normalizeGeneration(generation int) int {
	if generation <= 0 {
		return 1
	}
	return generation
}

func (p *Provisioner) loadGeneration(ctx context.Context, tenantID string, agentID uuid.UUID, aggregateID string) (int, *domain.AggregateBindingRecord, error) {
	record, err := p.Store.GetAggregateBinding(ctx, tenantID, agentID, aggregateID)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return 1, nil, nil
		}
		return 0, nil, err
	}
	generation := normalizeGeneration(record.Generation)
	return generation, &record, nil
}

func (p *Provisioner) resolveTarget(ctx context.Context, tenantID string, agentID uuid.UUID, aggregateID string, generation int) (target, error) {
	if p.Store == nil || p.Prober == nil {
		return target{}, fmt.Errorf("%w: provisioner is not configured", ErrProvisionFailed)
	}
	agent, err := p.Store.GetAgent(ctx, tenantID, agentID)
	if err != nil {
		return target{}, fmt.Errorf("load agent: %w", err)
	}
	agentBinding, err := p.Store.GetAgentBinding(ctx, tenantID, agentID)
	if err != nil {
		return target{}, fmt.Errorf("load agent binding: %w", err)
	}
	profile, ok := p.Profiles[agentBinding.ClusterID]
	if !ok {
		return target{}, fmt.Errorf("%w: cluster profile %q is not configured", ErrProvisionFailed, agentBinding.ClusterID)
	}
	if !label.MatchString(agentBinding.Atespace) {
		return target{}, fmt.Errorf("%w: invalid atespace %q", ErrProvisionFailed, agentBinding.Atespace)
	}
	harnessAdapter := domain.NormalizeHarnessAdapter(agent.HarnessAdapter)
	if !domain.ValidHarnessAdapterName(harnessAdapter) {
		return target{}, fmt.Errorf("%w: agent %s has an invalid harnessAdapter %q", ErrProvisionFailed, agentID, agent.HarnessAdapter)
	}
	template := profile.AdapterTemplate(harnessAdapter)
	if template == "" {
		return target{}, fmt.Errorf("%w: cluster profile %q has no actorTemplate for harnessAdapter %q",
			ErrProvisionFailed, agentBinding.ClusterID, harnessAdapter)
	}
	if len(profile.EgressRules) == 0 {
		return target{}, fmt.Errorf("%w: cluster profile %q has no egressRules", ErrProvisionFailed, agentBinding.ClusterID)
	}
	if len(profile.Atespaces) > 0 && !slices.Contains(profile.Atespaces, agentBinding.Atespace) {
		return target{}, fmt.Errorf("%w: atespace %q is not allowed by cluster profile %q", ErrProvisionFailed, agentBinding.Atespace, agentBinding.ClusterID)
	}
	if _, err := EgressTemplateHash(profile.EgressRules); err != nil {
		return target{}, fmt.Errorf("%w: invalid egressRules in cluster profile %q: %v", ErrProvisionFailed, agentBinding.ClusterID, err)
	}
	ateClient, err := p.ateFor(profile)
	if err != nil {
		return target{}, fmt.Errorf("%w: %v", ErrProvisionFailed, err)
	}
	actorName := domain.DedicatedActorNameForGeneration(agentBinding.ClusterID, agentBinding.Atespace, tenantID, agentID, aggregateID, generation)
	if !label.MatchString(actorName) {
		return target{}, fmt.Errorf("%w: derived actor name %q is not a DNS-1123 label", ErrProvisionFailed, actorName)
	}
	return target{agentBinding: agentBinding, profile: profile, ate: ateClient, actorName: actorName, harnessAdapter: harnessAdapter, template: template}, nil
}

// EnsureAggregateBinding lazily provisions one dedicated actor per
// (tenant, agent, aggregate). The database row is the concurrency and lease
// control point; RPCs run outside transactions.
func (p *Provisioner) EnsureAggregateBinding(ctx context.Context, tenantID string, agentID uuid.UUID, aggregateID string) (uuid.UUID, error) {
	if aggregateID == "" {
		aggregateID = "default"
	}
	start := time.Now()
	generation, existing, err := p.loadGeneration(ctx, tenantID, agentID, aggregateID)
	if err != nil {
		metrics.ObserveProvision("failed", time.Since(start))
		audit.Log(p.logger(), "aggregate.provision", audit.ResultFailure,
			"tenant_id", tenantID, "agent_id", agentID, "aggregate_id", aggregateID, "error", audit.Error(err))
		return uuid.Nil, fmt.Errorf("%w: load aggregate binding: %w", ErrProvisionFailed, err)
	}
	resolved, err := p.resolveTarget(ctx, tenantID, agentID, aggregateID, generation)
	if err != nil {
		metrics.ObserveProvision("failed", time.Since(start))
		audit.Log(p.logger(), "aggregate.provision", audit.ResultFailure,
			"tenant_id", tenantID, "agent_id", agentID, "aggregate_id", aggregateID, "error", audit.Error(err))
		return uuid.Nil, err
	}
	agentBinding, profile, ateClient, actorName, template := resolved.agentBinding, resolved.profile, resolved.ate, resolved.actorName, resolved.template
	if existing != nil && existing.DesiredActorName != "" && existing.DesiredActorName != actorName {
		err := fmt.Errorf("%w: stored desired actor name %q does not match generation %d name %q",
			ErrProvisionFailed, existing.DesiredActorName, generation, actorName)
		metrics.ObserveProvision("failed", time.Since(start))
		audit.Log(p.logger(), "aggregate.provision", audit.ResultFailure,
			"tenant_id", tenantID, "agent_id", agentID, "aggregate_id", aggregateID,
			"actor_name", actorName, "error", audit.Error(err))
		return uuid.Nil, err
	}
	owner := p.owner()
	lease, poll := p.lease(), p.poll()
	claim, err := p.Store.ClaimAggregateBinding(ctx, tenantID, agentID, aggregateID, actorName, owner, lease, p.MaxAggregatesPerAgent)
	if err != nil {
		if errors.Is(err, domain.ErrAggregateQuota) {
			metrics.ObserveProvision("quota", time.Since(start))
			audit.Log(p.logger(), "aggregate.provision", audit.ResultFailure,
				"tenant_id", tenantID, "agent_id", agentID, "aggregate_id", aggregateID,
				"actor_name", actorName, "error", audit.Error(err))
			audit.Log(p.logger(), "aggregate.quota_exceeded", audit.ResultDenied,
				"tenant_id", tenantID, "agent_id", agentID, "aggregate_id", aggregateID,
				"actor_name", actorName, "max_aggregates_per_agent", p.MaxAggregatesPerAgent,
				"reason", "quota_exceeded", "error", audit.Error(err))
			p.logger().Warn("dedicated actor aggregate quota exceeded",
				"tenant_id", tenantID, "agent_id", agentID, "aggregate_id", aggregateID,
				"actor_name", actorName, "reason", "quota_exceeded",
				"max_aggregates_per_agent", p.MaxAggregatesPerAgent)
			return uuid.Nil, fmt.Errorf("%w: %v", ErrQuota, err)
		}
		metrics.ObserveProvision("failed", time.Since(start))
		audit.Log(p.logger(), "aggregate.provision", audit.ResultFailure,
			"tenant_id", tenantID, "agent_id", agentID, "aggregate_id", aggregateID,
			"actor_name", actorName, "error", audit.Error(err))
		return uuid.Nil, fmt.Errorf("claim aggregate binding: %w", err)
	}
	switch claim.Outcome {
	case domain.AggregateClaimReuse:
		return claim.BindingID, nil
	case domain.AggregateClaimResume:
		return p.resumeClaimed(ctx, ateClient, profile, agentBinding, tenantID, agentID, aggregateID, actorName, owner, resolved.harnessAdapter, claim.BindingID, claim.FenceEpoch)
	case domain.AggregateClaimWait:
		resolvedClaim, err := p.waitForClaim(ctx, tenantID, agentID, aggregateID, actorName, owner, lease, poll)
		if err != nil {
			outcome := "failed"
			if errors.Is(err, ErrProvisionTimeout) || errors.Is(err, context.DeadlineExceeded) {
				outcome = "timeout"
			}
			metrics.ObserveProvision(outcome, time.Since(start))
			audit.Log(p.logger(), "aggregate.provision", audit.ResultFailure,
				"tenant_id", tenantID, "agent_id", agentID, "aggregate_id", aggregateID,
				"actor_name", actorName, "error", audit.Error(err))
			return uuid.Nil, err
		}
		switch resolvedClaim.Outcome {
		case domain.AggregateClaimReuse:
			return resolvedClaim.BindingID, nil
		case domain.AggregateClaimResume:
			return p.resumeClaimed(ctx, ateClient, profile, agentBinding, tenantID, agentID, aggregateID, actorName, owner, resolved.harnessAdapter, resolvedClaim.BindingID, resolvedClaim.FenceEpoch)
		case domain.AggregateClaimClaimed:
			claim = resolvedClaim
		default:
			return uuid.Nil, fmt.Errorf("%w: unknown claim outcome %q", ErrProvisionFailed, resolvedClaim.Outcome)
		}
	case domain.AggregateClaimClaimed:
	default:
		return uuid.Nil, fmt.Errorf("%w: unknown claim outcome %q", ErrProvisionFailed, claim.Outcome)
	}
	logger := p.logger().With(
		"tenant_id", tenantID, "agent_id", agentID, "aggregate_id", aggregateID,
		"actor_name", actorName,
	)
	l := domain.AggregateLease{TenantID: tenantID, AgentID: agentID, AggregateID: aggregateID,
		BindingID: claim.Record.ActiveBindingID, State: "provisioning", Owner: owner}
	l.Epoch, err = p.Store.ReadAggregateLease(ctx, l)
	if err != nil {
		return uuid.Nil, fmt.Errorf("%w: read provisioning lease: %w", ErrProvisionFailed, err)
	}
	logger.Info("provisioning dedicated actor")
	bindingID, actorUID, err := p.provisionAndCommit(ctx, ateClient, profile, template, agentBinding, tenantID, agentID, aggregateID, actorName, resolved.harnessAdapter, l)
	if err != nil {
		// Phase 1 deliberately does not call DeleteActor as compensation:
		// actor names are deterministic and CreateActor is idempotent via
		// GetActor, so a retry reuses a partially created actor instead of
		// leaving a growing set of orphans.
		outcome := "failed"
		switch {
		case errors.Is(err, ateapi.ErrCapacity):
			outcome = "capacity"
		case errors.Is(err, ErrProvisionTimeout), errors.Is(err, context.DeadlineExceeded):
			outcome = "timeout"
		}
		metrics.ObserveProvision(outcome, time.Since(start))
		audit.Log(p.logger(), "aggregate.provision", audit.ResultFailure,
			"tenant_id", tenantID, "agent_id", agentID, "aggregate_id", aggregateID,
			"actor_name", actorName, "error", audit.Error(err))
		p.markFailed(l, err)
		p.logCapacity(logger, tenantID, agentID, aggregateID, actorName, err)
		logger.Warn("dedicated actor provisioning failed", "error", err)
		return uuid.Nil, fmt.Errorf("%w: %w", ErrProvisionFailed, err)
	}
	metrics.ObserveProvision("success", time.Since(start))
	audit.Log(p.logger(), "aggregate.provision", audit.ResultSuccess,
		"tenant_id", tenantID, "agent_id", agentID, "aggregate_id", aggregateID,
		"actor_name", actorName, "binding_id", bindingID, "actor_uid", actorUID)
	logger.Info("dedicated actor provisioned", "actor_uid", actorUID, "binding_id", bindingID)
	return bindingID, nil
}

func (p *Provisioner) waitForClaim(ctx context.Context, tenantID string, agentID uuid.UUID, aggregateID, desiredActorName, owner string, lease, poll time.Duration) (domain.AggregateClaim, error) {
	for {
		record, err := p.Store.GetAggregateBinding(ctx, tenantID, agentID, aggregateID)
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return domain.AggregateClaim{}, fmt.Errorf("%w: aggregate binding disappeared while waiting", ErrProvisionFailed)
			}
			return domain.AggregateClaim{}, fmt.Errorf("read aggregate binding: %w", err)
		}
		switch record.State {
		case "active", "config_switching":
			if record.ActiveBindingID != nil {
				return domain.AggregateClaim{Outcome: domain.AggregateClaimReuse, BindingID: *record.ActiveBindingID, Record: record}, nil
			}
			return domain.AggregateClaim{}, fmt.Errorf("%w: aggregate binding state %s has no active binding", ErrProvisionFailed, record.State)
		case "suspended":
			if record.ActiveBindingID == nil {
				return domain.AggregateClaim{}, fmt.Errorf("%w: aggregate binding state %s has no active binding", ErrProvisionFailed, record.State)
			}
			claim, err := p.Store.ClaimAggregateBinding(ctx, tenantID, agentID, aggregateID, desiredActorName, owner, lease, 0)
			if err != nil {
				return domain.AggregateClaim{}, fmt.Errorf("claim aggregate resume: %w", err)
			}
			if claim.Outcome == domain.AggregateClaimResume || claim.Outcome == domain.AggregateClaimReuse {
				return claim, nil
			}
		case "suspending":
			// A suspend fence is in flight; wait for it to settle to active or
			// suspended, or for its lease to be reclaimed.
		case "failed", "retired", "deleting", "emergency_stopping", "emergency_failed":
			detail := ""
			if record.LastError != nil {
				detail = *record.LastError
			}
			return domain.AggregateClaim{}, fmt.Errorf("%w: aggregate binding state %s: %s", ErrProvisionFailed, record.State, detail)
		case "provisioning":
			expired := record.LeaseExpiresAt == nil || !record.LeaseExpiresAt.After(p.now())
			if expired || record.LeaseOwner == nil || *record.LeaseOwner == "" {
				claim, err := p.Store.ClaimAggregateBinding(ctx, tenantID, agentID, aggregateID, desiredActorName, owner, lease, 0)
				if err != nil {
					return domain.AggregateClaim{}, fmt.Errorf("reclaim aggregate binding: %w", err)
				}
				switch claim.Outcome {
				case domain.AggregateClaimReuse, domain.AggregateClaimClaimed, domain.AggregateClaimResume:
					return claim, nil
				case domain.AggregateClaimWait:
				default:
					return domain.AggregateClaim{}, fmt.Errorf("%w: unknown claim outcome %q", ErrProvisionFailed, claim.Outcome)
				}
			}
		default:
			return domain.AggregateClaim{}, fmt.Errorf("%w: aggregate binding has unknown state %q", ErrProvisionFailed, record.State)
		}
		timer := time.NewTimer(poll)
		select {
		case <-ctx.Done():
			timer.Stop()
			if errors.Is(ctx.Err(), context.DeadlineExceeded) {
				return domain.AggregateClaim{}, fmt.Errorf("%w: %v", ErrProvisionTimeout, ctx.Err())
			}
			return domain.AggregateClaim{}, ctx.Err()
		case <-timer.C:
		}
	}
}

func registrationFor(binding domain.Binding, harnessAdapter string) domain.Registration {
	return domain.Registration{
		ClusterID: binding.ClusterID, Atespace: binding.Atespace,
		ActorName: binding.ActorName, CredentialRef: binding.CredentialRef,
		HarnessAdapter: harnessAdapter,
	}
}

func bindingMatches(binding domain.Binding, tenantID string, agentID uuid.UUID, aggregateID, actorName string, agentBinding domain.Binding) bool {
	return binding.TenantID == tenantID && binding.AgentID == agentID &&
		binding.AggregateID == aggregateID && binding.ActorName == actorName &&
		binding.ClusterID == agentBinding.ClusterID && binding.Atespace == agentBinding.Atespace
}

func (p *Provisioner) provisionAndCommit(ctx context.Context, ateClient AteAPI, profile actor.Profile, template string, agentBinding domain.Binding, tenantID string, agentID uuid.UUID, aggregateID, actorName, harnessAdapter string, l domain.AggregateLease) (uuid.UUID, string, error) {
	ctx = actor.WithLeaseCheck(ctx, func(ctx context.Context) error { return p.Store.CheckAggregateLease(ctx, l) })
	egressHash, err := EgressTemplateHash(profile.EgressRules)
	if err != nil {
		return uuid.Nil, "", fmt.Errorf("hash egress template: %w", err)
	}
	if err := p.Store.CheckAggregateLease(ctx, l); err != nil {
		return uuid.Nil, "", err
	}
	created, err := ateClient.CreateActor(ctx, agentBinding.Atespace, actorName, template)
	if err != nil {
		return uuid.Nil, "", fmt.Errorf("create actor: %w", err)
	}
	if created.UID == "" {
		return uuid.Nil, "", errors.New("create actor returned empty uid")
	}
	expectedUID := created.UID
	if err := p.Store.CheckAggregateLease(ctx, l); err != nil {
		return uuid.Nil, "", err
	}
	if err := ateClient.CreateActorEgressPolicy(ctx, agentBinding.Atespace, actorName, profile.EgressRules); err != nil {
		return uuid.Nil, "", fmt.Errorf("create actor egress policy: %w", err)
	}
	if err := p.Store.CheckAggregateLease(ctx, l); err != nil {
		return uuid.Nil, "", err
	}
	resumed, _, err := ateClient.ResumeActor(ctx, agentBinding.Atespace, actorName)
	if err != nil {
		return uuid.Nil, "", fmt.Errorf("resume actor: %w", err)
	}
	if resumed.UID != expectedUID {
		return uuid.Nil, "", fmt.Errorf("resume actor uid %q does not match create uid %q", resumed.UID, expectedUID)
	}
	if err := p.Store.CheckAggregateLease(ctx, l); err != nil {
		return uuid.Nil, "", err
	}
	probed, err := p.Prober.Probe(ctx, registrationFor(domain.Binding{
		ClusterID: agentBinding.ClusterID, Atespace: agentBinding.Atespace,
		ActorName: actorName, CredentialRef: agentBinding.CredentialRef,
	}, harnessAdapter))
	if err != nil {
		return uuid.Nil, "", fmt.Errorf("probe actor: %w", err)
	}
	if probed.ActorUID != expectedUID {
		return uuid.Nil, "", fmt.Errorf("probed actor uid %q does not match expected %q", probed.ActorUID, expectedUID)
	}
	if probed.HarnessID == "" {
		return uuid.Nil, "", errors.New("probed actor returned empty harness id")
	}
	gate, err := configGateForActor(ctx, ateClient, resumed, probed.ConfigGate)
	if err != nil {
		return uuid.Nil, "", err
	}
	binding := domain.Binding{
		ID: uuid.New(), TenantID: tenantID, AgentID: agentID,
		AggregateID: aggregateID, ClusterID: agentBinding.ClusterID,
		Atespace: agentBinding.Atespace, ActorName: actorName,
		ActorUID: probed.ActorUID, HarnessID: probed.HarnessID, ConfigGate: gate,
		CredentialRef: agentBinding.CredentialRef,
	}
	bindingID, err := p.Store.CommitAggregateBinding(ctx, binding, l, egressHash)
	if err != nil {
		return uuid.Nil, "", fmt.Errorf("commit aggregate binding: %w", err)
	}
	return bindingID, expectedUID, nil
}

func (p *Provisioner) resumeClaimed(ctx context.Context, ateClient AteAPI, profile actor.Profile, agentBinding domain.Binding, tenantID string, agentID uuid.UUID, aggregateID, actorName, owner, harnessAdapter string, bindingID uuid.UUID, epoch int64) (resultID uuid.UUID, resultErr error) {
	defer func() {
		outcome := "success"
		result := audit.ResultSuccess
		if resultErr != nil {
			outcome = "failed"
			result = audit.ResultFailure
			if errors.Is(resultErr, ateapi.ErrCapacity) {
				outcome = "capacity"
			}
		}
		metrics.IncAggregateResume(outcome)
		attrs := []any{"tenant_id", tenantID, "agent_id", agentID, "aggregate_id", aggregateID,
			"actor_name", actorName, "binding_id", bindingID}
		if resultErr != nil {
			attrs = append(attrs, "error", audit.Error(resultErr))
		}
		audit.Log(p.logger(), "aggregate.resume", result, attrs...)
	}()
	logger := p.logger().With(
		"tenant_id", tenantID, "agent_id", agentID, "aggregate_id", aggregateID,
		"actor_name", actorName,
	)
	markFailed := func(err error) {
		p.markResumeFailed(tenantID, agentID, aggregateID, owner, bindingID, epoch, err)
	}
	checkLease := func(ctx context.Context) error {
		return p.Store.CheckAggregateResumeLease(ctx, tenantID, agentID, aggregateID, owner, bindingID, epoch)
	}
	ctx = actor.WithLeaseCheck(ctx, checkLease)
	binding, err := p.Store.GetBinding(ctx, bindingID)
	if err != nil {
		wrapped := fmt.Errorf("load suspended aggregate binding: %w", err)
		markFailed(wrapped)
		return uuid.Nil, fmt.Errorf("%w: %w", ErrProvisionFailed, wrapped)
	}
	if binding.ID != bindingID || !bindingMatches(binding, tenantID, agentID, aggregateID, actorName, agentBinding) {
		wrapped := errors.New("suspended aggregate binding does not match aggregate mapping")
		markFailed(wrapped)
		return uuid.Nil, fmt.Errorf("%w: %w", ErrProvisionFailed, wrapped)
	}
	logger.Info("resuming dedicated actor")
	if err := checkLease(ctx); err != nil {
		return uuid.Nil, fmt.Errorf("%w: revalidate lease before resume: %w", ErrProvisionFailed, err)
	}
	recoverAbnormal := func() (bool, error) {
		return p.recoverAbnormalSuspendedResume(ctx, ateClient, profile, binding, owner, epoch, harnessAdapter)
	}
	// Complete any Revert that was in flight when a previous recovery attempt
	// was interrupted: the marker is set under a recovery fence before the
	// Revert RPC and cleared when the epoch is persisted. A SUSPENDED Actor
	// means the Revert applied remotely, so the epoch must be advanced and the
	// captured references GET-checked before dispatch reopens; a CRASHED Actor
	// falls through to the abnormal-resume path, which retries the guarded
	// Revert under a fresh recovery fence.
	if s, ok := p.Store.(*store.Store); ok {
		pendingRevert, err := s.RevertPending(ctx, binding.ID)
		if err != nil {
			wrapped := fmt.Errorf("check pending revert: %w", err)
			markFailed(wrapped)
			return uuid.Nil, fmt.Errorf("%w: %w", ErrProvisionFailed, wrapped)
		}
		if pendingRevert {
			current, err := ateClient.GetActor(ctx, binding.Atespace, binding.ActorName)
			if err != nil {
				wrapped := fmt.Errorf("read actor for pending revert: %w", err)
				markFailed(wrapped)
				return uuid.Nil, fmt.Errorf("%w: %w", ErrProvisionFailed, wrapped)
			}
			if current.UID != binding.ActorUID {
				wrapped := fmt.Errorf("pending revert actor uid %q does not match bound uid %q", current.UID, binding.ActorUID)
				markFailed(wrapped)
				return uuid.Nil, fmt.Errorf("%w: %w", ErrProvisionFailed, wrapped)
			}
			if current.State == "ACTOR_STATE_SUSPENDED" {
				recovered, err := p.completeSuspendedPendingRevert(ctx, ateClient, profile, binding, owner, epoch, harnessAdapter)
				if err != nil {
					wrapped := fmt.Errorf("complete pending revert: %w", err)
					markFailed(wrapped)
					return uuid.Nil, fmt.Errorf("%w: %w", ErrProvisionFailed, wrapped)
				}
				if !recovered {
					wrapped := errors.New("pending revert completion unavailable")
					markFailed(wrapped)
					return uuid.Nil, fmt.Errorf("%w: %w", ErrProvisionFailed, wrapped)
				}
				logger.Info("dedicated actor recovered after pending revert", "actor_uid", binding.ActorUID, "binding_id", bindingID)
				return bindingID, nil
			}
		}
	}
	resumed, _, err := ateClient.ResumeActor(ctx, binding.Atespace, binding.ActorName)
	if err != nil {
		p.logCapacity(logger, tenantID, agentID, aggregateID, actorName, err)
		if recovered, recoverErr := recoverAbnormal(); recoverErr != nil {
			wrapped := fmt.Errorf("recover abnormal resume: %w", recoverErr)
			markFailed(wrapped)
			return uuid.Nil, fmt.Errorf("%w: %w", ErrProvisionFailed, wrapped)
		} else if recovered {
			logger.Info("dedicated actor recovered after guarded revert", "actor_uid", binding.ActorUID, "binding_id", bindingID)
			return bindingID, nil
		}
		wrapped := fmt.Errorf("resume actor: %w", err)
		markFailed(wrapped)
		return uuid.Nil, fmt.Errorf("%w: %w", ErrProvisionFailed, wrapped)
	}
	if resumed.UID != binding.ActorUID {
		wrapped := fmt.Errorf("resume actor uid %q does not match bound uid %q", resumed.UID, binding.ActorUID)
		markFailed(wrapped)
		return uuid.Nil, fmt.Errorf("%w: %w", ErrProvisionFailed, wrapped)
	}
	if err := checkLease(ctx); err != nil {
		return uuid.Nil, fmt.Errorf("%w: revalidate lease before probe: %w", ErrProvisionFailed, err)
	}
	probed, err := p.Prober.Probe(ctx, registrationFor(binding, harnessAdapter))
	if err != nil {
		if recovered, recoverErr := recoverAbnormal(); recoverErr != nil {
			wrapped := fmt.Errorf("recover abnormal resume: %w", recoverErr)
			markFailed(wrapped)
			return uuid.Nil, fmt.Errorf("%w: %w", ErrProvisionFailed, wrapped)
		} else if recovered {
			logger.Info("dedicated actor recovered after guarded revert", "actor_uid", binding.ActorUID, "binding_id", bindingID)
			return bindingID, nil
		}
		wrapped := fmt.Errorf("probe actor: %w", err)
		markFailed(wrapped)
		return uuid.Nil, fmt.Errorf("%w: %w", ErrProvisionFailed, wrapped)
	}
	if probed.ActorUID != binding.ActorUID || probed.HarnessID != binding.HarnessID {
		wrapped := fmt.Errorf("probed actor identity uid=%q harness=%q does not match pinned binding uid=%q harness=%q",
			probed.ActorUID, probed.HarnessID, binding.ActorUID, binding.HarnessID)
		markFailed(wrapped)
		return uuid.Nil, fmt.Errorf("%w: %w", ErrProvisionFailed, wrapped)
	}
	if err := p.observeConfigGate(ctx, ateClient, resumed, binding, probed.ConfigGate, "suspended", owner, epoch); err != nil {
		wrapped := fmt.Errorf("observe actor config gate: %w", err)
		markFailed(wrapped)
		return uuid.Nil, fmt.Errorf("%w: %w", ErrProvisionFailed, wrapped)
	}
	if err := p.Store.CommitAggregateResume(ctx, tenantID, agentID, aggregateID, owner, bindingID, epoch); err != nil {
		wrapped := fmt.Errorf("commit aggregate resume: %w", err)
		logger.Error("commit aggregate resume", "error", err)
		return uuid.Nil, fmt.Errorf("%w: %w", ErrProvisionFailed, wrapped)
	}
	logger.Info("dedicated actor resumed", "actor_uid", binding.ActorUID, "binding_id", bindingID)
	return bindingID, nil
}

// ResumeAggregate ensures a suspended aggregate binding is awake and active.
// Active bindings return without an RPC; suspended bindings use the
// lease/poll protocol so concurrent requests share one resume.
func (p *Provisioner) ResumeAggregate(ctx context.Context, tenantID string, agentID uuid.UUID, aggregateID string) error {
	if aggregateID == "" {
		aggregateID = "default"
	}
	generation, existing, err := p.loadGeneration(ctx, tenantID, agentID, aggregateID)
	if err != nil {
		return fmt.Errorf("load aggregate binding: %w", err)
	}
	if existing == nil {
		return fmt.Errorf("%w: aggregate binding does not exist", ErrProvisionFailed)
	}
	if existing.State == "config_switching" {
		return domain.ErrAggregateConfigSwitching
	}
	resolved, err := p.resolveTarget(ctx, tenantID, agentID, aggregateID, generation)
	if err != nil {
		return err
	}
	agentBinding, profile, ateClient, actorName := resolved.agentBinding, resolved.profile, resolved.ate, resolved.actorName
	if existing.DesiredActorName != "" && existing.DesiredActorName != actorName {
		return fmt.Errorf("%w: stored desired actor name %q does not match generation %d name %q",
			ErrProvisionFailed, existing.DesiredActorName, generation, actorName)
	}
	owner := p.owner()
	lease, poll := p.lease(), p.poll()
	for {
		record, err := p.Store.GetAggregateBinding(ctx, tenantID, agentID, aggregateID)
		if err != nil {
			return fmt.Errorf("load aggregate binding: %w", err)
		}
		switch record.State {
		case "config_switching":
			return domain.ErrAggregateConfigSwitching
		case "active":
			if record.ActiveBindingID == nil {
				return fmt.Errorf("%w: aggregate binding state active has no active binding", ErrProvisionFailed)
			}
			return nil
		case "suspended":
			if record.ActiveBindingID == nil {
				return fmt.Errorf("%w: aggregate binding state suspended has no active binding", ErrProvisionFailed)
			}
			claim, err := p.Store.ClaimAggregateBinding(ctx, tenantID, agentID, aggregateID, actorName, owner, lease, 0)
			if err != nil {
				return fmt.Errorf("claim aggregate resume: %w", err)
			}
			switch claim.Outcome {
			case domain.AggregateClaimReuse:
				if claim.Record.State == "config_switching" {
					return domain.ErrAggregateConfigSwitching
				}
				return nil
			case domain.AggregateClaimResume:
				_, err := p.resumeClaimed(ctx, ateClient, profile, agentBinding, tenantID, agentID, aggregateID, actorName, owner, resolved.harnessAdapter, claim.BindingID, claim.FenceEpoch)
				return err
			case domain.AggregateClaimWait:
			default:
				return fmt.Errorf("%w: unknown claim outcome %q", ErrProvisionFailed, claim.Outcome)
			}
		case "suspending":
			// Wait for the in-flight suspend fence to settle or be reclaimed.
		default:
			return fmt.Errorf("%w: aggregate binding state %s cannot be resumed", ErrProvisionFailed, record.State)
		}
		timer := time.NewTimer(poll)
		select {
		case <-ctx.Done():
			timer.Stop()
			if errors.Is(ctx.Err(), context.DeadlineExceeded) {
				return fmt.Errorf("%w: %v", ErrProvisionTimeout, ctx.Err())
			}
			return ctx.Err()
		case <-timer.C:
		}
	}
}

// RecoverAggregate force-resumes a dedicated Actor even when the DB still says
// active, covering the race where an external suspend succeeded but its
// conditional DB update missed. It validates UID/Harness before returning.
func (p *Provisioner) RecoverAggregate(ctx context.Context, tenantID string, agentID uuid.UUID, aggregateID string) error {
	return p.recoverAggregate(ctx, tenantID, agentID, aggregateID, nil)
}

func (p *Provisioner) RecoverWithDispatchClaim(ctx context.Context, tenantID string, agentID uuid.UUID, aggregateID string, dispatch *store.DispatchClaim) error {
	return p.recoverAggregate(ctx, tenantID, agentID, aggregateID, dispatch)
}

func (p *Provisioner) recoverAggregate(ctx context.Context, tenantID string, agentID uuid.UUID, aggregateID string, dispatch *store.DispatchClaim) (resultErr error) {
	if aggregateID == "" {
		aggregateID = "default"
	}
	generation, loaded, err := p.loadGeneration(ctx, tenantID, agentID, aggregateID)
	if err != nil {
		return fmt.Errorf("load aggregate binding: %w", err)
	}
	if loaded == nil {
		return fmt.Errorf("%w: aggregate binding does not exist", ErrProvisionFailed)
	}
	resolved, err := p.resolveTarget(ctx, tenantID, agentID, aggregateID, generation)
	if err != nil {
		return err
	}
	agentBinding, profile, ateClient, actorName, harnessAdapter := resolved.agentBinding, resolved.profile, resolved.ate, resolved.actorName, resolved.harnessAdapter
	record := *loaded
	if record.DesiredActorName != "" && record.DesiredActorName != actorName {
		return fmt.Errorf("%w: stored desired actor name %q does not match generation %d name %q",
			ErrProvisionFailed, record.DesiredActorName, generation, actorName)
	}
	if record.State == "suspended" {
		return p.ResumeAggregate(ctx, tenantID, agentID, aggregateID)
	}
	if (record.State != "active" && record.State != "config_switching") || record.ActiveBindingID == nil {
		return fmt.Errorf("%w: aggregate binding state %s cannot be recovered", ErrProvisionFailed, record.State)
	}
	binding, err := p.Store.GetBinding(ctx, *record.ActiveBindingID)
	if err != nil {
		return fmt.Errorf("load active aggregate binding: %w", err)
	}
	if binding.ID != *record.ActiveBindingID || !bindingMatches(binding, tenantID, agentID, aggregateID, actorName, agentBinding) {
		return fmt.Errorf("%w: active aggregate binding does not match aggregate mapping", ErrProvisionFailed)
	}
	s, ok := p.Store.(*store.Store)
	if !ok {
		return errors.New("aggregate recovery lease is unavailable")
	}
	l, err := s.ClaimRecoverySwitch(ctx, binding, p.owner(), p.lease(), dispatch)
	if err != nil {
		return err
	}
	var own store.DispatchClaim
	if dispatch != nil {
		own = *dispatch
	}
	opCtx, cancel := context.WithTimeout(ctx, min(p.operationTimeout(), p.lease()))
	defer cancel()
	check := func(ctx context.Context) error {
		drained, err := s.CheckRecoverySwitch(ctx, l, own)
		if err == nil && !drained {
			return domain.ErrAggregateConfigSwitching
		}
		return err
	}
	timer := time.NewTicker(p.poll())
	defer timer.Stop()
	for err := check(opCtx); err != nil; err = check(opCtx) {
		if !errors.Is(err, domain.ErrAggregateConfigSwitching) || dispatch == nil {
			return err
		}
		select {
		case <-opCtx.Done():
			return errors.Join(domain.ErrAggregateConfigSwitching, opCtx.Err())
		case <-timer.C:
		}
	}
	opCtx = actor.WithLeaseCheck(opCtx, check)
	defer func() {
		outcome := "success"
		result := audit.ResultSuccess
		if resultErr != nil {
			outcome = "failed"
			result = audit.ResultFailure
			if errors.Is(resultErr, ateapi.ErrCapacity) {
				outcome = "capacity"
			}
		}
		metrics.IncAggregateResume(outcome)
		attrs := []any{"tenant_id", tenantID, "agent_id", agentID, "aggregate_id", aggregateID,
			"actor_name", actorName, "binding_id", binding.ID}
		if resultErr != nil {
			attrs = append(attrs, "error", audit.Error(resultErr))
		}
		audit.Log(p.logger(), "aggregate.resume", result, attrs...)
	}()
	logger := p.logger().With(
		"tenant_id", tenantID, "agent_id", agentID, "aggregate_id", aggregateID,
		"actor_name", actorName,
	)
	finishRevertedRecovery := func(snapshotID string) error {
		epoch, err := p.beginRollback(opCtx, s, binding, l, snapshotID)
		if err != nil {
			return err
		}
		finish := func(ctx context.Context) error { return s.FinishRecoverySwitch(ctx, l, own) }
		return p.completeRevertedRecovery(opCtx, ateClient, binding, harnessAdapter, l, check, finish, epoch)
	}
	revertRecovery := func() (bool, error) {
		snapshotID, reverted, err := p.guardedRevert(opCtx, ateClient, profile, binding, l, check)
		if err != nil || !reverted {
			return false, err
		}
		if err := finishRevertedRecovery(snapshotID); err != nil {
			return false, err
		}
		return true, nil
	}
	// Complete any Revert that was in flight when the previous recovery attempt
	// was interrupted. The marker is set under the recovery lease before the
	// Revert RPC and cleared when the epoch is persisted; a SUSPENDED Actor
	// means the Revert applied remotely, a CRASHED one that it never did.
	// Either way the epoch must be advanced once, the Actor resumed and
	// verified, and the captured references GET-checked before dispatch reopens.
	if pendingRevert, err := s.RevertPending(opCtx, binding.ID); err != nil {
		return err
	} else if pendingRevert {
		if err := check(opCtx); err != nil {
			return err
		}
		current, err := ateClient.GetActor(opCtx, binding.Atespace, binding.ActorName)
		if err != nil {
			return fmt.Errorf("read actor for pending revert: %w", err)
		}
		if current.UID != binding.ActorUID {
			return fmt.Errorf("%w: pending revert actor uid %q does not match bound uid %q", ErrProvisionFailed, current.UID, binding.ActorUID)
		}
		switch current.State {
		case "ACTOR_STATE_SUSPENDED":
			if err := finishRevertedRecovery(""); err != nil {
				return err
			}
			logger.Info("recovered dedicated actor after pending revert", "actor_uid", binding.ActorUID, "binding_id", binding.ID)
			return nil
		case "ACTOR_STATE_CRASHED":
			snapshotID, reverted, err := p.guardedRevert(opCtx, ateClient, profile, binding, l, check)
			if err != nil {
				return err
			}
			if !reverted {
				return fmt.Errorf("%w: retry of pending guarded revert was rejected", ErrProvisionFailed)
			}
			if err := finishRevertedRecovery(snapshotID); err != nil {
				return err
			}
			logger.Info("recovered dedicated actor after pending guarded revert", "actor_uid", binding.ActorUID, "binding_id", binding.ID)
			return nil
		default:
			return fmt.Errorf("%w: pending revert actor in state %q", ErrProvisionFailed, current.State)
		}
	}
	resumed, _, err := ateClient.ResumeActor(opCtx, binding.Atespace, binding.ActorName)
	if err != nil {
		p.logCapacity(logger, tenantID, agentID, aggregateID, actorName, err)
		if recovered, recoverErr := revertRecovery(); recoverErr != nil {
			return recoverErr
		} else if recovered {
			logger.Info("recovered dedicated actor after guarded revert", "actor_uid", binding.ActorUID, "binding_id", binding.ID)
			return nil
		}
		return fmt.Errorf("%w: resume actor: %w", ErrProvisionFailed, err)
	}
	if resumed.UID != binding.ActorUID {
		return fmt.Errorf("%w: resume actor uid %q does not match bound uid %q", ErrProvisionFailed, resumed.UID, binding.ActorUID)
	}
	if err := check(opCtx); err != nil {
		return err
	}
	probed, err := p.Prober.Probe(opCtx, registrationFor(binding, harnessAdapter))
	if err != nil {
		if recovered, recoverErr := revertRecovery(); recoverErr != nil {
			return recoverErr
		} else if recovered {
			logger.Info("recovered dedicated actor after guarded revert", "actor_uid", binding.ActorUID, "binding_id", binding.ID)
			return nil
		}
		return fmt.Errorf("%w: probe actor: %w", ErrProvisionFailed, err)
	}
	if probed.ActorUID != binding.ActorUID || probed.HarnessID != binding.HarnessID {
		return fmt.Errorf("%w: probed actor identity does not match pinned binding", ErrProvisionFailed)
	}
	if err := p.observeConfigGate(opCtx, ateClient, resumed, binding, probed.ConfigGate, "config_switching", l.Owner, l.Epoch); err != nil {
		return fmt.Errorf("observe config gate after recovery: %w", err)
	}
	if epoch, pending, err := s.CurrentRollbackEpoch(opCtx, binding.ID); err != nil {
		return err
	} else if pending {
		if err := p.ReconcileRollback(opCtx, binding, l, epoch); err != nil {
			return err
		}
	}
	if err := s.FinishRecoverySwitch(opCtx, l, own); err != nil {
		return err
	}
	logger.Info("recovered dedicated actor", "actor_uid", binding.ActorUID, "binding_id", binding.ID)
	return nil
}

func (p *Provisioner) deleteAggregateActor(ctx context.Context, tenantID string, agentID uuid.UUID, record domain.AggregateBindingRecord) (string, error) {
	agentBinding, err := p.Store.GetAgentBinding(ctx, tenantID, agentID)
	if err != nil {
		return "", fmt.Errorf("load agent binding: %w", err)
	}
	profile, ok := p.Profiles[agentBinding.ClusterID]
	if !ok {
		return "", fmt.Errorf("cluster profile %q is not configured", agentBinding.ClusterID)
	}
	ateClient, err := p.ateFor(profile)
	if err != nil {
		return "", err
	}
	actorName := record.DesiredActorName
	if actorName == "" && record.ActiveBindingID != nil {
		binding, err := p.Store.GetBinding(ctx, *record.ActiveBindingID)
		if err != nil {
			return "", fmt.Errorf("load active binding: %w", err)
		}
		actorName = binding.ActorName
	}
	if actorName == "" {
		return "", errors.New("aggregate binding has no actor name")
	}
	return deleteActor(ctx, 30*time.Second, func(ctx context.Context) error {
		return ateClient.DeleteActor(ctx, agentBinding.Atespace, actorName)
	})
}

func deleteActor(ctx context.Context, timeout time.Duration, delete func(context.Context) error) (string, error) {
	opCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	if err := delete(opCtx); err != nil {
		if errors.Is(err, ateapi.ErrNotFound) {
			return "not_found", nil
		}
		return "", fmt.Errorf("delete actor: %w", err)
	}
	return "success", nil
}

// RetireAggregate manually retires an aggregate: no in-flight requests, delete
// its Actor (NotFound tolerated), mark state retired, keep binding history. It
// is idempotent and audited as aggregate.retire (not counted in the automatic
// delete metric).
func (p *Provisioner) RetireAggregate(ctx context.Context, tenantID string, agentID uuid.UUID, aggregateID string) (domain.AggregateBinding, error) {
	if aggregateID == "" {
		aggregateID = "default"
	}
	record, err := p.Store.GetAggregateBinding(ctx, tenantID, agentID, aggregateID)
	if err != nil {
		return domain.AggregateBinding{}, err
	}
	if record.State == "config_switching" || record.State == "emergency_stopping" || record.State == "emergency_failed" {
		return domain.AggregateBinding{}, domain.ErrAggregateStateChanged
	}
	actorName := record.DesiredActorName
	if record.State == "retired" {
		view, err := p.Store.GetAggregateBindingView(ctx, tenantID, agentID, aggregateID)
		if err != nil {
			return domain.AggregateBinding{}, err
		}
		audit.Log(p.logger(), "aggregate.retire", audit.ResultSuccess,
			"tenant_id", tenantID, "agent_id", agentID, "aggregate_id", aggregateID,
			"actor_name", actorName, "idempotent", true)
		return view, nil
	}
	inFlight, err := p.Store.AggregateHasInFlight(ctx, tenantID, agentID, aggregateID)
	if err != nil {
		return domain.AggregateBinding{}, fmt.Errorf("check aggregate in-flight requests: %w", err)
	}
	if inFlight {
		audit.Log(p.logger(), "aggregate.retire", audit.ResultFailure,
			"tenant_id", tenantID, "agent_id", agentID, "aggregate_id", aggregateID,
			"actor_name", actorName, "error", audit.Error(domain.ErrAggregateInFlight))
		return domain.AggregateBinding{}, domain.ErrAggregateInFlight
	}
	outcome, err := p.deleteAggregateActor(ctx, tenantID, agentID, record)
	if err != nil {
		wrapped := fmt.Errorf("%w: %w", ErrProvisionFailed, err)
		audit.Log(p.logger(), "aggregate.retire", audit.ResultFailure,
			"tenant_id", tenantID, "agent_id", agentID, "aggregate_id", aggregateID,
			"actor_name", actorName, "error", audit.Error(wrapped))
		return domain.AggregateBinding{}, wrapped
	}
	if _, err := p.Store.RetireAggregateBinding(ctx, tenantID, agentID, aggregateID); err != nil {
		if errors.Is(err, domain.ErrAggregateInFlight) {
			audit.Log(p.logger(), "aggregate.retire", audit.ResultFailure,
				"tenant_id", tenantID, "agent_id", agentID, "aggregate_id", aggregateID,
				"actor_name", actorName, "error", audit.Error(err))
			return domain.AggregateBinding{}, err
		}
		wrapped := fmt.Errorf("%w: retire aggregate binding: %w", ErrProvisionFailed, err)
		audit.Log(p.logger(), "aggregate.retire", audit.ResultFailure,
			"tenant_id", tenantID, "agent_id", agentID, "aggregate_id", aggregateID,
			"actor_name", actorName, "error", audit.Error(wrapped))
		return domain.AggregateBinding{}, wrapped
	}
	view, err := p.Store.GetAggregateBindingView(ctx, tenantID, agentID, aggregateID)
	if err != nil {
		return domain.AggregateBinding{}, err
	}
	audit.Log(p.logger(), "aggregate.retire", audit.ResultSuccess,
		"tenant_id", tenantID, "agent_id", agentID, "aggregate_id", aggregateID,
		"actor_name", actorName, "outcome", outcome, "state", view.State)
	return view, nil
}

// ResetAggregate manually rotates an aggregate to a new generation: delete the
// old Actor (NotFound tolerated), increment generation and desired actor name,
// clear live state, fail raced requests on the old binding, and leave state
// retired so the next request provisions a clean Actor/harness namespace.
func (p *Provisioner) ResetAggregate(ctx context.Context, tenantID string, agentID uuid.UUID, aggregateID string) (domain.AggregateBinding, error) {
	if aggregateID == "" {
		aggregateID = "default"
	}
	record, err := p.Store.GetAggregateBinding(ctx, tenantID, agentID, aggregateID)
	if err != nil {
		return domain.AggregateBinding{}, err
	}
	if record.State == "config_switching" || record.State == "emergency_stopping" || record.State == "emergency_failed" {
		return domain.AggregateBinding{}, domain.ErrAggregateStateChanged
	}
	previousName := record.DesiredActorName
	inFlight, err := p.Store.AggregateHasInFlight(ctx, tenantID, agentID, aggregateID)
	if err != nil {
		return domain.AggregateBinding{}, fmt.Errorf("check aggregate in-flight requests: %w", err)
	}
	if inFlight {
		audit.Log(p.logger(), "aggregate.reset", audit.ResultFailure,
			"tenant_id", tenantID, "agent_id", agentID, "aggregate_id", aggregateID,
			"actor_name", previousName, "error", audit.Error(domain.ErrAggregateInFlight))
		return domain.AggregateBinding{}, domain.ErrAggregateInFlight
	}
	outcome, err := p.deleteAggregateActor(ctx, tenantID, agentID, record)
	if err != nil {
		wrapped := fmt.Errorf("%w: %w", ErrProvisionFailed, err)
		metrics.IncAggregateReset("failed")
		audit.Log(p.logger(), "aggregate.reset", audit.ResultFailure,
			"tenant_id", tenantID, "agent_id", agentID, "aggregate_id", aggregateID,
			"actor_name", previousName, "error", audit.Error(wrapped))
		return domain.AggregateBinding{}, wrapped
	}
	updated, err := p.Store.ResetAggregateBinding(ctx, tenantID, agentID, aggregateID)
	if err != nil {
		wrapped := fmt.Errorf("%w: reset aggregate binding: %w", ErrProvisionFailed, err)
		metrics.IncAggregateReset("failed")
		audit.Log(p.logger(), "aggregate.reset", audit.ResultFailure,
			"tenant_id", tenantID, "agent_id", agentID, "aggregate_id", aggregateID,
			"actor_name", previousName, "error", audit.Error(wrapped))
		return domain.AggregateBinding{}, wrapped
	}
	view, err := p.Store.GetAggregateBindingView(ctx, tenantID, agentID, aggregateID)
	if err != nil {
		return domain.AggregateBinding{}, err
	}
	metrics.IncAggregateReset("success")
	audit.Log(p.logger(), "aggregate.reset", audit.ResultSuccess,
		"tenant_id", tenantID, "agent_id", agentID, "aggregate_id", aggregateID,
		"actor_name", updated.DesiredActorName, "previous_actor_name", previousName,
		"generation", updated.Generation, "outcome", outcome, "state", updated.State)
	return view, nil
}

type aggregateLeaseStore interface {
	ReadAggregateLease(context.Context, domain.AggregateLease) (int64, error)
	CheckAggregateLease(context.Context, domain.AggregateLease) error
}

type suspendBindingStore interface {
	aggregateLeaseStore
	GetBinding(context.Context, uuid.UUID) (domain.Binding, error)
	ClaimAggregateSuspending(context.Context, string, uuid.UUID, string, uuid.UUID, string, time.Duration, *time.Time) (bool, error)
	RestoreAggregateSuspending(context.Context, domain.AggregateLease) (bool, error)
	CommitAggregateSuspending(context.Context, domain.AggregateLease) (int64, error)
}

// suspendSnapshotStore is the optional snapshot persistence used while an
// aggregate is in the suspending fence. It is separate from
// suspendBindingStore so existing lifecycle fakes remain valid.
type suspendSnapshotStore interface {
	ListAdmittedRequestsForBinding(context.Context, uuid.UUID) ([]domain.Request, error)
	ReplaceRequestToolSnapshot(context.Context, uuid.UUID, string, string, []actor.ToolCallRecord, bool) (bool, error)
	MarkRequestToolSnapshotStale(context.Context, uuid.UUID) (bool, error)
}

// suspendSnapshotSource is the awake Actor client used for suspend
// snapshots. Ready validates the pinned identity and harness before any
// history is read.
type suspendSnapshotSource interface {
	Ready(context.Context) error
	ToolCalls(context.Context, int64, int, string) (actor.ToolCallPage, error)
}

type suspendWorkerRecorder interface {
	SetSuspendWorker(context.Context, domain.AggregateLease, uuid.UUID, string, string) error
}

var errSuspendClaimMiss = errors.New("aggregate suspend fence missed")

// suspendActiveBinding performs the shared actor-side half of suspension:
// validate the pinned binding, atomically claim active -> suspending with the
// R2 idle predicate (fence), call prepare-sleep and external suspend, then
// commit suspending -> suspended. Any failure before the external suspend
// succeeds restores active and refreshes last_activity_at so the aggregate is
// not retried until another idle window passes. It is used by both the
// automatic idle maintainer and the manual admin API; callers record
// audit/metrics exactly once.
func (p *Provisioner) suspendActiveBinding(
	ctx context.Context,
	bindings suspendBindingStore,
	resolver BindingResolver,
	record domain.AggregateBindingRecord,
	expected *domain.Binding,
	seen *time.Time,
	owner string,
	lease, prepareTimeout, operationTimeout time.Duration,
) (domain.Binding, int64, error) {
	if record.ActiveBindingID == nil {
		return domain.Binding{}, 0, errors.New("aggregate binding has no active binding")
	}
	binding, err := bindings.GetBinding(ctx, *record.ActiveBindingID)
	if err != nil {
		return domain.Binding{}, 0, fmt.Errorf("load aggregate binding: %w", err)
	}
	if binding.ID != *record.ActiveBindingID || binding.TenantID != record.TenantID ||
		binding.AgentID != record.AgentID || binding.AggregateID != record.AggregateID ||
		(record.DesiredActorName != "" && binding.ActorName != record.DesiredActorName) {
		return binding, 0, errors.New("aggregate binding does not match aggregate mapping")
	}
	if expected != nil && (binding.ClusterID != expected.ClusterID || binding.Atespace != expected.Atespace) {
		return binding, 0, errors.New("aggregate binding does not match agent binding")
	}
	if resolver == nil {
		return binding, 0, errors.New("actor resolver is not configured")
	}
	if owner == "" {
		owner = p.owner()
	}
	if lease <= 0 {
		lease = p.lease()
	}
	claimed, err := bindings.ClaimAggregateSuspending(ctx, record.TenantID, record.AgentID, record.AggregateID,
		binding.ID, owner, lease, seen)
	if err != nil {
		return binding, 0, fmt.Errorf("claim aggregate suspend: %w", err)
	}
	if !claimed {
		return binding, 0, errSuspendClaimMiss
	}
	l := domain.AggregateLease{TenantID: record.TenantID, AgentID: record.AgentID, AggregateID: record.AggregateID,
		BindingID: &binding.ID, State: "suspending", Owner: owner}
	l.Epoch, err = bindings.ReadAggregateLease(ctx, l)
	if err != nil {
		return binding, 0, err
	}
	clearWorker := func(context.Context) {}
	restore := func() {
		restoreCtx := ctx
		cancel := func() {}
		if restoreCtx.Err() != nil {
			restoreCtx, cancel = context.WithTimeout(context.Background(), 5*time.Second)
		}
		defer cancel()
		clearWorker(restoreCtx)
		if _, err := bindings.RestoreAggregateSuspending(restoreCtx, l); err != nil {
			p.logger().Warn("restore aggregate active after suspend failure",
				"tenant_id", record.TenantID, "agent_id", record.AgentID,
				"aggregate_id", record.AggregateID, "binding_id", binding.ID, "error", err)
		}
	}
	recorder, recordsWorker := bindings.(suspendWorkerRecorder)
	if recordsWorker {
		clearWorker = func(clearCtx context.Context) {
			if err := recorder.SetSuspendWorker(clearCtx, l, binding.ID, "", ""); err != nil {
				p.logger().Warn("clear suspend worker", "binding_id", binding.ID, "error", err)
			}
		}
		if err := recorder.SetSuspendWorker(ctx, l, binding.ID, "", ""); err != nil {
			restore()
			return binding, 0, fmt.Errorf("clear suspend worker: %w", err)
		}
	}
	client, err := resolver.ClientForBinding(ctx, binding)
	if err != nil {
		restore()
		return binding, 0, fmt.Errorf("resolve actor route: %w", err)
	}
	if prepareTimeout <= 0 {
		prepareTimeout = p.prepareTimeout()
	}
	// The aggregate is in the suspending fence and the Actor is still awake.
	// Capture snapshots before prepare-sleep; a failed capture is recorded as
	// stale and never blocks suspension (request-harvest.md §3.1).
	if snapshots, ok := bindings.(suspendSnapshotStore); ok {
		snapshotCtx, cancelSnapshots := context.WithTimeout(ctx, prepareTimeout)
		p.captureSuspendSnapshots(store.WithSuspendSnapshotLease(snapshotCtx, l), snapshots, binding.ID, client, func(ctx context.Context) error {
			return bindings.CheckAggregateLease(ctx, l)
		})
		cancelSnapshots()
	}
	if p.DrainToolAudit != nil {
		drain, done := context.WithTimeout(actor.WithLeaseCheck(ctx, func(ctx context.Context) error {
			return bindings.CheckAggregateLease(ctx, l)
		}), prepareTimeout)
		p.DrainToolAudit(drain, binding.ID)
		done()
	}
	prepareCtx, cancel := context.WithTimeout(ctx, prepareTimeout)
	if err := bindings.CheckAggregateLease(prepareCtx, l); err != nil {
		cancel()
		return binding, 0, err
	}
	prepareErr := client.PrepareSleep(prepareCtx)
	cancel()
	if prepareErr != nil {
		restore()
		if errors.Is(prepareErr, actor.ErrActorBusy) {
			return binding, 0, fmt.Errorf("%w: %v", actor.ErrActorBusy, prepareErr)
		}
		return binding, 0, fmt.Errorf("prepare actor for sleep: %w", prepareErr)
	}
	profile, ok := p.Profiles[binding.ClusterID]
	if !ok {
		restore()
		return binding, 0, errors.New("actor cluster profile is not configured")
	}
	ateClient, err := p.ateFor(profile)
	if err != nil {
		restore()
		return binding, 0, err
	}
	if operationTimeout <= 0 {
		operationTimeout = p.operationTimeout()
	}
	opCtx, cancel := context.WithTimeout(ctx, operationTimeout)
	defer cancel()
	if err := bindings.CheckAggregateLease(opCtx, l); err != nil {
		return binding, 0, err
	}
	if recordsWorker {
		current, getErr := ateClient.GetActor(opCtx, binding.Atespace, binding.ActorName)
		if getErr != nil {
			restore()
			return binding, 0, fmt.Errorf("read actor worker before suspend: %w", getErr)
		}
		if current.UID != binding.ActorUID {
			restore()
			return binding, 0, fmt.Errorf("suspend actor uid mismatch: expected_uid=%q observed_uid=%q",
				binding.ActorUID, current.UID)
		}
		if current.WorkerName == "" {
			restore()
			return binding, 0, errors.New("suspend actor has no worker assignment")
		}
		if err := recorder.SetSuspendWorker(opCtx, l, binding.ID, current.UID, current.WorkerName); err != nil {
			restore()
			return binding, 0, fmt.Errorf("record suspend worker: %w", err)
		}
	}
	suspended, err := ateClient.SuspendActor(opCtx, binding.Atespace, binding.ActorName)
	if err != nil {
		restore()
		return binding, 0, fmt.Errorf("suspend actor: %w", err)
	}
	if suspended.UID != binding.ActorUID || suspended.State != "ACTOR_STATE_SUSPENDED" {
		restore()
		return binding, 0, fmt.Errorf("suspend actor returned unexpected identity or state: expected_uid=%q observed_uid=%q state=%q",
			binding.ActorUID, suspended.UID, suspended.State)
	}
	rows, err := bindings.CommitAggregateSuspending(ctx, l)
	if err != nil {
		return binding, 0, fmt.Errorf("mark aggregate binding suspended: %w", err)
	}
	return binding, rows, nil
}

// captureSuspendSnapshots reads tool history for every admitted request on
// the binding while the Actor is awake. It runs only after the aggregate has
// entered the suspending fence. A failed capture is recorded as stale and
// never blocks suspension.
func (p *Provisioner) captureSuspendSnapshots(ctx context.Context, snapshots suspendSnapshotStore, bindingID uuid.UUID, client suspendSnapshotSource, check func(context.Context) error) {
	// Stale markers must outlive an expired capture, but sharing one bounded
	// context keeps a database outage from delaying suspension once per request.
	var staleCtx context.Context
	var cancelStale context.CancelFunc
	defer func() {
		if cancelStale != nil {
			cancelStale()
		}
	}()
	staleContext := func() context.Context {
		if staleCtx == nil {
			staleCtx, cancelStale = context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		}
		return staleCtx
	}
	if err := check(ctx); err != nil {
		return
	}
	ctx = actor.WithLeaseCheck(ctx, check)
	if err := client.Ready(ctx); err != nil {
		if check(staleContext()) != nil {
			return
		}
		p.logger().Warn("suspend tool snapshot readiness check failed",
			"binding_id", bindingID, "error", err)
		p.markAllSuspendSnapshotsStale(staleContext(), snapshots, bindingID)
		return
	}
	requests, err := snapshots.ListAdmittedRequestsForBinding(ctx, bindingID)
	if err != nil {
		p.logger().Warn("list admitted requests for suspend tool snapshots",
			"binding_id", bindingID, "error", err)
		p.markAllSuspendSnapshotsStale(staleContext(), snapshots, bindingID)
		return
	}
	for _, request := range requests {
		if request.ActorSubmissionID == nil {
			continue
		}
		captured, err := toolsnapshot.Capture(ctx, client, *request.ActorSubmissionID,
			p.toolSnapshotMaxRecords(), p.toolSnapshotMaxBytes())
		if errors.Is(err, domain.ErrAggregateStateChanged) {
			return
		}
		if err != nil {
			p.logger().Warn("capture suspend tool snapshot",
				"request_id", request.ID, "binding_id", bindingID, "error", err)
			p.markSuspendSnapshotStale(staleContext(), snapshots, request.ID)
			metrics.IncToolSnapshot(domain.ToolSnapshotSuspend, "stale")
			continue
		}
		if _, err := snapshots.ReplaceRequestToolSnapshot(ctx, request.ID, domain.ToolSnapshotSuspend,
			domain.ToolSnapshotStateOK, captured.Records, captured.Truncated); err != nil {
			p.logger().Warn("store suspend tool snapshot",
				"request_id", request.ID, "binding_id", bindingID, "error", err)
			// A failed replacement can leave an older suspend row behind.
			// Mark it stale so that history is not served as current.
			p.markSuspendSnapshotStale(staleContext(), snapshots, request.ID)
			metrics.IncToolSnapshot(domain.ToolSnapshotSuspend, "failed")
			continue
		}
		result := "ok"
		if captured.Truncated {
			result = "truncated"
		}
		metrics.IncToolSnapshot(domain.ToolSnapshotSuspend, result)
	}
}

func (p *Provisioner) markAllSuspendSnapshotsStale(ctx context.Context, snapshots suspendSnapshotStore, bindingID uuid.UUID) {
	requests, err := snapshots.ListAdmittedRequestsForBinding(ctx, bindingID)
	if err != nil {
		p.logger().Warn("list admitted requests for stale suspend tool snapshots",
			"binding_id", bindingID, "error", err)
		return
	}
	for _, request := range requests {
		if request.ActorSubmissionID == nil {
			continue
		}
		p.markSuspendSnapshotStale(ctx, snapshots, request.ID)
		metrics.IncToolSnapshot(domain.ToolSnapshotSuspend, "stale")
	}
}

// markSuspendSnapshotStale persists the marker with the shared bounded stale
// context so later reads answer 503 instead of serving an older snapshot.
func (p *Provisioner) markSuspendSnapshotStale(ctx context.Context, snapshots suspendSnapshotStore, requestID uuid.UUID) {
	if _, err := snapshots.MarkRequestToolSnapshotStale(ctx, requestID); err != nil {
		p.logger().Warn("mark stale suspend tool snapshot",
			"request_id", requestID, "error", err)
	}
}

func (p *Provisioner) toolSnapshotMaxRecords() int {
	if p.ToolSnapshotMaxRecords > 0 {
		return p.ToolSnapshotMaxRecords
	}
	return toolsnapshot.DefaultMaxRecords
}

func (p *Provisioner) toolSnapshotMaxBytes() int64 {
	if p.ToolSnapshotMaxBytes > 0 {
		return p.ToolSnapshotMaxBytes
	}
	return toolsnapshot.DefaultMaxBytes
}

func (p *Provisioner) recordAdminSuspend(record domain.AggregateBindingRecord, bindingID *uuid.UUID, outcome, result string, err error, extra ...any) {
	metrics.IncAggregateSuspend(outcome)
	attrs := []any{
		"tenant_id", record.TenantID, "agent_id", record.AgentID,
		"aggregate_id", record.AggregateID, "actor_name", record.DesiredActorName,
	}
	if bindingID != nil {
		attrs = append(attrs, "binding_id", *bindingID)
	}
	if err != nil {
		attrs = append(attrs, "error", audit.Error(err))
	}
	attrs = append(attrs, extra...)
	audit.Log(p.logger(), "aggregate.suspend", result, attrs...)
}

// SuspendAggregate manually suspends an active dedicated aggregate. It is
// idempotent for already-suspended aggregates (no RPC), rejects non-active
// aggregates and in-flight requests with recognizable conflict errors, and
// shares the actor-side logic and metrics with the automatic idle maintainer.
func (p *Provisioner) SuspendAggregate(ctx context.Context, tenantID string, agentID uuid.UUID, aggregateID string) error {
	if aggregateID == "" {
		aggregateID = "default"
	}
	record, err := p.Store.GetAggregateBinding(ctx, tenantID, agentID, aggregateID)
	if err != nil {
		return err
	}
	bindingID := record.ActiveBindingID
	if record.State == "suspended" {
		p.recordAdminSuspend(record, bindingID, "success", audit.ResultSuccess, nil, "idempotent", true)
		return nil
	}
	if record.State != "active" {
		p.recordAdminSuspend(record, bindingID, "failed", audit.ResultFailure, domain.ErrAggregateNotActive)
		return domain.ErrAggregateNotActive
	}
	inFlight, err := p.Store.AggregateHasInFlight(ctx, tenantID, agentID, aggregateID)
	if err != nil {
		wrapped := fmt.Errorf("check aggregate in-flight requests: %w", err)
		p.recordAdminSuspend(record, bindingID, "failed", audit.ResultFailure, wrapped)
		return wrapped
	}
	if inFlight {
		p.recordAdminSuspend(record, bindingID, "failed", audit.ResultFailure, domain.ErrAggregateInFlight)
		return domain.ErrAggregateInFlight
	}
	agentBinding, err := p.Store.GetAgentBinding(ctx, tenantID, agentID)
	if err != nil {
		wrapped := fmt.Errorf("load agent binding: %w", err)
		p.recordAdminSuspend(record, bindingID, "failed", audit.ResultFailure, wrapped)
		return wrapped
	}
	binding, rows, err := p.suspendActiveBinding(ctx, p.Store, p.Resolver, record, &agentBinding,
		record.LastActivityAt, p.owner(), p.lease(), p.prepareTimeout(), p.operationTimeout())
	if err != nil {
		if errors.Is(err, errSuspendClaimMiss) {
			p.recordAdminSuspend(record, bindingID, "failed", audit.ResultFailure, domain.ErrAggregateStateChanged)
			return domain.ErrAggregateStateChanged
		}
		outcome := "failed"
		if errors.Is(err, actor.ErrActorBusy) {
			outcome = "busy"
		}
		recordBindingID := bindingID
		if binding.ID != uuid.Nil {
			recordBindingID = &binding.ID
		}
		p.recordAdminSuspend(record, recordBindingID, outcome, audit.ResultFailure, err)
		return err
	}
	if rows == 0 {
		p.recordAdminSuspend(record, &binding.ID, "failed", audit.ResultFailure, domain.ErrAggregateStateChanged)
		return domain.ErrAggregateStateChanged
	}
	p.recordAdminSuspend(record, &binding.ID, "success", audit.ResultSuccess, nil, "outcome", "success")
	p.logger().Info("dedicated actor suspended",
		"tenant_id", tenantID, "agent_id", agentID, "aggregate_id", aggregateID,
		"actor_name", binding.ActorName, "actor_uid", binding.ActorUID, "binding_id", binding.ID)
	return nil
}

func (p *Provisioner) logCapacity(logger *slog.Logger, tenantID string, agentID uuid.UUID, aggregateID, actorName string, err error) {
	if errors.Is(err, ateapi.ErrCapacity) {
		audit.Log(p.logger(), "aggregate.capacity_exhausted", audit.ResultFailure,
			"tenant_id", tenantID, "agent_id", agentID, "aggregate_id", aggregateID,
			"actor_name", actorName, "reason", "capacity_exhausted", "error", audit.Error(err))
		logger.Error("dedicated actor capacity exhausted",
			"tenant_id", tenantID, "agent_id", agentID, "aggregate_id", aggregateID,
			"actor_name", actorName, "reason", "capacity_exhausted", "error", err)
	}
}

func (p *Provisioner) markFailed(l domain.AggregateLease, cause error) {
	message := cause.Error()
	if len([]rune(message)) > 1000 {
		message = string([]rune(message)[:1000])
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := p.Store.FailAggregateBinding(ctx, l, message, p.retryBase(), p.retryMax()); err != nil {
		p.logger().Warn("mark aggregate binding failed",
			"tenant_id", l.TenantID, "agent_id", l.AgentID, "aggregate_id", l.AggregateID, "error", err)
	}
}

func (p *Provisioner) markResumeFailed(tenantID string, agentID uuid.UUID, aggregateID, owner string, bindingID uuid.UUID, epoch int64, cause error) {
	message := cause.Error()
	if len([]rune(message)) > 1000 {
		message = string([]rune(message)[:1000])
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := p.Store.FailAggregateResume(ctx, tenantID, agentID, aggregateID, owner, bindingID, epoch, message); err != nil {
		p.logger().Warn("mark aggregate resume failed",
			"tenant_id", tenantID, "agent_id", agentID, "aggregate_id", aggregateID, "error", err)
	}
}
