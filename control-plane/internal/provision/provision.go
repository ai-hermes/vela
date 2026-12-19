package provision

import (
	"context"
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
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

var (
	ErrProvisionTimeout = errors.New("dedicated actor provisioning timed out")
	ErrProvisionFailed  = errors.New("dedicated actor provisioning failed")
)

var label = regexp.MustCompile(`^[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?$`)

type AteAPI interface {
	CreateActor(ctx context.Context, atespace, name, templateName string) (ateapi.Actor, error)
	CreateActorEgressPolicy(ctx context.Context, atespace, actorName string, rules []actor.EgressRule) error
	ResumeActor(ctx context.Context, atespace, name string) (ateapi.Actor, bool, error)
}

type Prober interface {
	Probe(context.Context, domain.Registration) (domain.Binding, error)
}

type Store interface {
	GetAgentBinding(context.Context, string, uuid.UUID) (domain.Binding, error)
	ClaimAggregateBinding(context.Context, string, uuid.UUID, string, string, string, time.Duration) (domain.AggregateClaim, error)
	GetAggregateBinding(context.Context, string, uuid.UUID, string) (domain.AggregateBindingRecord, error)
	CommitAggregateBinding(context.Context, domain.Binding, string) (uuid.UUID, error)
	FailAggregateBinding(context.Context, string, uuid.UUID, string, string, string) error
}

type Provisioner struct {
	Store    Store
	Ate      AteAPI
	Prober   Prober
	Profiles map[string]actor.Profile
	Logger   *slog.Logger
	Lease    time.Duration
	WaitPoll time.Duration
	Now      func() time.Time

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

// EnsureAggregateBinding lazily provisions one dedicated actor per
// (tenant, agent, aggregate). The database row is the concurrency and lease
// control point; RPCs run outside transactions.
func (p *Provisioner) EnsureAggregateBinding(ctx context.Context, tenantID string, agentID uuid.UUID, aggregateID string) (uuid.UUID, error) {
	if aggregateID == "" {
		aggregateID = "default"
	}
	if p.Store == nil || p.Prober == nil {
		return uuid.Nil, fmt.Errorf("%w: provisioner is not configured", ErrProvisionFailed)
	}
	agentBinding, err := p.Store.GetAgentBinding(ctx, tenantID, agentID)
	if err != nil {
		return uuid.Nil, fmt.Errorf("load agent binding: %w", err)
	}
	profile, ok := p.Profiles[agentBinding.ClusterID]
	if !ok {
		return uuid.Nil, fmt.Errorf("%w: cluster profile %q is not configured", ErrProvisionFailed, agentBinding.ClusterID)
	}
	if !label.MatchString(agentBinding.Atespace) {
		return uuid.Nil, fmt.Errorf("%w: invalid atespace %q", ErrProvisionFailed, agentBinding.Atespace)
	}
	if profile.ActorTemplate == "" {
		return uuid.Nil, fmt.Errorf("%w: cluster profile %q has no actorTemplate", ErrProvisionFailed, agentBinding.ClusterID)
	}
	if len(profile.EgressRules) == 0 {
		return uuid.Nil, fmt.Errorf("%w: cluster profile %q has no egressRules", ErrProvisionFailed, agentBinding.ClusterID)
	}
	if len(profile.Atespaces) > 0 && !slices.Contains(profile.Atespaces, agentBinding.Atespace) {
		return uuid.Nil, fmt.Errorf("%w: atespace %q is not allowed by cluster profile %q", ErrProvisionFailed, agentBinding.Atespace, agentBinding.ClusterID)
	}
	ateClient, err := p.ateFor(profile)
	if err != nil {
		return uuid.Nil, fmt.Errorf("%w: %v", ErrProvisionFailed, err)
	}
	actorName := domain.DedicatedActorName(agentBinding.ClusterID, agentBinding.Atespace, tenantID, agentID, aggregateID)
	if !label.MatchString(actorName) {
		return uuid.Nil, fmt.Errorf("%w: derived actor name %q is not a DNS-1123 label", ErrProvisionFailed, actorName)
	}
	owner := p.owner()
	lease := p.Lease
	if lease <= 0 {
		lease = 90 * time.Second
	}
	poll := p.WaitPoll
	if poll <= 0 {
		poll = 250 * time.Millisecond
	}
	claim, err := p.Store.ClaimAggregateBinding(ctx, tenantID, agentID, aggregateID, actorName, owner, lease)
	if err != nil {
		return uuid.Nil, fmt.Errorf("claim aggregate binding: %w", err)
	}
	switch claim.Outcome {
	case domain.AggregateClaimReuse:
		return claim.BindingID, nil
	case domain.AggregateClaimWait:
		bindingID, claimed, err := p.waitForClaim(ctx, tenantID, agentID, aggregateID, actorName, owner, lease, poll)
		if err != nil {
			return uuid.Nil, err
		}
		if !claimed {
			return bindingID, nil
		}
	case domain.AggregateClaimClaimed:
	default:
		return uuid.Nil, fmt.Errorf("%w: unknown claim outcome %q", ErrProvisionFailed, claim.Outcome)
	}
	logger := p.logger().With(
		"tenant_id", tenantID, "agent_id", agentID, "aggregate_id", aggregateID,
		"actor_name", actorName,
	)
	logger.Info("provisioning dedicated actor")
	bindingID, actorUID, err := p.provisionAndCommit(ctx, ateClient, profile, agentBinding, tenantID, agentID, aggregateID, actorName, owner)
	if err != nil {
		// Phase 1 deliberately does not call DeleteActor as compensation:
		// actor names are deterministic and CreateActor is idempotent via
		// GetActor, so a retry reuses a partially created actor instead of
		// leaving a growing set of orphans.
		p.markFailed(tenantID, agentID, aggregateID, owner, err)
		logger.Warn("dedicated actor provisioning failed", "error", err)
		return uuid.Nil, fmt.Errorf("%w: %v", ErrProvisionFailed, err)
	}
	logger.Info("dedicated actor provisioned", "actor_uid", actorUID, "binding_id", bindingID)
	return bindingID, nil
}

func (p *Provisioner) waitForClaim(ctx context.Context, tenantID string, agentID uuid.UUID, aggregateID, desiredActorName, owner string, lease, poll time.Duration) (uuid.UUID, bool, error) {
	for {
		record, err := p.Store.GetAggregateBinding(ctx, tenantID, agentID, aggregateID)
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return uuid.Nil, false, fmt.Errorf("%w: aggregate binding disappeared while waiting", ErrProvisionFailed)
			}
			return uuid.Nil, false, fmt.Errorf("read aggregate binding: %w", err)
		}
		switch record.State {
		case "active", "suspended":
			if record.ActiveBindingID != nil {
				return *record.ActiveBindingID, false, nil
			}
			return uuid.Nil, false, fmt.Errorf("%w: aggregate binding state %s has no active binding", ErrProvisionFailed, record.State)
		case "failed", "retired", "deleting":
			detail := ""
			if record.LastError != nil {
				detail = *record.LastError
			}
			return uuid.Nil, false, fmt.Errorf("%w: aggregate binding state %s: %s", ErrProvisionFailed, record.State, detail)
		case "provisioning":
			expired := record.LeaseExpiresAt == nil || !record.LeaseExpiresAt.After(p.now())
			if expired || record.LeaseOwner == nil || *record.LeaseOwner == "" {
				claim, err := p.Store.ClaimAggregateBinding(ctx, tenantID, agentID, aggregateID, desiredActorName, owner, lease)
				if err != nil {
					return uuid.Nil, false, fmt.Errorf("reclaim aggregate binding: %w", err)
				}
				switch claim.Outcome {
				case domain.AggregateClaimReuse:
					return claim.BindingID, false, nil
				case domain.AggregateClaimClaimed:
					return uuid.Nil, true, nil
				case domain.AggregateClaimWait:
				default:
					return uuid.Nil, false, fmt.Errorf("%w: unknown claim outcome %q", ErrProvisionFailed, claim.Outcome)
				}
			}
		default:
			return uuid.Nil, false, fmt.Errorf("%w: aggregate binding has unknown state %q", ErrProvisionFailed, record.State)
		}
		timer := time.NewTimer(poll)
		select {
		case <-ctx.Done():
			timer.Stop()
			if errors.Is(ctx.Err(), context.DeadlineExceeded) {
				return uuid.Nil, false, fmt.Errorf("%w: %v", ErrProvisionTimeout, ctx.Err())
			}
			return uuid.Nil, false, ctx.Err()
		case <-timer.C:
		}
	}
}

func (p *Provisioner) provisionAndCommit(ctx context.Context, ateClient AteAPI, profile actor.Profile, agentBinding domain.Binding, tenantID string, agentID uuid.UUID, aggregateID, actorName, owner string) (uuid.UUID, string, error) {
	created, err := ateClient.CreateActor(ctx, agentBinding.Atespace, actorName, profile.ActorTemplate)
	if err != nil {
		return uuid.Nil, "", fmt.Errorf("create actor: %w", err)
	}
	if created.UID == "" {
		return uuid.Nil, "", errors.New("create actor returned empty uid")
	}
	expectedUID := created.UID
	if err := ateClient.CreateActorEgressPolicy(ctx, agentBinding.Atespace, actorName, profile.EgressRules); err != nil {
		return uuid.Nil, "", fmt.Errorf("create actor egress policy: %w", err)
	}
	resumed, _, err := ateClient.ResumeActor(ctx, agentBinding.Atespace, actorName)
	if err != nil {
		return uuid.Nil, "", fmt.Errorf("resume actor: %w", err)
	}
	if resumed.UID != expectedUID {
		return uuid.Nil, "", fmt.Errorf("resume actor uid %q does not match create uid %q", resumed.UID, expectedUID)
	}
	probed, err := p.Prober.Probe(ctx, domain.Registration{
		ClusterID: agentBinding.ClusterID, Atespace: agentBinding.Atespace,
		ActorName: actorName, CredentialRef: agentBinding.CredentialRef,
	})
	if err != nil {
		return uuid.Nil, "", fmt.Errorf("probe actor: %w", err)
	}
	if probed.ActorUID != expectedUID {
		return uuid.Nil, "", fmt.Errorf("probed actor uid %q does not match expected %q", probed.ActorUID, expectedUID)
	}
	if probed.HarnessID == "" {
		return uuid.Nil, "", errors.New("probed actor returned empty harness id")
	}
	binding := domain.Binding{
		ID: uuid.New(), TenantID: tenantID, AgentID: agentID,
		AggregateID: &aggregateID, ClusterID: agentBinding.ClusterID,
		Atespace: agentBinding.Atespace, ActorName: actorName,
		ActorUID: probed.ActorUID, HarnessID: probed.HarnessID,
		CredentialRef: agentBinding.CredentialRef,
	}
	bindingID, err := p.Store.CommitAggregateBinding(ctx, binding, owner)
	if err != nil {
		return uuid.Nil, "", fmt.Errorf("commit aggregate binding: %w", err)
	}
	return bindingID, expectedUID, nil
}

func (p *Provisioner) markFailed(tenantID string, agentID uuid.UUID, aggregateID, owner string, cause error) {
	message := cause.Error()
	if len([]rune(message)) > 1000 {
		message = string([]rune(message)[:1000])
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := p.Store.FailAggregateBinding(ctx, tenantID, agentID, aggregateID, owner, message); err != nil {
		p.logger().Warn("mark aggregate binding failed",
			"tenant_id", tenantID, "agent_id", agentID, "aggregate_id", aggregateID, "error", err)
	}
}
