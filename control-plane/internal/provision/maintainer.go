package provision

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/actor"
	"github.com/ai-hermes/vela/control-plane/internal/ateapi"
	"github.com/ai-hermes/vela/control-plane/internal/audit"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/ai-hermes/vela/control-plane/internal/metrics"
	"github.com/google/uuid"
)

type BindingResolver interface {
	ClientForBinding(context.Context, domain.Binding) (*actor.Client, error)
}

type MaintainerStore interface {
	ReclaimExpiredProvisioning(context.Context, time.Duration, time.Duration) (int, error)
	ListRetryableFailed(context.Context, time.Time, int, int) ([]domain.AggregateBindingRecord, error)
	ListIdleActive(context.Context, time.Time, int) ([]domain.AggregateBindingRecord, error)
	ListEgressCandidates(context.Context, int) ([]domain.AggregateBindingRecord, error)
	GetBinding(context.Context, uuid.UUID) (domain.Binding, error)
	SuspendAggregateBinding(context.Context, string, uuid.UUID, string, uuid.UUID) (int64, error)
	UpdateAggregateEgressHash(context.Context, string, uuid.UUID, string, uuid.UUID, string) (int64, error)
}

// Maintainer runs the phase 2 background lifecycle tasks: provisioning lease
// reclaim, failed provisioning retry with backoff, idle suspension, and egress
// template drift reconciliation. It is driven by the Reconciler.
type Maintainer struct {
	Store       MaintainerStore
	Provisioner *Provisioner
	Resolver    BindingResolver
	Logger      *slog.Logger

	IdleSuspendAfter time.Duration
	RetryMaxAttempts int
	PrepareTimeout   time.Duration
	OperationTimeout time.Duration
	ProvisionTimeout time.Duration
	Now              func() time.Time
}

func (m *Maintainer) logger() *slog.Logger {
	if m.Logger != nil {
		return m.Logger
	}
	if m.Provisioner != nil {
		return m.Provisioner.logger()
	}
	return slog.Default()
}

func (m *Maintainer) now() time.Time {
	if m.Now != nil {
		return m.Now()
	}
	if m.Provisioner != nil {
		return m.Provisioner.now()
	}
	return time.Now()
}

func (m *Maintainer) retryBase() time.Duration {
	if m.Provisioner != nil {
		return m.Provisioner.retryBase()
	}
	return 30 * time.Second
}

func (m *Maintainer) retryMax() time.Duration {
	if m.Provisioner != nil {
		return m.Provisioner.retryMax()
	}
	return 10 * time.Minute
}

func (m *Maintainer) prepareTimeout() time.Duration {
	if m.PrepareTimeout > 0 {
		return m.PrepareTimeout
	}
	return 5 * time.Second
}

func (m *Maintainer) operationTimeout() time.Duration {
	if m.OperationTimeout > 0 {
		return m.OperationTimeout
	}
	return 30 * time.Second
}

func (m *Maintainer) provisionTimeout() time.Duration {
	if m.ProvisionTimeout > 0 {
		return m.ProvisionTimeout
	}
	if m.Provisioner != nil && m.Provisioner.Lease > 0 {
		return 60 * time.Second
	}
	return 60 * time.Second
}

func (m *Maintainer) ReclaimExpiredProvisioning(ctx context.Context) (int, error) {
	count, err := m.Store.ReclaimExpiredProvisioning(ctx, m.retryBase(), m.retryMax())
	if err != nil {
		return 0, fmt.Errorf("reclaim expired provisioning: %w", err)
	}
	if count > 0 {
		metrics.AddProvisioningReclaimed(count)
		audit.Log(m.logger(), "provisioning.reclaim", audit.ResultSuccess,
			"count", count, "reason", "provisioning_lease_expired")
		m.logger().Warn("reclaimed expired provisioning leases", "count", count, "reason", "provisioning_lease_expired")
	}
	return count, nil
}

func (m *Maintainer) RetryFailed(ctx context.Context, limit int) (int, error) {
	if m.Provisioner == nil {
		return 0, errors.New("provisioner is not configured")
	}
	if m.RetryMaxAttempts <= 0 {
		return 0, nil
	}
	records, err := m.Store.ListRetryableFailed(ctx, m.now(), m.RetryMaxAttempts, limit)
	if err != nil {
		return 0, fmt.Errorf("list retryable failed aggregates: %w", err)
	}
	retried := 0
	for _, record := range records {
		logger := m.logger().With(
			"tenant_id", record.TenantID, "agent_id", record.AgentID,
			"aggregate_id", record.AggregateID, "actor_name", record.DesiredActorName,
			"retry_count", record.RetryCount,
		)
		attemptCtx, cancel := context.WithTimeout(ctx, m.provisionTimeout())
		_, retryErr := m.Provisioner.EnsureAggregateBinding(attemptCtx, record.TenantID, record.AgentID, record.AggregateID)
		cancel()
		if retryErr != nil {
			metrics.IncFailedRetry("failed")
			audit.Log(m.logger(), "aggregate.retry", audit.ResultFailure,
				"tenant_id", record.TenantID, "agent_id", record.AgentID, "aggregate_id", record.AggregateID,
				"actor_name", record.DesiredActorName, "retry_count", record.RetryCount,
				"error", audit.Error(retryErr))
			logger.Warn("automatic dedicated actor retry failed", "error", retryErr)
			continue
		}
		retried++
		metrics.IncFailedRetry("success")
		audit.Log(m.logger(), "aggregate.retry", audit.ResultSuccess,
			"tenant_id", record.TenantID, "agent_id", record.AgentID, "aggregate_id", record.AggregateID,
			"actor_name", record.DesiredActorName, "retry_count", record.RetryCount)
		logger.Info("automatic dedicated actor retry succeeded")
	}
	return retried, nil
}

func (m *Maintainer) SuspendIdle(ctx context.Context, limit int) (int, error) {
	if m.IdleSuspendAfter <= 0 {
		return 0, nil
	}
	if m.Provisioner == nil || m.Resolver == nil {
		return 0, errors.New("suspend maintainer is not configured")
	}
	cutoff := m.now().Add(-m.IdleSuspendAfter)
	records, err := m.Store.ListIdleActive(ctx, cutoff, limit)
	if err != nil {
		return 0, fmt.Errorf("list idle active aggregates: %w", err)
	}
	suspendedCount := 0
	for _, record := range records {
		if record.ActiveBindingID == nil {
			continue
		}
		logger := m.logger().With(
			"tenant_id", record.TenantID, "agent_id", record.AgentID,
			"aggregate_id", record.AggregateID, "actor_name", record.DesiredActorName,
		)
		binding, err := m.Store.GetBinding(ctx, *record.ActiveBindingID)
		if err != nil {
			m.recordSuspend(record, record.ActiveBindingID, "failed", err)
			logger.Warn("load idle aggregate binding", "error", err)
			continue
		}
		if binding.TenantID != record.TenantID || binding.AgentID != record.AgentID ||
			binding.AggregateID != record.AggregateID || binding.ActorName != record.DesiredActorName {
			m.recordSuspend(record, &binding.ID, "failed", errors.New("idle aggregate binding does not match mapping"))
			logger.Warn("idle aggregate binding does not match mapping", "binding_id", binding.ID)
			continue
		}
		client, err := m.Resolver.ClientForBinding(ctx, binding)
		if err != nil {
			m.recordSuspend(record, &binding.ID, "failed", err)
			logger.Warn("resolve idle actor route", "error", err)
			continue
		}
		prepareCtx, cancel := context.WithTimeout(ctx, m.prepareTimeout())
		prepareErr := client.PrepareSleep(prepareCtx)
		cancel()
		if errors.Is(prepareErr, actor.ErrActorBusy) {
			m.recordSuspend(record, &binding.ID, "busy", nil)
			logger.Debug("idle suspend skipped: actor busy", "reason", "actor_busy")
			continue
		}
		if prepareErr != nil {
			m.recordSuspend(record, &binding.ID, "failed", prepareErr)
			logger.Warn("prepare idle actor for sleep", "error", prepareErr)
			continue
		}
		profile, ok := m.Provisioner.Profiles[binding.ClusterID]
		if !ok {
			m.recordSuspend(record, &binding.ID, "failed", errors.New("idle actor cluster profile is not configured"))
			logger.Warn("idle actor cluster profile is not configured", "cluster_id", binding.ClusterID)
			continue
		}
		ateClient, err := m.Provisioner.ateFor(profile)
		if err != nil {
			m.recordSuspend(record, &binding.ID, "failed", err)
			logger.Warn("resolve ate-api client for idle actor", "error", err)
			continue
		}
		opCtx, cancel := context.WithTimeout(ctx, m.operationTimeout())
		suspended, err := ateClient.SuspendActor(opCtx, binding.Atespace, binding.ActorName)
		cancel()
		if err != nil {
			m.recordSuspend(record, &binding.ID, "failed", err)
			if errors.Is(err, ateapi.ErrNotFound) {
				logger.Warn("idle actor is missing; skipping suspend", "error", err)
			} else {
				logger.Warn("suspend idle actor", "error", err)
			}
			continue
		}
		if suspended.UID != binding.ActorUID || suspended.State != "ACTOR_STATE_SUSPENDED" {
			m.recordSuspend(record, &binding.ID, "failed", errors.New("suspend actor returned unexpected identity or state"))
			logger.Warn("suspend idle actor returned unexpected identity or state",
				"expected_uid", binding.ActorUID, "observed_uid", suspended.UID, "state", suspended.State)
			continue
		}
		rows, err := m.Store.SuspendAggregateBinding(ctx, record.TenantID, record.AgentID, record.AggregateID, binding.ID)
		if err != nil {
			m.recordSuspend(record, &binding.ID, "failed", err)
			logger.Warn("mark aggregate binding suspended", "error", err)
			continue
		}
		if rows == 0 {
			m.recordSuspend(record, &binding.ID, "success", nil)
			logger.Info("idle suspend conditional update missed; actor is suspended and resume path will recover",
				"binding_id", binding.ID)
			continue
		}
		suspendedCount++
		m.recordSuspend(record, &binding.ID, "success", nil)
		logger.Info("dedicated actor suspended", "actor_uid", binding.ActorUID, "binding_id", binding.ID)
	}
	return suspendedCount, nil
}

func (m *Maintainer) recordSuspend(record domain.AggregateBindingRecord, bindingID *uuid.UUID, outcome string, err error) {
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
	audit.Log(m.logger(), "aggregate.suspend", outcome, attrs...)
}

func (m *Maintainer) ReconcileEgress(ctx context.Context, limit int) (int, error) {
	if m.Provisioner == nil {
		return 0, errors.New("provisioner is not configured")
	}
	records, err := m.Store.ListEgressCandidates(ctx, limit)
	if err != nil {
		return 0, fmt.Errorf("list egress candidates: %w", err)
	}
	updated := 0
	for _, record := range records {
		if record.ActiveBindingID == nil {
			continue
		}
		binding, err := m.Store.GetBinding(ctx, *record.ActiveBindingID)
		if err != nil {
			m.recordEgress(record, record.ActiveBindingID, "", "", "failed", err)
			m.logger().Warn("load egress aggregate binding",
				"tenant_id", record.TenantID, "agent_id", record.AgentID,
				"aggregate_id", record.AggregateID, "error", err)
			continue
		}
		logger := m.logger().With(
			"tenant_id", record.TenantID, "agent_id", record.AgentID,
			"aggregate_id", record.AggregateID, "actor_name", binding.ActorName,
			"binding_id", binding.ID,
		)
		profile, ok := m.Provisioner.Profiles[binding.ClusterID]
		if !ok {
			m.recordEgress(record, &binding.ID, binding.ActorName, "", "failed",
				errors.New("egress cluster profile is not configured"))
			logger.Warn("egress cluster profile is not configured", "cluster_id", binding.ClusterID)
			continue
		}
		desiredHash, err := EgressTemplateHash(profile.EgressRules)
		if err != nil {
			m.recordEgress(record, &binding.ID, binding.ActorName, "", "failed", err)
			logger.Warn("hash cluster egress template", "error", err)
			continue
		}
		if record.EgressTemplateHash != nil && *record.EgressTemplateHash == desiredHash {
			continue
		}
		ateClient, err := m.Provisioner.ateFor(profile)
		if err != nil {
			m.recordEgress(record, &binding.ID, binding.ActorName, desiredHash, "failed", err)
			logger.Warn("resolve ate-api client for egress drift", "error", err)
			continue
		}
		changed, err := m.reconcileEgressRecord(ctx, logger, record, binding, profile, ateClient, desiredHash)
		if err != nil {
			logger.Warn("reconcile aggregate egress policy", "error", err)
			continue
		}
		if changed {
			updated++
		}
	}
	return updated, nil
}

func (m *Maintainer) recordEgress(record domain.AggregateBindingRecord, bindingID *uuid.UUID, actorName, desiredHash, outcome string, err error) {
	metrics.IncAggregateEgressUpdate(outcome)
	if actorName == "" {
		actorName = record.DesiredActorName
	}
	attrs := []any{
		"tenant_id", record.TenantID, "agent_id", record.AgentID,
		"aggregate_id", record.AggregateID, "actor_name", actorName,
	}
	if bindingID != nil {
		attrs = append(attrs, "binding_id", *bindingID)
	}
	if desiredHash != "" {
		attrs = append(attrs, "egress_template_hash", desiredHash)
	}
	if err != nil {
		attrs = append(attrs, "error", audit.Error(err))
	}
	audit.Log(m.logger(), "aggregate.egress_update", outcome, attrs...)
}

func (m *Maintainer) reconcileEgressRecord(ctx context.Context, logger *slog.Logger, record domain.AggregateBindingRecord, binding domain.Binding, profile actor.Profile, ateClient AteAPI, desiredHash string) (bool, error) {
	if record.State == "suspended" {
		opCtx, cancel := context.WithTimeout(ctx, m.operationTimeout())
		err := ateClient.UpdateActorEgressPolicy(opCtx, binding.Atespace, binding.ActorName, profile.EgressRules)
		cancel()
		if err != nil {
			m.recordEgress(record, &binding.ID, binding.ActorName, desiredHash, "failed", err)
			if errors.Is(err, ateapi.ErrNotFound) {
				logger.Warn("egress actor is missing; skipping update", "error", err)
				return false, nil
			}
			return false, err
		}
		rows, err := m.Store.UpdateAggregateEgressHash(ctx, record.TenantID, record.AgentID, record.AggregateID, binding.ID, desiredHash)
		if err != nil {
			m.recordEgress(record, &binding.ID, binding.ActorName, desiredHash, "failed", err)
			return false, fmt.Errorf("update egress hash: %w", err)
		}
		if rows == 0 {
			logger.Info("egress hash conditional update missed", "state", record.State)
			return false, nil
		}
		m.recordEgress(record, &binding.ID, binding.ActorName, desiredHash, "success", nil)
		logger.Info("updated suspended actor egress policy", "egress_template_hash", desiredHash)
		return true, nil
	}
	if record.State != "active" {
		return false, nil
	}
	client, err := m.Resolver.ClientForBinding(ctx, binding)
	if err != nil {
		m.recordEgress(record, &binding.ID, binding.ActorName, desiredHash, "failed", err)
		return false, fmt.Errorf("resolve active actor route: %w", err)
	}
	prepareCtx, cancel := context.WithTimeout(ctx, m.prepareTimeout())
	prepareErr := client.PrepareSleep(prepareCtx)
	cancel()
	if errors.Is(prepareErr, actor.ErrActorBusy) {
		m.recordEgress(record, &binding.ID, binding.ActorName, desiredHash, "busy", nil)
		logger.Debug("egress update skipped: actor busy", "reason", "actor_busy")
		return false, nil
	}
	if prepareErr != nil {
		m.recordEgress(record, &binding.ID, binding.ActorName, desiredHash, "failed", prepareErr)
		return false, fmt.Errorf("prepare active actor for egress update: %w", prepareErr)
	}
	opCtx, cancel := context.WithTimeout(ctx, m.operationTimeout())
	defer cancel()
	suspended, err := ateClient.SuspendActor(opCtx, binding.Atespace, binding.ActorName)
	if err != nil {
		m.recordEgress(record, &binding.ID, binding.ActorName, desiredHash, "failed", err)
		if errors.Is(err, ateapi.ErrNotFound) {
			logger.Warn("egress actor is missing; skipping update", "error", err)
			return false, nil
		}
		return false, fmt.Errorf("suspend actor for egress update: %w", err)
	}
	if suspended.UID != binding.ActorUID || suspended.State != "ACTOR_STATE_SUSPENDED" {
		identityErr := fmt.Errorf("suspend actor returned unexpected identity or state: uid=%q state=%q", suspended.UID, suspended.State)
		m.recordEgress(record, &binding.ID, binding.ActorName, desiredHash, "failed", identityErr)
		return false, identityErr
	}
	updateErr := ateClient.UpdateActorEgressPolicy(opCtx, binding.Atespace, binding.ActorName, profile.EgressRules)
	resumed, _, resumeErr := ateClient.ResumeActor(opCtx, binding.Atespace, binding.ActorName)
	if resumeErr == nil && resumed.UID != binding.ActorUID {
		resumeErr = fmt.Errorf("resume actor uid %q does not match bound uid %q", resumed.UID, binding.ActorUID)
	}
	if resumeErr == nil {
		probed, probeErr := m.Provisioner.Prober.Probe(opCtx, registrationFor(binding))
		if probeErr != nil {
			resumeErr = fmt.Errorf("probe actor: %w", probeErr)
		} else if probed.ActorUID != binding.ActorUID || probed.HarnessID != binding.HarnessID {
			resumeErr = fmt.Errorf("probed actor identity uid=%q harness=%q does not match pinned binding",
				probed.ActorUID, probed.HarnessID)
		}
	}
	if updateErr != nil {
		m.recordEgress(record, &binding.ID, binding.ActorName, desiredHash, "failed", updateErr)
		if resumeErr != nil {
			logger.Warn("restore actor after failed egress update", "error", resumeErr)
		}
		return false, fmt.Errorf("update actor egress policy: %w", updateErr)
	}
	if resumeErr != nil {
		m.recordEgress(record, &binding.ID, binding.ActorName, desiredHash, "failed", resumeErr)
		return false, fmt.Errorf("resume actor after egress update: %w", resumeErr)
	}
	rows, err := m.Store.UpdateAggregateEgressHash(ctx, record.TenantID, record.AgentID, record.AggregateID, binding.ID, desiredHash)
	if err != nil {
		m.recordEgress(record, &binding.ID, binding.ActorName, desiredHash, "failed", err)
		return false, fmt.Errorf("update egress hash: %w", err)
	}
	if rows == 0 {
		logger.Info("egress hash conditional update missed", "state", record.State)
		return false, nil
	}
	m.recordEgress(record, &binding.ID, binding.ActorName, desiredHash, "success", nil)
	logger.Info("updated active actor egress policy", "egress_template_hash", desiredHash)
	return true, nil
}
