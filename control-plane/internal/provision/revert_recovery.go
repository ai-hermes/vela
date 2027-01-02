package provision

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/ai-hermes/vela/control-plane/internal/actor"
	"github.com/ai-hermes/vela/control-plane/internal/ateapi"
	"github.com/ai-hermes/vela/control-plane/internal/audit"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/ai-hermes/vela/control-plane/internal/store"
)

type revertCapableAte interface {
	RevertActor(context.Context, string, string, ateapi.RevertGuard) (ateapi.Actor, string, error)
}

func revertSupported(profile actor.Profile) bool {
	return profile.SubstrateVersion == "v1.1.0" || profile.SubstrateVersion == domain.ConfigImageVolumeVersion
}

func (p *Provisioner) verifiedSuspendWorker(ctx context.Context, s *store.Store, binding domain.Binding,
	check func(context.Context) error) (string, bool, error) {
	if err := check(ctx); err != nil {
		return "", false, err
	}
	record, err := s.SuspendWorker(ctx, binding.ID)
	if err != nil {
		return "", false, err
	}
	if record.Worker == "" || record.ActorUID != binding.ActorUID || record.LeaseOwner == "" {
		p.logger().Warn("guarded revert disabled: no verified suspension worker record",
			"binding_id", binding.ID, "actor_uid", binding.ActorUID,
			"record_actor_uid", record.ActorUID, "record_worker", record.Worker)
		return "", false, nil
	}
	return record.Worker, true, nil
}

func (p *Provisioner) guardedRevert(ctx context.Context, ateClient AteAPI, profile actor.Profile,
	binding domain.Binding, check func(context.Context) error) (string, bool, error) {
	s, ok := p.Store.(*store.Store)
	if !ok || !revertSupported(profile) {
		return "", false, nil
	}
	client, ok := ateClient.(revertCapableAte)
	if !ok {
		return "", false, nil
	}
	worker, verified, err := p.verifiedSuspendWorker(ctx, s, binding, check)
	if err != nil || !verified {
		return "", false, err
	}
	_, snapshotID, err := client.RevertActor(ctx, binding.Atespace, binding.ActorName, ateapi.RevertGuard{
		Supported: true, UID: binding.ActorUID, OriginalWorker: worker, CheckLease: check,
	})
	if errors.Is(err, ateapi.ErrActorPrecondition) {
		p.logger().Warn("guarded revert rejected; using normal failure recovery", "binding_id", binding.ID, "error", err)
		return "", false, nil
	}
	if err != nil {
		return "", false, fmt.Errorf("guarded revert: %w", err)
	}
	return snapshotID, true, nil
}

func (p *Provisioner) beginRollback(ctx context.Context, s *store.Store, binding domain.Binding,
	lease store.ConfigSwitchLease, snapshotID string) (int64, error) {
	epoch, err := s.BeginRollbackEpoch(ctx, lease, binding.ID)
	if err != nil {
		return 0, err
	}
	audit.Log(p.logger(), "aggregate.revert", audit.ResultSuccess,
		"tenant_id", binding.TenantID, "agent_id", binding.AgentID, "aggregate_id", binding.AggregateID,
		"binding_id", binding.ID, "actor_uid", binding.ActorUID, "snapshot_id", snapshotID, "revert_epoch", epoch)
	return epoch, nil
}

func (p *Provisioner) recoverAbnormalSuspendedResume(ctx context.Context, ateClient AteAPI, profile actor.Profile,
	binding domain.Binding, owner string, epoch int64, harnessAdapter string) (bool, error) {
	s, ok := p.Store.(*store.Store)
	if !ok || !revertSupported(profile) {
		return false, nil
	}
	if _, ok := ateClient.(revertCapableAte); !ok {
		return false, nil
	}
	checkResume := func(ctx context.Context) error {
		return p.Store.CheckAggregateResumeLease(ctx, binding.TenantID, binding.AgentID, binding.AggregateID, owner, binding.ID, epoch)
	}
	if _, verified, err := p.verifiedSuspendWorker(ctx, s, binding, checkResume); err != nil || !verified {
		return false, err
	}
	current, err := ateClient.GetActor(ctx, binding.Atespace, binding.ActorName)
	if err != nil || current.UID != binding.ActorUID || current.State != "ACTOR_STATE_CRASHED" {
		return false, nil
	}
	snapshotID, reverted, err := p.guardedRevert(ctx, ateClient, profile, binding, checkResume)
	if err != nil || !reverted {
		return false, err
	}
	lease, err := s.ClaimSuspendedRecovery(ctx, binding, owner, p.lease())
	if err != nil {
		return false, err
	}
	revertEpoch, err := p.beginRollback(ctx, s, binding, lease, snapshotID)
	if err != nil {
		return false, err
	}
	opCtx, cancel := context.WithTimeout(ctx, min(p.operationTimeout(), p.lease()))
	defer cancel()
	check := func(ctx context.Context) error { return s.CheckRollbackLease(ctx, lease) }
	finish := func(ctx context.Context) error { return s.FinishSuspendedRecovery(ctx, lease) }
	if err := p.completeRevertedRecovery(opCtx, ateClient, binding, harnessAdapter, lease, check, finish, revertEpoch); err != nil {
		return false, err
	}
	return true, nil
}

func (p *Provisioner) completeRevertedRecovery(ctx context.Context, ateClient AteAPI, binding domain.Binding,
	harnessAdapter string, lease store.ConfigSwitchLease,
	check, finish func(context.Context) error, epoch int64) error {
	if err := check(ctx); err != nil {
		return err
	}
	ctx = actor.WithLeaseCheck(ctx, check)
	resumed, _, err := ateClient.ResumeActor(ctx, binding.Atespace, binding.ActorName)
	if err != nil {
		return fmt.Errorf("%w: resume after revert: %w", ErrProvisionFailed, err)
	}
	if resumed.UID != binding.ActorUID {
		return fmt.Errorf("%w: resumed actor uid %q does not match bound uid %q", ErrProvisionFailed, resumed.UID, binding.ActorUID)
	}
	if err := check(ctx); err != nil {
		return err
	}
	probed, err := p.Prober.Probe(ctx, registrationFor(binding, harnessAdapter))
	if err != nil {
		return fmt.Errorf("%w: probe after revert: %w", ErrProvisionFailed, err)
	}
	if probed.ActorUID != binding.ActorUID || probed.HarnessID != binding.HarnessID {
		return fmt.Errorf("%w: probed actor identity does not match pinned binding", ErrProvisionFailed)
	}
	if err := p.observeConfigGate(ctx, ateClient, resumed, binding, probed.ConfigGate, "config_switching", lease.Owner, lease.Epoch); err != nil {
		return fmt.Errorf("observe config gate after revert: %w", err)
	}
	if err := p.ReconcileRollback(ctx, binding, lease, epoch); err != nil {
		return err
	}
	if err := finish(ctx); err != nil {
		return err
	}
	audit.Log(p.logger(), "aggregate.recovery", audit.ResultSuccess,
		"tenant_id", binding.TenantID, "agent_id", binding.AgentID, "aggregate_id", binding.AggregateID,
		"binding_id", binding.ID, "actor_uid", binding.ActorUID, "revert_epoch", epoch)
	return nil
}

func (p *Provisioner) ReconcileRollback(ctx context.Context, binding domain.Binding,
	lease store.ConfigSwitchLease, epoch int64) error {
	s, ok := p.Store.(*store.Store)
	if !ok {
		return errors.New("rollback reconciliation store unavailable")
	}
	profile, ok := p.Profiles[binding.ClusterID]
	if !ok {
		return errors.New("rollback reconciliation cluster profile unavailable")
	}
	refs, err := s.ListRollbackReferences(ctx, lease, epoch)
	if err != nil {
		return err
	}
	if len(refs) > 0 {
		if p.Resolver == nil {
			return errors.New("rollback reconciliation requires the Actor resolver")
		}
		client, err := p.Resolver.ClientForBinding(ctx, binding)
		if err != nil {
			return fmt.Errorf("resolve actor for rollback GET: %w", err)
		}
		groups, order := make(map[int64][]domain.RollbackReference), make([]int64, 0)
		for _, ref := range refs {
			if ref.Outcome != domain.RollbackOutcomePending {
				continue
			}
			if _, seen := groups[ref.SubmissionID]; !seen {
				order = append(order, ref.SubmissionID)
			}
			groups[ref.SubmissionID] = append(groups[ref.SubmissionID], ref)
		}
		location := profile.RuntimeLocation()
		for _, submissionID := range order {
			raw, _, queryErr := client.Query(ctx, submissionID)
			found := queryErr == nil
			if queryErr != nil && !errors.Is(queryErr, actor.ErrSubmissionNotFound) {
				return fmt.Errorf("rollback GET submission %d: %w", submissionID, queryErr)
			}
			var pending []domain.PendingInput
			if found {
				var view struct {
					PendingInputs []domain.PendingInput `json:"pendingInputs"`
				}
				if err := json.Unmarshal(raw, &view); err != nil {
					return fmt.Errorf("decode rollback GET submission %d: %w", submissionID, err)
				}
				pending = view.PendingInputs
			}
			for _, ref := range groups[submissionID] {
				if err := applyRollbackReference(ctx, s, lease, epoch, location, ref, found, pending); err != nil {
					return err
				}
			}
		}
	}
	_, err = s.CompleteRollbackReconciliation(ctx, lease, epoch)
	return err
}

func applyRollbackReference(ctx context.Context, s *store.Store, lease store.ConfigSwitchLease,
	epoch int64, location string, ref domain.RollbackReference, found bool, pending []domain.PendingInput) error {
	snapshot := location != "external"
	mark := func(outcome, failureKind, failureReason string) error {
		return s.MarkRollbackReference(ctx, lease, ref.ID, outcome, failureKind, failureReason)
	}
	switch ref.Kind {
	case domain.RollbackRefRequest:
		if !found {
			if snapshot && ref.RequestID != nil {
				if _, err := s.SettleRollbackMissingRequest(ctx, lease, epoch, *ref.RequestID, ref.SubmissionID); err != nil {
					return err
				}
				return mark(domain.RollbackOutcomeMissing, "unknown_submission", domain.RollbackReasonSnapshot)
			}
			return mark(domain.RollbackOutcomeMissing, "", "")
		}
		return mark(domain.RollbackOutcomeAlive, "", "")
	case domain.RollbackRefWait:
		if !snapshot || !found || ref.RequestID == nil || ref.WaitID == nil {
			if !found {
				return mark(domain.RollbackOutcomeMissing, "", "")
			}
			return mark(domain.RollbackOutcomeAlive, "", "")
		}
		var matched *domain.PendingInput
		for i := range pending {
			if ref.PendingID != nil && pending[i].ID == *ref.PendingID {
				matched = &pending[i]
				break
			}
		}
		if _, err := s.CompensateRollbackWait(ctx, lease, epoch, *ref.RequestID, *ref.WaitID, matched); err != nil {
			return err
		}
		return mark(domain.RollbackOutcomeAlive, "", "")
	case domain.RollbackRefChildSubmission:
		if !found && snapshot {
			if ref.ReceiptID != nil && ref.CreatedSubmissionID != nil {
				if _, err := s.RecordRollbackChildLoss(ctx, lease, epoch, *ref.ReceiptID, *ref.CreatedSubmissionID); err != nil {
					return err
				}
			}
			return mark(domain.RollbackOutcomeMissing, "unknown_submission", domain.RollbackReasonSnapshot)
		}
		if !found {
			return mark(domain.RollbackOutcomeMissing, "", "")
		}
		return mark(domain.RollbackOutcomeAlive, "", "")
	case domain.RollbackRefMessage:
		if snapshot && ref.ReceiptID != nil {
			if _, err := s.NoticeUnverifiedRollbackMessage(ctx, lease, epoch, *ref.ReceiptID); err != nil {
				return err
			}
		}
		return mark(domain.RollbackOutcomeAlive, "", "")
	default:
		return mark(domain.RollbackOutcomeSkipped, "", "")
	}
}
