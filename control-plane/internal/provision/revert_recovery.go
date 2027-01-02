package provision

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/ai-hermes/vela/control-plane/internal/actor"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/ai-hermes/vela/control-plane/internal/store"
)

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
