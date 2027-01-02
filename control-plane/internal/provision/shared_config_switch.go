package provision

import (
	"context"
	"errors"
	"fmt"

	"github.com/ai-hermes/vela/control-plane/internal/actor"
	"github.com/ai-hermes/vela/control-plane/internal/ateapi"
	pb "github.com/ai-hermes/vela/control-plane/internal/ateapi/ateapipb"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/ai-hermes/vela/control-plane/internal/store"
)

const (
	sharedActorRunning   = "ACTOR_STATE_RUNNING"
	sharedActorSuspended = "ACTOR_STATE_SUSPENDED"
)

// ApplySharedConfigSwitch advances an already fenced switch after dispatch
// claims drain. The caller owns scheduling and renewal of the assignment lease.
func (p *Provisioner) ApplySharedConfigSwitch(ctx context.Context, s *store.Store, lease store.AssignmentLease) error {
	a, err := s.CurrentSharedConfigSwitch(ctx, lease, true)
	if err != nil {
		return err
	}
	b, err := s.GetBinding(ctx, lease.BindingID)
	if err != nil {
		return err
	}
	if b.AggregateID != "" || b.ActorUID != lease.ActorUID {
		return domain.ErrAggregateStateChanged
	}
	profile := p.Profiles[b.ClusterID]
	client, err := p.ateFor(profile)
	if err != nil {
		return err
	}
	lifecycle, ok := client.(interface {
		TemplateAPI
		SuspendActorForConfigSwitch(context.Context, string, string, string, func(context.Context) error) (*pb.Actor, *pb.Snapshot, error)
		UpdateActorConfigImage(context.Context, string, string, string, string, func(context.Context) error) (ateapi.Actor, error)
	})
	if !ok || profile.SubstrateVersion != domain.ConfigImageVolumeVersion || !lifecycle.ImageVolumeSwapEnabled() {
		return ateapi.ErrImageVolumeSwapDisabled
	}
	check := func(ctx context.Context) error {
		_, err := s.CurrentSharedConfigSwitch(ctx, lease, true)
		return err
	}
	leaseCtx := actor.WithLeaseCheck(ctx, check)
	ctx, cancel := context.WithTimeout(leaseCtx, p.operationTimeout())
	defer cancel()
	phase, target := *a.SwitchPhase, a.SharedSwitchTarget
	advance := func(to string) error {
		if err := s.AdvanceSharedConfigSwitch(ctx, lease, phase, to); err != nil {
			return err
		}
		phase = to
		return nil
	}
	read := func(ctx context.Context) (ateapi.Actor, error) {
		if err := check(ctx); err != nil {
			return ateapi.Actor{}, err
		}
		current, err := client.GetActor(ctx, b.Atespace, b.ActorName)
		if err == nil && current.UID != b.ActorUID {
			return ateapi.Actor{}, actor.ErrPinnedIdentityMismatch
		}
		return current, err
	}
	previous := func(current ateapi.Actor) bool {
		return current.TemplateAtespace == target.PreviousAtespace && current.TemplateName == target.PreviousTemplate
	}
	next := func(current ateapi.Actor) bool {
		return current.TemplateAtespace == b.Atespace && current.TemplateName == target.Mount.TemplateName
	}
	restore := func(current ateapi.Actor, reason string, cause error) error {
		failure := errors.Join(errors.New(reason), cause)
		if !previous(current) {
			return failure
		}
		probe, err := p.probeSharedSwitchActor(ctx, b, client, current)
		if err != nil {
			return errors.Join(failure, err)
		}
		return errors.Join(failure, s.RestoreSharedConfigSwitch(ctx, lease, phase, reason, !permanentConfigRPC(cause), probe))
	}
	current, err := read(ctx)
	if err != nil {
		return fmt.Errorf("read Actor for shared config switch: %w", err)
	}
	switch {
	case phase == "updating" && previous(current):
		return restore(current, "interrupted volume update", nil)
	case phase == "updating" && next(current):
		if err := advance("updated"); err != nil {
			return err
		}
	case phase == "updated" && next(current):
	case phase != "updating" && phase != "updated" && previous(current):
	default:
		return fmt.Errorf("%w: unexpected Actor template in shared config switch phase %q", ateapi.ErrActorPrecondition, phase)
	}
	if phase == "snapshot_wait" {
		if current.State == sharedActorRunning {
			// A previous old-template resume may have succeeded before its
			// response or readiness proof was recorded.
			return p.finishSharedSnapshotFallback(ctx, s, lease, b, client, current)
		}
		if err := s.SettleExpiredSharedSnapshotWaits(ctx, lease); err != nil {
			return err
		}
	}
	if err := check(ctx); err != nil {
		return err
	}
	template, err := lifecycle.GetActorTemplate(ctx, b.Atespace, target.Mount.TemplateName)
	if err == nil {
		image, volumeErr := configImageVolume(template, "runtime")
		if volumeErr != nil || image.GetReference() != target.Mount.ImageReference ||
			template.GetMetadata().GetAtespace() != b.Atespace || template.GetMetadata().GetName() != target.Mount.TemplateName {
			err = fmt.Errorf("%w: target template no longer matches the planned config image", ateapi.ErrConfigUpdateRejected)
		}
	}
	if err != nil {
		if phase == "snapshot_wait" && current.State == sharedActorSuspended {
			return p.continueSharedSnapshotWait(ctx, s, lease, b, client, current)
		}
		if phase == "updated" || current.State != sharedActorRunning {
			return fmt.Errorf("read shared switch target template: %w", err)
		}
		return restore(current, "target template unavailable or incompatible", err)
	}
	if phase != "updated" {
		if current.State == sharedActorRunning {
			if phase == "suspended" {
				return fmt.Errorf("%w: Actor woke after durable suspension", ateapi.ErrActorPrecondition)
			}
			if phase != "prepared" {
				if phase == "draining" || phase == "preparing" {
					if err := s.SettleExpiredSharedConfigBusyWaits(ctx, lease); err != nil {
						return err
					}
				}
				if phase != "preparing" {
					if err := advance("preparing"); err != nil {
						return err
					}
				}
				if err := p.prepareSharedSwitchActor(ctx, b); err != nil {
					if errors.Is(err, actor.ErrActorBusy) {
						expired, scheduleErr := s.ScheduleSharedConfigBusyRecheck(ctx, lease)
						if scheduleErr != nil || !expired {
							return scheduleErr
						}
						phase = "draining"
						observed, readErr := read(ctx)
						if readErr != nil || observed.State != sharedActorRunning {
							return errors.Join(err, readErr, errors.New("cannot confirm the pinned Actor is running after busy drain"))
						}
						return restore(observed, store.ConfigSwitchBusy, err)
					}
					observed, readErr := read(ctx)
					if readErr != nil || observed.State != sharedActorRunning {
						return errors.Join(err, readErr)
					}
					return restore(observed, "prepare-sleep failed", err)
				}
				if err := advance("prepared"); err != nil {
					return err
				}
			}
		} else if current.State != sharedActorSuspended {
			return fmt.Errorf("%w: Actor is neither running nor suspended", ateapi.ErrActorPrecondition)
		}
		suspended, _, err := lifecycle.SuspendActorForConfigSwitch(ctx, b.Atespace, b.ActorName, b.ActorUID, check)
		if err != nil {
			// A snapshot wait may have used the operation budget. Confirm
			// the old template under the same lease before attempting a wake.
			fallbackCtx, stop := context.WithTimeout(leaseCtx, p.operationTimeout())
			defer stop()
			failure := fmt.Errorf("confirm durable suspension: %w", err)
			observed, err := read(fallbackCtx)
			if err != nil {
				return errors.Join(failure, err)
			}
			if observed.State != sharedActorSuspended || !previous(observed) {
				return failure
			}
			if phase != "snapshot_wait" {
				if err := s.AdvanceSharedConfigSwitch(fallbackCtx, lease, phase, "snapshot_wait"); err != nil {
					return errors.Join(failure, err)
				}
			}
			return p.continueSharedSnapshotWait(fallbackCtx, s, lease, b, client, observed)
		}
		ref := suspended.GetActorTemplate()
		if ref.GetAtespace() != target.PreviousAtespace || ref.GetName() != target.PreviousTemplate {
			return fmt.Errorf("%w: suspended Actor template changed", ateapi.ErrActorPrecondition)
		}
		if phase != "suspended" {
			if err := advance("suspended"); err != nil {
				return err
			}
		}
		if err := advance("updating"); err != nil {
			return err
		}
		current, err = lifecycle.UpdateActorConfigImage(ctx, b.Atespace, b.ActorName, b.ActorUID, target.Mount.TemplateName, check)
		if err != nil {
			observed, readErr := read(ctx)
			if readErr != nil {
				return errors.Join(fmt.Errorf("update Actor config image: %w", err), readErr)
			}
			if !next(observed) {
				return restore(observed, "volume update failed", err)
			}
			current = observed
		}
		if current.UID != b.ActorUID || !next(current) {
			return fmt.Errorf("%w: updated Actor identity or template changed", ateapi.ErrActorPrecondition)
		}
		if err := advance("updated"); err != nil {
			return err
		}
	}
	probe, err := p.probeSharedSwitchActor(ctx, b, client, current)
	if err != nil {
		return err
	}
	return s.FinishSharedConfigSwitch(ctx, lease, probe)
}

func (p *Provisioner) continueSharedSnapshotWait(ctx context.Context, s *store.Store, lease store.AssignmentLease,
	b domain.Binding, client AteAPI, current ateapi.Actor) error {
	if err := s.SettleExpiredSharedSnapshotWaits(ctx, lease); err != nil {
		return err
	}
	wake, err := s.SharedConfigQueuedWakeDemand(ctx, lease.AssignmentKey, true)
	if err != nil {
		return fmt.Errorf("read shared snapshot fallback demand: %w", err)
	}
	if !wake {
		wake, err = s.SharedConfigSnapshotInputDemand(ctx, lease.AssignmentKey)
		if err != nil {
			return fmt.Errorf("read shared snapshot fallback input demand: %w", err)
		}
	}
	if !wake {
		return s.ScheduleSharedSnapshotRecheck(ctx, lease)
	}
	return p.finishSharedSnapshotFallback(ctx, s, lease, b, client, current)
}

func (p *Provisioner) finishSharedSnapshotFallback(ctx context.Context, s *store.Store, lease store.AssignmentLease,
	b domain.Binding, client AteAPI, current ateapi.Actor) error {
	probe, err := p.probeSharedSwitchActor(ctx, b, client, current)
	if err != nil {
		return fmt.Errorf("verify shared snapshot fallback: %w", err)
	}
	return s.RestoreSharedConfigSwitch(ctx, lease, "snapshot_wait", store.SharedConfigSnapshotUnavailable, true, probe)
}

func (p *Provisioner) prepareSharedSwitchActor(ctx context.Context, b domain.Binding) error {
	if p.Resolver == nil {
		return errors.New("shared config switch Actor route is unavailable")
	}
	ctx, cancel := context.WithTimeout(ctx, p.prepareTimeout())
	defer cancel()
	client, err := p.Resolver.ClientForBinding(ctx, b)
	if err != nil {
		return err
	}
	if err := client.ReadyWithoutWake(ctx); err != nil {
		return err
	}
	if err := actor.CheckLease(ctx); err != nil {
		return err
	}
	return client.PrepareSleep(ctx)
}

func (p *Provisioner) probeSharedSwitchActor(ctx context.Context, b domain.Binding, client AteAPI, current ateapi.Actor) (store.SharedConfigSwitchProbe, error) {
	var proof store.SharedConfigSwitchProbe
	matches := func(observed ateapi.Actor) bool {
		return observed.State == sharedActorRunning && observed.UID == b.ActorUID &&
			observed.TemplateAtespace == current.TemplateAtespace && observed.TemplateName == current.TemplateName
	}
	if current.State == sharedActorSuspended {
		if err := actor.CheckLease(ctx); err != nil {
			return proof, err
		}
		resumed, _, err := client.ResumeActor(ctx, b.Atespace, b.ActorName)
		if err != nil {
			return proof, fmt.Errorf("resume shared config switch Actor: %w", err)
		}
		if !matches(resumed) {
			return proof, actor.ErrPinnedIdentityMismatch
		}
	} else if !matches(current) {
		return proof, fmt.Errorf("%w: Actor cannot be probed in state %q", ateapi.ErrActorPrecondition, current.State)
	}
	gate, err := p.probeSharedConfigWithoutWake(ctx, b)
	if err != nil {
		return proof, fmt.Errorf("probe shared config switch Actor: %w", err)
	}
	if !gate.AllowsMaterialization(p.Profiles[b.ClusterID].SubstrateVersion) {
		return proof, errors.New("shared config switch Actor no longer reports config verification")
	}
	if err := actor.CheckLease(ctx); err != nil {
		return proof, err
	}
	observed, err := client.GetActor(ctx, b.Atespace, b.ActorName)
	if err != nil {
		return proof, fmt.Errorf("verify Actor template after probe: %w", err)
	}
	if !matches(observed) {
		return proof, actor.ErrPinnedIdentityMismatch
	}
	return store.SharedConfigSwitchProbe{ActorUID: b.ActorUID, HarnessID: b.HarnessID,
		TemplateAtespace: observed.TemplateAtespace, TemplateName: observed.TemplateName}, nil
}
