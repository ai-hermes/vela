package provision

import (
	"context"
	"errors"

	"github.com/ai-hermes/vela/control-plane/internal/actor"
	"github.com/ai-hermes/vela/control-plane/internal/store"
	"github.com/ai-hermes/vela/control-plane/internal/toolsnapshot"
	"github.com/google/uuid"
)

// PrepareConfigSwitch closes the drain of an already owned switch. The caller
// can continue to Substrate suspension only after this method succeeds.
func (p *Provisioner) PrepareConfigSwitch(ctx context.Context, lease store.ConfigSwitchLease) error {
	s, ok := p.Store.(*store.Store)
	if !ok || p.Resolver == nil {
		return errors.New("config switch drain is unavailable")
	}
	if err := s.SetConfigDrainPhase(ctx, lease, "preparing"); err != nil {
		return err
	}
	if err := s.CheckConfigDrainClosed(ctx, lease); err != nil {
		return err
	}
	binding, err := s.GetBinding(ctx, lease.BindingID)
	if err != nil {
		return err
	}
	client, err := p.Resolver.ClientForBinding(ctx, binding)
	if err != nil {
		return err
	}
	capture, cancel := context.WithTimeout(ctx, p.prepareTimeout())
	defer cancel()
	if err := s.CheckConfigDrainClosed(capture, lease); err != nil {
		return err
	}
	if err := client.ReadyWithoutWake(capture); err != nil {
		return err
	}
	requests, err := s.ListAdmittedRequestsForBinding(capture, binding.ID)
	if err != nil {
		return err
	}
	staged := make(map[uuid.UUID]toolsnapshot.Snapshot)
	for _, request := range requests {
		if request.ActorSubmissionID == nil || capture.Err() != nil {
			continue
		}
		if err := s.CheckConfigDrainClosed(capture, lease); err != nil {
			return err
		}
		snapshot, err := toolsnapshot.Capture(capture, client, *request.ActorSubmissionID, p.toolSnapshotMaxRecords(), p.toolSnapshotMaxBytes())
		if err == nil {
			staged[request.ID] = snapshot
		}
	}
	if p.DrainToolAudit != nil {
		drain, done := context.WithTimeout(actor.WithLeaseCheck(ctx, func(ctx context.Context) error {
			return s.CheckConfigDrainClosed(ctx, lease)
		}), p.prepareTimeout())
		p.DrainToolAudit(drain, binding.ID)
		done()
	}
	prep, done := context.WithTimeout(ctx, p.prepareTimeout())
	defer done()
	if err := s.CheckConfigDrainClosed(prep, lease); err != nil {
		return err
	}
	if err := client.PrepareSleep(prep); err != nil {
		if errors.Is(err, actor.ErrActorBusy) {
			return errors.Join(err, s.SetConfigDrainPhase(ctx, lease, "draining"))
		}
		return err
	}
	for id, snapshot := range staged {
		if err := s.PublishConfigSwitchToolSnapshot(ctx, lease, id, snapshot.Records, snapshot.Truncated); err != nil {
			p.logger().Warn("publish config switch tool snapshot", "request_id", id, "error", err)
		}
	}
	return s.SetConfigDrainPhase(ctx, lease, "prepared")
}
