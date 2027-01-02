package provision

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/actor"
	"github.com/ai-hermes/vela/control-plane/internal/ateapi"
	pb "github.com/ai-hermes/vela/control-plane/internal/ateapi/ateapipb"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/ai-hermes/vela/control-plane/internal/store"
)

func (p *Provisioner) ConfigSwitchTarget(ctx context.Context, b domain.Binding, image string) (store.VerifiedConfigMount, error) {
	profile := p.Profiles[b.ClusterID]
	client, err := p.ateFor(profile)
	if err != nil {
		return store.VerifiedConfigMount{}, err
	}
	templates, ok := client.(TemplateAPI)
	if !ok || !templates.ImageVolumeSwapEnabled() {
		return store.VerifiedConfigMount{}, ateapi.ErrImageVolumeSwapDisabled
	}
	adapter, err := p.HarnessAdapter(ctx, b.TenantID, b.AgentID)
	if err != nil {
		return store.VerifiedConfigMount{}, err
	}
	name, base, err := ResolveConfigTemplate(ctx, templates, b.Atespace, profile.AdapterTemplate(adapter), "runtime", image, true)
	if err != nil {
		return store.VerifiedConfigMount{}, err
	}
	if base.GetName() == "" || base.GetUid() == "" || base.GetVersion() <= 0 {
		return store.VerifiedConfigMount{}, fmt.Errorf("config switch base template has no pinned identity")
	}
	return store.VerifiedConfigMount{TemplateName: name, BaseTemplate: base.GetName(), BaseUID: base.GetUid(), BaseVersion: base.GetVersion()}, nil
}

// ApplyConfigSwitch resumes from the durable phase and skips the update RPC
// when the Actor already uses the target template.
func (p *Provisioner) ApplyConfigSwitch(ctx context.Context, s *store.Store, b domain.Binding, lease store.ConfigSwitchLease) error {
	client, err := p.ateFor(p.Profiles[b.ClusterID])
	if err != nil {
		return err
	}
	lifecycle, ok := client.(interface {
		TemplateAPI
		SuspendActorForConfigSwitch(context.Context, string, string, string, func(context.Context) error) (*pb.Actor, *pb.Snapshot, error)
		UpdateActorConfigImage(context.Context, string, string, string, string, func(context.Context) error) (ateapi.Actor, error)
	})
	check := func(ctx context.Context) error { _, err := s.ConfigSwitchPhase(ctx, lease, false); return err }
	drained := func(ctx context.Context) error { _, err := s.ConfigSwitchPhase(ctx, lease, true); return err }
	ctx = actor.WithLeaseCheck(ctx, check)
	phase, err := s.ConfigSwitchPhase(ctx, lease, false)
	if err != nil {
		return err
	}
	a, err := s.EnsureActorConfigAssignment(ctx, store.AssignmentKey{BindingID: b.ID, ActorUID: b.ActorUID})
	if err != nil {
		return err
	}
	fail := func(reason string, cause error, retry bool) error {
		return p.exitConfigSwitch(ctx, s, b, lease, a, client, reason, cause, retry)
	}
	if !ok || !lifecycle.ImageVolumeSwapEnabled() {
		return fail("volume swap disabled", ateapi.ErrImageVolumeSwapDisabled, false)
	}
	if a.Status != store.AssignmentApplying || a.DerivedTemplate == nil || a.BaseTemplate == nil || a.BaseUID == nil || a.BaseVersion == nil {
		return fail("target was not persisted", nil, false)
	}
	version, err := strconv.ParseInt(*a.BaseVersion, 10, 64)
	if err != nil || version <= 0 {
		return fail("invalid persisted base version", err, false)
	}
	if err := check(ctx); err != nil {
		return err
	}
	template, err := lifecycle.GetActorTemplate(ctx, b.Atespace, *a.DerivedTemplate)
	if err != nil {
		return fail("target template unavailable", err, !permanentConfigRPC(err))
	}
	if template.GetMetadata().GetAtespace() != b.Atespace || template.GetMetadata().GetName() != *a.DerivedTemplate {
		return fail("target template identity changed", nil, false)
	}
	volume, err := configImageVolume(template, "runtime")
	if err != nil {
		return fail("target template has incompatible volume", err, false)
	}
	image, err := domain.ParseSkillImage(volume.Reference)
	if err != nil || configTemplateName(*a.BaseTemplate, *a.BaseUID, version, image.Digest) != *a.DerivedTemplate {
		return fail("persisted target no longer matches its image", err, false)
	}
	if err := check(ctx); err != nil {
		return err
	}
	current, err := client.GetActor(ctx, b.Atespace, b.ActorName)
	if err != nil {
		return fail("Actor lookup failed", err, !permanentConfigRPC(err))
	}
	if current.UID != b.ActorUID {
		return fail("Actor UID changed", nil, false)
	}
	updated := current.TemplateAtespace == b.Atespace && current.TemplateName == *a.DerivedTemplate
	if phase == "updated" && !updated {
		return fail("Actor no longer uses confirmed template", nil, false)
	}
	forceRemount := a.LastError != nil && strings.HasPrefix(*a.LastError, store.ConfigMismatchReason)
	sameTemplateRemount := forceRemount && updated && phase != "updated" && phase != "updating"
	if !updated || sameTemplateRemount {
		switch phase {
		case "updating":
			return fail("interrupted volume update", nil, true)
		case "claimed", "preparing", "draining":
			if phase == "draining" {
				if err := s.SettleExpiredConfigBusyWaits(ctx, lease, b.ActorUID); err != nil {
					return err
				}
			}
			if err := p.PrepareConfigSwitch(ctx, lease); err != nil {
				if errors.Is(err, actor.ErrActorBusy) {
					expired, scheduleErr := s.ScheduleConfigBusyRecheck(ctx, lease, b.ActorUID)
					if scheduleErr != nil || !expired {
						return scheduleErr
					}
					return fail(store.ConfigSwitchBusy, err, true)
				}
				if errors.Is(err, domain.ErrAggregateConfigSwitching) {
					return s.ScheduleConfigDrainRecheck(ctx, lease)
				}
				return fail("prepare-sleep failed", err, !permanentConfigRPC(err))
			}
		case "prepared", "suspended":
		default:
			return fmt.Errorf("unexpected config switch phase %q", phase)
		}
		if _, _, err := lifecycle.SuspendActorForConfigSwitch(ctx, b.Atespace, b.ActorName, b.ActorUID, drained); err != nil {
			return fail("durable suspension unavailable", err, !permanentConfigRPC(err))
		}
		current.State = "ACTOR_STATE_SUSPENDED"
		if err := s.SetConfigSwitchVolumePhase(ctx, lease, "updating"); err != nil {
			return err
		}
		if !sameTemplateRemount {
			current, err = lifecycle.UpdateActorConfigImage(ctx, b.Atespace, b.ActorName, b.ActorUID, *a.DerivedTemplate, drained)
			if err != nil {
				if permanentConfigRPC(err) {
					return fail("volume update rejected", err, false)
				}
				return fail("volume update failed", err, true)
			}
		}
	}
	if err := s.SetConfigSwitchVolumePhase(ctx, lease, "updated"); err != nil {
		return err
	}
	if current.State != "ACTOR_STATE_RUNNING" {
		if err := drained(ctx); err != nil {
			return err
		}
		resumed, _, err := client.ResumeActor(ctx, b.Atespace, b.ActorName)
		if err != nil {
			return err
		}
		if resumed.UID != b.ActorUID || resumed.TemplateAtespace != b.Atespace || resumed.TemplateName != *a.DerivedTemplate {
			return fail("resumed Actor identity or template changed", nil, false)
		}
	}
	adapter, err := p.HarnessAdapter(ctx, b.TenantID, b.AgentID)
	if err != nil {
		return err
	}
	if err := drained(ctx); err != nil {
		return err
	}
	probed, err := p.Prober.Probe(ctx, registrationFor(b, adapter))
	if err != nil {
		if permanentConfigRPC(err) {
			return fail("resumed Actor identity or harness changed", err, false)
		}
		return err
	}
	if probed.ActorUID != b.ActorUID || probed.HarnessID != b.HarnessID {
		return fail("resumed Actor identity or harness changed", nil, false)
	}
	if !probed.ConfigGate.AllowsMaterialization(p.Profiles[b.ClusterID].SubstrateVersion) {
		return fail("resumed Actor no longer reports config verification", nil, false)
	}
	return s.FinishConfigSwitch(ctx, lease, store.VerifiedConfigMount{ActorUID: probed.ActorUID, HarnessID: probed.HarnessID,
		Digests: a.DesiredDigests, ImageReference: volume.Reference, TemplateName: *a.DerivedTemplate,
		BaseTemplate: *a.BaseTemplate, BaseUID: *a.BaseUID, BaseVersion: version})
}

func permanentConfigRPC(err error) bool {
	return errors.Is(err, ateapi.ErrNotFound) || errors.Is(err, ateapi.ErrPermissionDenied) ||
		errors.Is(err, ateapi.ErrInvalidArgument) || errors.Is(err, ateapi.ErrImageVolumeSwapDisabled) ||
		errors.Is(err, ateapi.ErrConfigUpdateRejected) || errors.Is(err, actor.ErrHarnessConflict) ||
		errors.Is(err, actor.ErrPinnedIdentityMismatch)
}

func (p *Provisioner) exitConfigSwitch(ctx context.Context, s *store.Store, b domain.Binding, lease store.ConfigSwitchLease,
	a store.ActorConfigAssignment, client AteAPI, reason string, cause error, retry bool) error {
	exitCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 4*time.Second)
	defer cancel()
	phase, err := s.ConfigSwitchPhase(exitCtx, lease, false)
	if err != nil {
		return errors.Join(fmt.Errorf("config switch: %s", reason), cause, err)
	}
	current, err := client.GetActor(exitCtx, b.Atespace, b.ActorName)
	sameActor := err == nil && current.UID == b.ActorUID
	if reason == store.ConfigSwitchBusy && (!sameActor || current.State != "ACTOR_STATE_RUNNING") {
		return errors.Join(cause, err, errors.New("cannot confirm the pinned Actor is running after busy drain"))
	}
	actorGone := errors.Is(err, ateapi.ErrNotFound) || (err == nil && current.UID != "" && !sameActor)
	recoveringUpdate := retry && phase == "updating"
	if retry && actorGone && !recoveringUpdate {
		reason, retry = "Actor UID changed or Actor disappeared", false
	}
	failure := errors.Join(fmt.Errorf("config switch: %s", reason), cause)
	state := "active"
	if !actorGone || recoveringUpdate {
		if err != nil {
			return errors.Join(failure, fmt.Errorf("confirm Actor state before releasing fence: %w", err))
		}
		if !sameActor || (current.State != "ACTOR_STATE_RUNNING" && current.State != "ACTOR_STATE_SUSPENDED") {
			return errors.Join(failure, fmt.Errorf("cannot confirm a stable pinned Actor before releasing fence (state %q)", current.State))
		}
		// Once the new template is confirmed, a live Actor needs resume/probe before release.
		if phase == "updated" {
			return failure
		}
		if current.State == "ACTOR_STATE_SUSPENDED" {
			state = "suspended"
		}
	}
	previous := ""
	if a.BaseTemplate != nil {
		previous = *a.BaseTemplate
		if a.CompositeDigest != nil && a.BaseUID != nil && a.BaseVersion != nil {
			version, _ := strconv.ParseInt(*a.BaseVersion, 10, 64)
			previous = configTemplateName(previous, *a.BaseUID, version, *a.CompositeDigest)
		}
	}
	oldMounted := sameActor && previous != "" && current.TemplateAtespace == b.Atespace && current.TemplateName == previous
	targetMounted := sameActor && a.DerivedTemplate != nil && current.TemplateAtespace == b.Atespace && current.TemplateName == *a.DerivedTemplate
	if phase == "updating" && !oldMounted && !targetMounted && !actorGone {
		return failure
	}
	snapshotPending := state == "suspended" && (phase == "prepared" || phase == "suspended")
	if recoveringUpdate {
		if !oldMounted || targetMounted {
			return failure
		}
		if ctx.Err() == nil {
			exitCtx = ctx
		}
		check := func(ctx context.Context) error { _, err := s.ConfigSwitchPhase(ctx, lease, true); return err }
		exitCtx = actor.WithLeaseCheck(exitCtx, check)
		if err := p.restoreConfigSwitchActor(exitCtx, b, client, current, previous); err != nil {
			return errors.Join(failure, fmt.Errorf("restore previous config template: %w", err))
		}
		state = "active"
	} else if retry && state != "active" && !snapshotPending {
		return failure
	}
	if !oldMounted {
		previous = ""
	}
	return errors.Join(failure, s.ExitConfigSwitch(exitCtx, lease, store.ConfigSwitchExit{
		Phase: phase, ActorUID: b.ActorUID, State: state, Reason: reason, PreviousTemplate: previous, Retry: retry, PreserveMount: oldMounted || retry,
	}))
}

func (p *Provisioner) restoreConfigSwitchActor(ctx context.Context, b domain.Binding, client AteAPI, current ateapi.Actor, template string) error {
	adapter, err := p.HarnessAdapter(ctx, b.TenantID, b.AgentID)
	if err != nil {
		return err
	}
	if current.State == "ACTOR_STATE_SUSPENDED" {
		if err := actor.CheckLease(ctx); err != nil {
			return err
		}
		resumed, _, err := client.ResumeActor(ctx, b.Atespace, b.ActorName)
		if err != nil {
			return err
		}
		if resumed.State != "ACTOR_STATE_RUNNING" || resumed.UID != b.ActorUID ||
			resumed.TemplateAtespace != b.Atespace || resumed.TemplateName != template {
			return fmt.Errorf("resumed Actor state, identity or template changed")
		}
	}
	if err := actor.CheckLease(ctx); err != nil {
		return err
	}
	probed, err := p.Prober.Probe(ctx, registrationFor(b, adapter))
	if err != nil {
		return err
	}
	if probed.ActorUID != b.ActorUID || probed.HarnessID != b.HarnessID {
		return actor.ErrPinnedIdentityMismatch
	}
	if !probed.ConfigGate.AllowsMaterialization(p.Profiles[b.ClusterID].SubstrateVersion) {
		return fmt.Errorf("resumed Actor no longer reports config verification")
	}
	return nil
}
