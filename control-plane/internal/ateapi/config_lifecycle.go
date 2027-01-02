package ateapi

import (
	"context"
	"errors"
	"fmt"
	"time"

	pb "github.com/ai-hermes/vela/control-plane/internal/ateapi/ateapipb"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

var ErrActorPrecondition = errors.New("ateapi: actor precondition failed")

// ErrRevertResultUnknown reports that the Revert RPC may have applied remotely
// (it returned successfully, timed out, or returned an unverifiable response) so
// callers must not treat the result as definitely not executed.
var ErrRevertResultUnknown = errors.New("ateapi: revert result unknown")
var ErrConfigUpdateRejected = errors.New("ateapi: config volume update rejected")

const (
	suspended = pb.ActorState_ACTOR_STATE_SUSPENDED
	completed = pb.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_COMPLETED
)

// SuspendActorForConfigSwitch uses the caller's operation deadline to bound
// suspension and polling. On snapshot failure it returns the last confirmed
// suspended Actor, if any, so the caller can decide whether to resume normally.
// checkLease must validate the pinned binding, lease owner, expiry and fence epoch.
func (c *Client) SuspendActorForConfigSwitch(ctx context.Context, space, name, uid string, checkLease func(context.Context) error) (*pb.Actor, *pb.Snapshot, error) {
	if !c.ImageVolumeSwapEnabled() {
		return nil, nil, ErrImageVolumeSwapDisabled
	}
	if checkLease == nil {
		return nil, nil, fmt.Errorf("%w: config suspend needs a lease check", ErrInvalidArgument)
	}
	if _, ok := ctx.Deadline(); !ok {
		return nil, nil, fmt.Errorf("%w: config suspend needs an operation deadline", ErrInvalidArgument)
	}
	ref := &pb.ObjectRef{Atespace: space, Name: name}
	if err := checkLease(ctx); err != nil {
		return nil, nil, fmt.Errorf("revalidate config lease before reading actor: %w", err)
	}
	current, err := c.readGuardedActor(ctx, ref, uid)
	if err != nil {
		return nil, nil, err
	}
	if current.GetStatus().GetState() != suspended {
		if current.GetStatus().GetState() != pb.ActorState_ACTOR_STATE_RUNNING {
			return nil, nil, fmt.Errorf("%w: actor is neither running nor suspended", ErrActorPrecondition)
		}
		if err := checkLease(ctx); err != nil {
			return nil, nil, fmt.Errorf("revalidate config lease before suspending actor: %w", err)
		}
		response, err := c.rpc.SuspendActor(ctx, &pb.SuspendActorRequest{Actor: ref, Options: &pb.SuspendOptions{
			Mode: pb.DurabilityMode_DURABILITY_MODE_SYNCHRONOUS, Uid: uid, Version: current.GetMetadata().GetVersion(),
		}})
		if err != nil {
			return nil, nil, mapActorGuardError(err)
		}
		current = response.GetActor()
		if err := checkActor(current, ref, uid, suspended); err != nil {
			return nil, nil, err
		}
	}

	snapshot := latestSnapshot(current, false)
	if snapshot.GetUuid() == "" || snapshot.GetGeneration() <= 0 {
		return current, snapshot, fmt.Errorf("%w: suspended actor has no usable snapshot", ErrActorPrecondition)
	}
	id, generation := snapshot.GetUuid(), snapshot.GetGeneration()
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for snapshot.GetDurableSnapshot().GetState() == pb.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_PENDING {
		select {
		case <-ctx.Done():
			return current, snapshot, fmt.Errorf("wait for durable snapshot %q: %w", id, ctx.Err())
		case <-ticker.C:
		}
		if err := checkLease(ctx); err != nil {
			return current, snapshot, fmt.Errorf("revalidate config lease before polling snapshot: %w", err)
		}
		latest, err := c.readGuardedActor(ctx, ref, uid)
		if err != nil {
			return nil, snapshot, err
		}
		if err := checkActor(latest, ref, uid, suspended); err != nil {
			return nil, snapshot, err
		}
		current, snapshot = latest, latestSnapshot(latest, false)
		if snapshot.GetUuid() != id || snapshot.GetGeneration() != generation {
			return current, snapshot, fmt.Errorf("%w: current snapshot changed while waiting for %q", ErrActorPrecondition, id)
		}
	}
	if !usableSnapshot(snapshot) {
		return current, snapshot, fmt.Errorf("%w: snapshot %q has no completed durable copy", ErrActorPrecondition, id)
	}
	return current, snapshot, nil
}

// UpdateActorConfigImage repoints a suspended Actor only when the two template
// definitions differ solely in the config image reference. checkLease must
// validate the pinned binding, lease owner, expiry and fence epoch.
func (c *Client) UpdateActorConfigImage(ctx context.Context, space, name, uid, nextTemplate string, checkLease func(context.Context) error) (Actor, error) {
	if !c.ImageVolumeSwapEnabled() {
		return Actor{}, ErrImageVolumeSwapDisabled
	}
	if checkLease == nil {
		return Actor{}, fmt.Errorf("%w: config image update needs a lease check", ErrInvalidArgument)
	}
	ref := &pb.ObjectRef{Atespace: space, Name: name}
	if err := checkLease(ctx); err != nil {
		return Actor{}, fmt.Errorf("revalidate config lease before reading actor: %w", err)
	}
	current, err := c.readGuardedActor(ctx, ref, uid)
	if err != nil {
		return Actor{}, err
	}
	if err := checkActor(current, ref, uid, suspended); err != nil {
		return Actor{}, err
	}
	if !usableSnapshot(latestSnapshot(current, false)) {
		return Actor{}, fmt.Errorf("%w: current snapshot is not durably completed", ErrActorPrecondition)
	}
	oldRef := current.GetActorTemplate()
	if err := checkLease(ctx); err != nil {
		return Actor{}, fmt.Errorf("revalidate config lease before reading current template: %w", err)
	}
	old, err := c.GetActorTemplate(ctx, oldRef.GetAtespace(), oldRef.GetName())
	if err != nil {
		return Actor{}, fmt.Errorf("read current actor template: %w", err)
	}
	if err := checkLease(ctx); err != nil {
		return Actor{}, fmt.Errorf("revalidate config lease before reading next template: %w", err)
	}
	next, err := c.GetActorTemplate(ctx, space, nextTemplate)
	if err != nil {
		return Actor{}, fmt.Errorf("read next actor template: %w", err)
	}
	if !OnlyConfigImageChanged(old, next) {
		return Actor{}, fmt.Errorf("%w: %w: template change is not limited to the config image reference", ErrConfigUpdateRejected, ErrActorPrecondition)
	}
	request := proto.CloneOf(current)
	request.Status = nil
	request.ActorTemplate = &pb.ObjectRef{Atespace: space, Name: nextTemplate}
	if err := checkLease(ctx); err != nil {
		return Actor{}, fmt.Errorf("revalidate config lease before updating actor: %w", err)
	}
	updated, err := c.rpc.UpdateActor(ctx, &pb.UpdateActorRequest{Actor: request})
	if err != nil {
		switch status.Code(err) {
		case codes.InvalidArgument, codes.NotFound, codes.PermissionDenied, codes.FailedPrecondition, codes.Unimplemented:
			return Actor{}, errors.Join(ErrConfigUpdateRejected, mapActorGuardError(err))
		}
		return Actor{}, mapActorGuardError(err)
	}
	if err := checkActor(updated, ref, uid, suspended); err != nil {
		return Actor{}, err
	}
	if !proto.Equal(updated.GetActorTemplate(), request.GetActorTemplate()) {
		return Actor{}, fmt.Errorf("%w: update returned an unexpected template", ErrActorPrecondition)
	}
	return actorFromProto(updated, space, name)
}

// OnlyConfigImageChanged checks that the template change is limited to the config image reference.
func OnlyConfigImageChanged(old, next *pb.ActorTemplate) bool {
	old = proto.CloneOf(old)
	for _, volume := range next.GetVolumes() {
		if volume.GetName() != ConfigVolumeName || volume.GetImage().GetReference() == "" {
			continue
		}
		for _, previous := range old.GetVolumes() {
			if previous.GetName() == ConfigVolumeName && previous.GetImage().GetReference() != "" &&
				previous.GetImage().GetReference() != volume.GetImage().GetReference() {
				previous.Image.Reference = volume.Image.Reference
				return SameTemplateSpec(old, next)
			}
		}
	}
	return false
}

func (c *Client) readGuardedActor(ctx context.Context, ref *pb.ObjectRef, uid string) (*pb.Actor, error) {
	if ref.GetAtespace() == "" || ref.GetName() == "" || uid == "" {
		return nil, fmt.Errorf("%w: atespace, actor name and UID required", ErrInvalidArgument)
	}
	current, err := c.rpc.GetActor(ctx, &pb.GetActorRequest{Actor: ref})
	if err != nil {
		return nil, mapError(err)
	}
	return current, checkActor(current, ref, uid, current.GetStatus().GetState())
}

func checkActor(current *pb.Actor, ref *pb.ObjectRef, uid string, state pb.ActorState) error {
	meta := current.GetMetadata()
	if meta.GetAtespace() != ref.GetAtespace() || meta.GetName() != ref.GetName() ||
		meta.GetUid() != uid || meta.GetVersion() <= 0 || current.GetStatus().GetState() != state {
		return fmt.Errorf("%w: unexpected actor identity, version or state for %s/%s", ErrActorPrecondition, ref.GetAtespace(), ref.GetName())
	}
	return nil
}

func latestSnapshot(actor *pb.Actor, completedOnly bool) *pb.Snapshot {
	var latest *pb.Snapshot
	for _, snapshot := range actor.GetStatus().GetSnapshots() {
		if (!completedOnly || snapshot.GetDurableSnapshot().GetState() == completed) && snapshot.GetGeneration() > latest.GetGeneration() {
			latest = snapshot
		}
	}
	return latest
}

func usableSnapshot(snapshot *pb.Snapshot) bool {
	storage := snapshot.GetDurableSnapshot()
	return snapshot.GetUuid() != "" && snapshot.GetGeneration() > 0 && storage.GetState() == completed && storage.GetObject().GetSnapshotUri() != ""
}

func mapActorGuardError(err error) error {
	if status.Code(err) == codes.Aborted || status.Code(err) == codes.FailedPrecondition {
		return fmt.Errorf("%w: %w", ErrActorPrecondition, mapError(err))
	}
	return mapError(err)
}
