package ateapi

import (
	"context"
	"errors"
	"testing"
	"time"

	pb "github.com/ai-hermes/vela/control-plane/internal/ateapi/ateapipb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

type lifecycleFake struct {
	pb.ControlClient
	actor        *pb.Actor
	templates    map[string]*pb.ActorTemplate
	lastTemplate string
	reads        []*pb.Actor
	suspend      *pb.SuspendOptions
	updated      *pb.Actor
	updateErr    error
	workerErr    error
	revert       *pb.RevertActorRequest_Options
	reverted     *pb.Actor
	revertErr    error
	actorReads   int
	workerReads  int
}

func (f *lifecycleFake) GetActor(context.Context, *pb.GetActorRequest, ...grpc.CallOption) (*pb.Actor, error) {
	f.actorReads++
	if len(f.reads) > 0 {
		actor := f.reads[0]
		f.reads = f.reads[1:]
		return actor, nil
	}
	return f.actor, nil
}
func (f *lifecycleFake) GetActorTemplate(_ context.Context, req *pb.GetActorTemplateRequest, _ ...grpc.CallOption) (*pb.ActorTemplate, error) {
	f.lastTemplate = req.GetActorTemplate().GetName()
	if template := f.templates[f.lastTemplate]; template != nil {
		return template, nil
	}
	return nil, status.Error(codes.NotFound, "template missing")
}
func (f *lifecycleFake) SuspendActor(_ context.Context, req *pb.SuspendActorRequest, _ ...grpc.CallOption) (*pb.SuspendActorResponse, error) {
	f.suspend = req.Options
	return &pb.SuspendActorResponse{Actor: f.actor}, nil
}
func (f *lifecycleFake) UpdateActor(_ context.Context, req *pb.UpdateActorRequest, _ ...grpc.CallOption) (*pb.Actor, error) {
	if f.updateErr != nil {
		return nil, f.updateErr
	}
	f.updated = proto.CloneOf(req.Actor)
	result := proto.CloneOf(req.Actor)
	result.Status = f.actor.Status
	return result, nil
}
func (f *lifecycleFake) GetWorker(context.Context, *pb.GetWorkerRequest, ...grpc.CallOption) (*pb.Worker, error) {
	f.workerReads++
	return &pb.Worker{}, f.workerErr
}
func (f *lifecycleFake) RevertActor(_ context.Context, req *pb.RevertActorRequest, _ ...grpc.CallOption) (*pb.RevertActorResponse, error) {
	f.revert = req.Options
	if f.revertErr != nil {
		return nil, f.revertErr
	}
	return &pb.RevertActorResponse{Actor: f.reverted}, nil
}

func switchActor() *pb.Actor {
	return &pb.Actor{
		Metadata:      &pb.ResourceMetadata{Atespace: "space", Name: "actor", Uid: "uid", Version: 6},
		ActorTemplate: &pb.ObjectRef{Atespace: "space", Name: "old"},
		Status: &pb.ActorStatus{State: suspended, Snapshots: []*pb.Snapshot{{Uuid: "snapshot", Generation: 1,
			DurableSnapshot: &pb.SnapshotStorage{State: completed, Object: &pb.ObjectSnapshot{SnapshotUri: "gs://bucket/snapshot"}},
		}}},
	}
}

func liveConfigLease(context.Context) error { return nil }

func TestUpdateActorConfigImage(t *testing.T) {
	ctx := context.Background()
	t.Setenv("SUBSTRATE_IMAGE_VOLUME_SWAP", "")
	client := newClient(nil, "fake") // Any RPC would fail the test while the gate is off.
	if _, err := client.UpdateActorConfigImage(ctx, "space", "actor", "uid", "next", liveConfigLease); !errors.Is(err, ErrImageVolumeSwapDisabled) {
		t.Fatalf("default swap gate = %v", err)
	}
	if _, err := client.CreateActorTemplate(ctx, &pb.ActorTemplate{}); !errors.Is(err, ErrImageVolumeSwapDisabled) {
		t.Fatalf("default template create gate = %v", err)
	}
	t.Setenv("SUBSTRATE_IMAGE_VOLUME_SWAP", "enabled")
	client = newClient(nil, "fake")
	old := &pb.ActorTemplate{
		Metadata: &pb.ResourceMetadata{Atespace: "space", Name: "old", Uid: "old-uid", Version: 1},
		Volumes: []*pb.Volume{{Name: "data", DurableDir: &pb.DurableDirVolumeSource{}},
			{Name: ConfigVolumeName, Image: &pb.ImageVolumeSource{Reference: "old-image"}}},
	}
	old.Volumes[1].Image.ProtoReflect().SetUnknown([]byte{0x10, 0x01})
	next := proto.CloneOf(old)
	next.Metadata.Name, next.Metadata.Uid = "next", "next-uid"
	next.Volumes[1].Image.Reference = "new-image"
	fake := &lifecycleFake{actor: switchActor(), templates: map[string]*pb.ActorTemplate{"old": old, "next": next}}
	client.rpc = fake
	rejectSwap := func(reason string) {
		t.Helper()
		if _, err := client.UpdateActorConfigImage(ctx, "space", "actor", "uid", "next", liveConfigLease); !errors.Is(err, ErrActorPrecondition) || fake.updated != nil {
			t.Fatalf("%s: want precondition error before UpdateActor, got %v", reason, err)
		}
	}
	fake.actor.Metadata.Uid = "replacement-uid"
	rejectSwap("UID mismatch")
	fake.actor.Metadata.Uid = "uid"
	storage := fake.actor.Status.Snapshots[0].DurableSnapshot
	storage.State = pb.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_PENDING
	rejectSwap("pending snapshot")
	storage.State = completed
	next.Volumes[0].Name = "other-data"
	rejectSwap("non-image change")
	next.Volumes[0].Name = "data"
	next.Volumes[1].Image.ProtoReflect().SetUnknown(nil)
	rejectSwap("fork field loss")
	next.Volumes[1].Image.ProtoReflect().SetUnknown(old.Volumes[1].Image.ProtoReflect().GetUnknown())
	same := proto.CloneOf(old)
	same.Metadata.Name = "same"
	fake.templates["same"] = same
	if _, err := client.UpdateActorConfigImage(ctx, "space", "actor", "uid", "same", liveConfigLease); !errors.Is(err, ErrConfigUpdateRejected) || fake.updated != nil {
		t.Fatalf("same template reference = %v, update %v, want ErrConfigUpdateRejected", err, fake.updated)
	}
	result, err := client.UpdateActorConfigImage(ctx, "space", "actor", "uid", "next", liveConfigLease)
	if err != nil || result.UID != "uid" || fake.updated.GetMetadata().GetVersion() != 6 || fake.updated.GetActorTemplate().GetName() != "next" ||
		old.Volumes[1].Image.Reference != "old-image" {
		t.Fatalf("swap = %+v, %v, request: %v", result, err, fake.updated)
	}
	fake.updateErr = status.Error(codes.Unauthenticated, "token unavailable")
	if _, err := client.UpdateActorConfigImage(ctx, "space", "actor", "uid", "next", liveConfigLease); !errors.Is(err, ErrUnauthenticated) ||
		!errors.Is(err, ErrUnavailable) || errors.Is(err, ErrPermissionDenied) || errors.Is(err, ErrConfigUpdateRejected) {
		t.Fatalf("authentication outage classified as an update rejection: %v", err)
	}
	fake.updateErr = status.Error(codes.PermissionDenied, "swap forbidden")
	if _, err := client.UpdateActorConfigImage(ctx, "space", "actor", "uid", "next", liveConfigLease); !errors.Is(err, ErrConfigUpdateRejected) ||
		!errors.Is(err, ErrPermissionDenied) {
		t.Fatalf("permission denial must remain an update rejection: %v", err)
	}
	fake.updateErr = nil
	fake.updated, fake.lastTemplate = nil, ""
	leaseLost := errors.New("lease lost")
	checkLease := func(context.Context) error {
		if fake.lastTemplate == "next" {
			return leaseLost
		}
		return nil
	}
	if _, err := client.UpdateActorConfigImage(ctx, "space", "actor", "uid", "next", checkLease); !errors.Is(err, leaseLost) || fake.updated != nil {
		t.Fatalf("lease lost after template reads: update %v, error %v", fake.updated, err)
	}
}

func TestSuspendActorForConfigSwitch(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	pending, ready := switchActor(), switchActor()
	pending.Status.Snapshots[0].DurableSnapshot.State = pb.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_PENDING
	running := proto.CloneOf(ready)
	running.Status.State = pb.ActorState_ACTOR_STATE_RUNNING
	fake := &lifecycleFake{actor: pending, reads: []*pb.Actor{running, ready}}
	client := &Client{rpc: fake, imageVolumeSwap: true}
	_, snap, err := client.SuspendActorForConfigSwitch(ctx, "space", "actor", "uid", liveConfigLease)
	if err != nil || snap.GetUuid() != "snapshot" || len(fake.reads) != 0 || fake.suspend.GetMode() != pb.DurabilityMode_DURABILITY_MODE_SYNCHRONOUS ||
		fake.suspend.GetUid() != "uid" || fake.suspend.GetVersion() != 6 {
		t.Fatalf("sync suspend = %v, %v, options: %v", snap, err, fake.suspend)
	}
	fake.suspend = nil
	fake.actor = ready
	if _, _, err := client.SuspendActorForConfigSwitch(ctx, "space", "actor", "uid", liveConfigLease); err != nil || fake.suspend != nil {
		t.Fatalf("already suspended issued another suspend: %v", err)
	}
	ready.Status.Snapshots[0].DurableSnapshot.State = pb.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_UNSPECIFIED
	fake.reads = []*pb.Actor{pending}
	if _, _, err := client.SuspendActorForConfigSwitch(ctx, "space", "actor", "uid", liveConfigLease); !errors.Is(err, ErrActorPrecondition) {
		t.Fatalf("snapshot left PENDING without a usable durable copy: %v", err)
	}
	fake.actor = pending
	deadline, stop := context.WithTimeout(context.Background(), 10*time.Millisecond)
	defer stop()
	if got, snap, err := client.SuspendActorForConfigSwitch(deadline, "space", "actor", "uid", liveConfigLease); got != pending ||
		snap.GetUuid() != "snapshot" || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("pending at deadline: actor %v, snapshot %v, error %v", got, snap, err)
	}
	fake.reads = []*pb.Actor{running}
	leaseLost := errors.New("lease lost")
	checkLease := func(context.Context) error {
		if len(fake.reads) == 0 {
			return leaseLost
		}
		return nil
	}
	if _, _, err := client.SuspendActorForConfigSwitch(ctx, "space", "actor", "uid", checkLease); !errors.Is(err, leaseLost) || fake.suspend != nil {
		t.Fatalf("lease lost after actor read: suspend %v, error %v", fake.suspend, err)
	}
}

func TestRevertActorGuard(t *testing.T) {
	actor := switchActor()
	actor.Status.State = pb.ActorState_ACTOR_STATE_CRASHED
	actor.Status.Snapshots = append(actor.Status.Snapshots, &pb.Snapshot{Uuid: "pending", Generation: 2})
	fake := &lifecycleFake{actor: actor, reverted: switchActor()}
	client := &Client{rpc: fake} // Revert is independent of the swap gate.
	guard := RevertGuard{Supported: true, UID: "uid", OriginalWorker: "old-worker", CheckLease: func(context.Context) error { return nil }}
	ctx := context.Background()
	rejectRevert := func(g RevertGuard, want error) {
		t.Helper()
		if _, _, err := client.RevertActor(ctx, "space", "actor", g); !errors.Is(err, want) || fake.revert != nil {
			t.Fatalf("want %v before Revert RPC, got %v", want, err)
		}
	}
	rejectRevert(guard, ErrActorPrecondition) // Original worker still exists.
	fake.workerErr = status.Error(codes.NotFound, "worker gone")
	actor.Status.State = suspended
	rejectRevert(guard, ErrActorPrecondition)
	actor.Status.State = pb.ActorState_ACTOR_STATE_CRASHED
	guard.Supported = false
	rejectRevert(guard, ErrActorPrecondition)
	guard.Supported = true
	leaseLost := errors.New("lease lost")
	badGuard := guard
	badGuard.CheckLease = func(context.Context) error { return leaseLost }
	rejectRevert(badGuard, leaseLost)
	result, snapshot, err := client.RevertActor(ctx, "space", "actor", guard)
	if err != nil || result.UID != "uid" || snapshot != "snapshot" || fake.revert.GetUid() != "uid" || fake.revert.GetVersion() != 6 {
		t.Fatalf("revert = %+v, %q, %v, options: %v", result, snapshot, err, fake.revert)
	}
	fake.revert = nil
	fake.reverted.Status.Snapshots[0].Uuid = "unexpected-snapshot"
	if _, id, err := client.RevertActor(ctx, "space", "actor", guard); !errors.Is(err, ErrRevertResultUnknown) ||
		errors.Is(err, ErrActorPrecondition) || fake.revert == nil || id != "" {
		t.Fatalf("unexpected restored snapshot classified as not executed: %q, %v", id, err)
	}

	// The RPC succeeded but returned an unverifiable actor/snapshot: the
	// outcome is unknown, never a confirmed precondition rejection.
	for name, corrupt := range map[string]func(*pb.Actor){
		"snapshot generation changed": func(a *pb.Actor) { a.Status.Snapshots[0].Generation = 99 },
		"snapshot not completed": func(a *pb.Actor) {
			a.Status.Snapshots[0].DurableSnapshot.State = pb.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_PENDING
		},
		"wrong returned actor state": func(a *pb.Actor) { a.Status.State = pb.ActorState_ACTOR_STATE_RUNNING },
		"wrong returned actor uid":   func(a *pb.Actor) { a.Metadata.Uid = "other-uid" },
	} {
		t.Run(name, func(t *testing.T) {
			fake.revert = nil
			fake.reverted = proto.CloneOf(switchActor())
			corrupt(fake.reverted)
			if _, id, err := client.RevertActor(ctx, "space", "actor", guard); !errors.Is(err, ErrRevertResultUnknown) ||
				errors.Is(err, ErrActorPrecondition) || fake.revert == nil || id != "" {
				t.Fatalf("unverified revert response: id=%q err=%v rpc=%v", id, err, fake.revert)
			}
		})
	}

	fake.reverted = switchActor()
	for name, tc := range map[string]struct {
		rpcErr error
		want   error
	}{
		"deadline exceeded": {status.Error(codes.DeadlineExceeded, "timed out"), ErrUnavailable},
		"unavailable":       {status.Error(codes.Unavailable, "connection dropped"), ErrUnavailable},
		"unknown":           {status.Error(codes.Unknown, "lost"), ErrUnknown},
	} {
		t.Run("rpc "+name, func(t *testing.T) {
			fake.revert, fake.revertErr = nil, tc.rpcErr
			defer func() { fake.revertErr = nil }()
			if _, id, err := client.RevertActor(ctx, "space", "actor", guard); err == nil ||
				errors.Is(err, ErrActorPrecondition) || !errors.Is(err, ErrRevertResultUnknown) ||
				!errors.Is(err, tc.want) || fake.revert == nil || id != "" {
				t.Fatalf("RPC %s classification: id=%q err=%v rpc=%v", name, id, err, fake.revert)
			}
		})
	}
}

func TestRevertStopsAtEachLostLeaseCheck(t *testing.T) {
	for i, stage := range []string{"read Actor", "read worker", "revert"} {
		t.Run(stage, func(t *testing.T) {
			current := switchActor()
			current.Status.State = pb.ActorState_ACTOR_STATE_CRASHED
			fake := &lifecycleFake{actor: current, workerErr: status.Error(codes.NotFound, "worker gone")}
			client := &Client{rpc: fake}
			leaseLost := errors.New("lease lost")
			checks := 0
			guard := RevertGuard{Supported: true, UID: "uid", OriginalWorker: "old-worker", CheckLease: func(context.Context) error {
				checks++
				if checks == i+1 {
					return leaseLost
				}
				return nil
			}}
			if _, _, err := client.RevertActor(context.Background(), "space", "actor", guard); !errors.Is(err, leaseLost) {
				t.Fatalf("RevertActor error = %v, want lost lease", err)
			}
			if fake.actorReads != min(i, 1) || fake.workerReads != max(i-1, 0) || fake.revert != nil {
				t.Fatalf("RPCs after lease loss: actor reads=%d, worker reads=%d, revert=%v", fake.actorReads, fake.workerReads, fake.revert)
			}
		})
	}
}
