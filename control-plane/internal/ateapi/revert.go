package ateapi

import (
	"context"
	"fmt"

	pb "github.com/ai-hermes/vela/control-plane/internal/ateapi/ateapipb"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// RevertGuard carries evidence from the caller's failed resume under a recovery
// lease. CheckLease must revalidate the binding, lease owner and fence epoch.
type RevertGuard struct {
	Supported      bool // The deployment is confirmed to support UID/version guards.
	UID            string
	OriginalWorker string
	CheckLease     func(context.Context) error
}

// RevertActor checks the recovery preconditions and returns the snapshot ID for audit.
func (c *Client) RevertActor(ctx context.Context, space, name string, guard RevertGuard) (Actor, string, error) {
	if !guard.Supported || guard.OriginalWorker == "" || guard.CheckLease == nil {
		return Actor{}, "", fmt.Errorf("%w: guarded Revert needs platform support, original worker and recovery lease", ErrActorPrecondition)
	}
	ref := &pb.ObjectRef{Atespace: space, Name: name}
	if err := guard.CheckLease(ctx); err != nil {
		return Actor{}, "", fmt.Errorf("revalidate recovery lease before reading Actor: %w", err)
	}
	current, err := c.readGuardedActor(ctx, ref, guard.UID)
	if err != nil {
		return Actor{}, "", err
	}
	if err := checkActor(current, ref, guard.UID, pb.ActorState_ACTOR_STATE_CRASHED); err != nil {
		return Actor{}, "", err
	}
	snapshot := latestSnapshot(current, true)
	if !usableSnapshot(snapshot) {
		return Actor{}, "", fmt.Errorf("%w: no completed durable snapshot to revert to", ErrActorPrecondition)
	}
	if err := guard.CheckLease(ctx); err != nil {
		return Actor{}, "", fmt.Errorf("revalidate recovery lease before reading original worker: %w", err)
	}
	_, err = c.rpc.GetWorker(ctx, &pb.GetWorkerRequest{Worker: &pb.ObjectRef{Name: guard.OriginalWorker}})
	if err == nil {
		return Actor{}, "", fmt.Errorf("%w: original worker still exists", ErrActorPrecondition)
	}
	if status.Code(err) != codes.NotFound {
		return Actor{}, "", fmt.Errorf("check original worker: %w", mapError(err))
	}
	if err := guard.CheckLease(ctx); err != nil {
		return Actor{}, "", fmt.Errorf("revalidate recovery lease before Revert: %w", err)
	}
	response, err := c.rpc.RevertActor(ctx, &pb.RevertActorRequest{Actor: ref, Options: &pb.RevertActorRequest_Options{
		Uid: guard.UID, Version: current.GetMetadata().GetVersion(),
	}})
	if err != nil {
		return Actor{}, "", mapActorGuardError(err)
	}
	reverted := response.GetActor()
	if err := checkActor(reverted, ref, guard.UID, suspended); err != nil {
		return Actor{}, "", err
	}
	verified := latestSnapshot(reverted, false)
	if !usableSnapshot(verified) || verified.GetUuid() != snapshot.GetUuid() || verified.GetGeneration() != snapshot.GetGeneration() {
		return Actor{}, "", fmt.Errorf("%w: could not verify the restored durable snapshot", ErrActorPrecondition)
	}
	actor, err := actorFromProto(reverted, space, name)
	return actor, verified.GetUuid(), err
}
