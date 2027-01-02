package worker

import (
	"context"
	"errors"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/actor"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/ai-hermes/vela/control-plane/internal/store"
	"github.com/jackc/pgx/v5"
)

type DrainRPC struct {
	Context context.Context
	store   *store.Store
	claim   store.DrainClaim
	cancel  context.CancelFunc
}

func BeginDrainRPC(ctx context.Context, persistence any, request domain.Request) (DrainRPC, error) {
	s, ok := persistence.(*store.Store)
	if !ok {
		return DrainRPC{Context: ctx}, nil
	}
	const ttl = time.Minute
	work, cancel := context.WithTimeout(ctx, ttl-time.Second)
	claim, err := s.ClaimConfigDrain(work, request, ttl)
	if err != nil {
		cancel()
		if errors.Is(err, pgx.ErrNoRows) {
			err = domain.ErrAggregateConfigSwitching
		}
		return DrainRPC{Context: ctx}, err
	}
	return DrainRPC{Context: work, store: s, claim: claim, cancel: cancel}, nil
}

func beginSharedConfigRPC(ctx context.Context, s *store.Store, r domain.Request,
	b domain.Binding, submissionID int64, version string) (DrainRPC, error) {
	const ttl = time.Minute
	work, cancel := context.WithTimeout(ctx, ttl-time.Second)
	claim, err := s.ClaimSharedConfigRPC(work, r, b, submissionID, version, ttl)
	if err != nil {
		cancel()
		if errors.Is(err, store.ErrSharedConfigNotOptedIn) {
			return DrainRPC{Context: ctx}, nil
		}
		return DrainRPC{Context: ctx}, err
	}
	return DrainRPC{Context: work, store: s, claim: claim, cancel: cancel}, nil
}

func (op DrainRPC) Switching() bool { return op.claim.Switching }

func (op DrainRPC) Check() error {
	if op.store == nil {
		return nil
	}
	valid, err := op.store.CheckConfigDrain(op.Context, op.claim)
	if err == nil && !valid {
		return domain.ErrAggregateConfigSwitching
	}
	return err
}

func (op DrainRPC) Ready(runtime actor.Runtime) error {
	if err := op.Check(); err != nil {
		return err
	}
	if !op.Switching() {
		return runtime.Ready(op.Context)
	}
	if client, ok := runtime.(interface{ ReadyWithoutWake(context.Context) error }); ok {
		if err := client.ReadyWithoutWake(op.Context); err != nil {
			return errors.Join(domain.ErrAggregateConfigSwitching, err)
		}
		return nil
	}
	return domain.ErrAggregateConfigSwitching
}

func (op DrainRPC) Close() {
	if op.cancel != nil {
		op.cancel()
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(op.Context), time.Second)
		defer cancel()
		op.store.ReleaseConfigDrain(cleanup, op.claim)
	}
}
