package registry

import (
	"context"
	"errors"
	"slices"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/configbundle"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/ai-hermes/vela/control-plane/internal/store"
	"github.com/google/uuid"
)

type Publisher struct {
	Store  *store.Store
	Pusher *Pusher
	// ApprovedSkills lists exact digest-pinned image refs approved for redistribution.
	ApprovedSkills []string
}

func (p *Publisher) ValidateSkills(refs []domain.SkillRef) error {
	for _, ref := range refs {
		if !slices.Contains(p.ApprovedSkills, ref.Image) {
			return domain.ErrSkillInvalidArtifact
		}
	}
	return nil
}

func (p *Publisher) Publish(ctx context.Context, tenant string, canonical []byte, digest string, materialized domain.ConfigMaterialization) (configbundle.Bundle, error) {
	builder := configbundle.Builder{Record: p.Store.RecordConfigBundle}
	bundle, err := builder.Build(ctx, tenant, canonical, digest, materialized)
	if err != nil {
		return bundle, err
	}
	if err := p.Store.SaveConfigLayerSize(ctx, tenant, bundle.ContentKey, bundle.DiffID, bundle.UnpackedBytes); err != nil {
		return bundle, err
	}
	if bundle.Ready {
		return bundle, nil
	}
	const cleanupBudget = 5 * time.Second
	ttl := time.Minute
	if deadline, ok := ctx.Deadline(); ok {
		ttl = time.Until(deadline) + cleanupBudget
	}
	lease, err := p.Store.ClaimConfigBundle(ctx, tenant, bundle.ContentKey, bundle.DiffID, uuid.NewString(), ttl)
	if err != nil {
		return bundle, err
	}
	result, err := p.Pusher.Push(ctx, bundle)
	if err == nil {
		err = p.Store.MarkConfigBundleReady(ctx, lease, result.Repository, result.LayerBlobDigest, result.ManifestDigest, result.SizeBytes)
	}
	if err != nil {
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), cleanupBudget)
		defer cancel()
		var pushErr *PushError
		retryable := !errors.As(err, &pushErr) || pushErr.Kind != PushPermanent
		return bundle, errors.Join(err, p.Store.FailConfigBundle(cleanup, lease, retryable))
	}
	return bundle, nil
}
