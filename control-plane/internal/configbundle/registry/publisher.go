package registry

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/configbundle"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/ai-hermes/vela/control-plane/internal/skills"
	"github.com/ai-hermes/vela/control-plane/internal/store"
	"github.com/google/uuid"
)

type Publisher struct {
	Store  *store.Store
	Pusher *Pusher
	// ApprovedSkills lists exact digest-pinned image refs approved for redistribution.
	ApprovedSkills []string
	// EnforceSkillLicense activates the B.2 redistribution policy. It stays off
	// by default until legacy ready-layer grandfathering lands.
	EnforceSkillLicense      bool
	TrustedSkillRepositories []string
}

// SkillAuthorization binds verified license decisions to the exact skill refs
// that were checked. Its fields are private so only AuthorizeSkills can create
// one, and Publish rejects a missing or mismatched authorization when
// enforcement is enabled.
type SkillAuthorization struct {
	enforced  bool
	refs      []domain.SkillRef
	decisions []skills.LicenseDecision
}

func (p *Publisher) EnforcesSkillLicense() bool { return p.EnforceSkillLicense }

func (p *Publisher) ValidateSkills(refs []domain.SkillRef) error {
	for _, ref := range refs {
		if !slices.Contains(p.ApprovedSkills, ref.Image) {
			return domain.ErrSkillInvalidArtifact
		}
	}
	return nil
}

// AuthorizeSkills re-reads and verifies each selected skill manifest against
// the publisher's current policy. An empty authorization is returned only
// when enforcement is disabled (legacy exact-approval validation still runs).
func (p *Publisher) AuthorizeSkills(ctx context.Context, materializer *skills.Materializer, refs []domain.SkillRef) (SkillAuthorization, error) {
	if !p.EnforceSkillLicense {
		return SkillAuthorization{}, p.ValidateSkills(refs)
	}
	policy := skills.SkillLicensePolicy{
		TrustedRepositories: append([]string(nil), p.TrustedSkillRepositories...),
		ApprovedSkills:      append([]string(nil), p.ApprovedSkills...),
	}
	authorization := SkillAuthorization{
		enforced:  true,
		refs:      append([]domain.SkillRef(nil), refs...),
		decisions: make([]skills.LicenseDecision, 0, len(refs)),
	}
	if len(refs) == 0 {
		return authorization, nil
	}
	if materializer == nil {
		return SkillAuthorization{}, errors.New("skill materializer is unavailable")
	}
	for _, ref := range refs {
		evidence, err := materializer.ReadSkillLicense(ctx, ref)
		if err != nil {
			return SkillAuthorization{}, err
		}
		decision := policy.Decide(evidence)
		if !decision.Allowed() {
			return SkillAuthorization{}, fmt.Errorf("%w: skill license policy denied (%s)", domain.ErrSkillInvalidArtifact, decision.Reason)
		}
		authorization.decisions = append(authorization.decisions, decision)
	}
	return authorization, nil
}

func (p *Publisher) verifyAuthorization(canonical []byte, digest string, authorization SkillAuthorization) error {
	if !authorization.enforced || len(authorization.refs) != len(authorization.decisions) {
		return fmt.Errorf("%w: skill authorization is required", domain.ErrSkillInvalidArtifact)
	}
	config, err := domain.VerifyAgentConfigSnapshot(canonical, digest)
	if err != nil {
		return fmt.Errorf("verify saved config revision: %w", err)
	}
	if len(config.Skills) != len(authorization.refs) {
		return fmt.Errorf("%w: skill authorization does not match revision", domain.ErrSkillInvalidArtifact)
	}
	for i, ref := range config.Skills {
		decision := authorization.decisions[i]
		if authorization.refs[i] != ref || decision.Image != ref.Image || decision.LeafDigest == "" || !decision.Allowed() {
			return fmt.Errorf("%w: skill authorization does not match revision", domain.ErrSkillInvalidArtifact)
		}
	}
	return nil
}

func (p *Publisher) Publish(ctx context.Context, tenant string, canonical []byte, digest string, materialized domain.ConfigMaterialization, authorization ...SkillAuthorization) (configbundle.Bundle, error) {
	if p.EnforceSkillLicense {
		if len(authorization) != 1 {
			return configbundle.Bundle{}, fmt.Errorf("%w: skill authorization is required", domain.ErrSkillInvalidArtifact)
		}
		if err := p.verifyAuthorization(canonical, digest, authorization[0]); err != nil {
			return configbundle.Bundle{}, err
		}
	}
	if p.Pusher == nil {
		return configbundle.Bundle{}, &PushError{Kind: PushPermanent, step: "publisher configuration"}
	}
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
