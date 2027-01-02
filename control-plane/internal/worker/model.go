package worker

import (
	"context"

	"github.com/ai-hermes/vela/control-plane/internal/actor"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
)

// submissionModel returns the effective model to send on POST /submissions.
// Model selection is strictly gated on the runtime declaring the capability;
// otherwise the field is never placed on the wire.
func submissionModel(ctx context.Context, runtime actor.Runtime, request domain.Request) *domain.ModelRef {
	if request.Model == nil {
		return nil
	}
	provider, ok := runtime.(capabilitiesRuntime)
	if !ok {
		return nil
	}
	capabilities, err := provider.Capabilities(ctx)
	if err != nil || !capabilities.Features.ModelSelection {
		return nil
	}
	return request.Model
}
