package worker

import (
	"context"
	"errors"
	"fmt"

	"github.com/ai-hermes/vela/control-plane/internal/actor"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
)

var errModelSelectionUnsupported = errors.New("model selection not supported")

// resolveSubmissionModel returns the effective model to send on POST /submissions.
// A request without a fixed model never probes capabilities and sends no model.
// A fixed model is sent only when the runtime explicitly declares
// features.modelSelection; callers must treat a missing/false declaration as a
// definitive rejection rather than silently dropping the model. Probe failures
// are transient and returned as ordinary errors.
func resolveSubmissionModel(ctx context.Context, runtime actor.Runtime, request domain.Request) (*domain.ModelRef, error) {
	if request.Model == nil {
		return nil, nil
	}
	provider, ok := runtime.(capabilitiesRuntime)
	if !ok {
		return nil, errModelSelectionUnsupported
	}
	capabilities, err := provider.Capabilities(ctx)
	if err != nil {
		return nil, fmt.Errorf("probe actor model selection capability: %w", err)
	}
	if !capabilities.Features.ModelSelection {
		return nil, errModelSelectionUnsupported
	}
	return request.Model, nil
}
