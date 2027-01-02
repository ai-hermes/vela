package api

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"

	"github.com/ai-hermes/vela/control-plane/internal/actor"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

type capabilitiesRuntime interface {
	Capabilities(context.Context) (actor.Capabilities, error)
}

type agentRuntimeBindingStore interface {
	GetAgentRuntimeBinding(context.Context, string, uuid.UUID) (domain.Binding, error)
}

type bindingGetter interface {
	GetBinding(context.Context, uuid.UUID) (domain.Binding, error)
}

type replayLookupStore interface {
	LookupRequestForReplay(context.Context, string, uuid.UUID, string) (domain.Request, bool, error)
}

type agentModelsResponse struct {
	Selectable bool              `json:"selectable"`
	Models     []domain.ModelRef `json:"models"`
	Default    *domain.ModelRef  `json:"default"`
}

func parseRequestModelInput(raw json.RawMessage) (*domain.ModelRef, bool) {
	if len(bytes.TrimSpace(raw)) == 0 {
		return nil, false
	}
	model, err := domain.ParseModelRef(raw)
	if err != nil {
		return nil, true
	}
	return &model, false
}

type activeModelRevisionStore interface {
	GetActiveConfigRevision(context.Context, string, uuid.UUID) (domain.ConfigRevision, error)
}

// activeModelParams reads model selection settings from the Agent's active
// revision. A missing active revision or pre-feature revision means feature off.
func (a API) activeModelParams(ctx context.Context, tenantID string, agentID uuid.UUID) (domain.ModelParams, error) {
	revisions, ok := a.Store.(activeModelRevisionStore)
	if !ok {
		return domain.ModelParams{}, nil
	}
	revision, err := revisions.GetActiveConfigRevision(ctx, tenantID, agentID)
	if errors.Is(err, pgx.ErrNoRows) {
		return domain.ModelParams{}, nil
	}
	if err != nil {
		return domain.ModelParams{}, err
	}
	return domain.ModelParamsFromConfig(revision.Config), nil
}

func (a API) agentRuntimeBinding(ctx context.Context, tenantID string, agentID uuid.UUID) (domain.Binding, error) {
	if stores, ok := a.Store.(agentRuntimeBindingStore); ok {
		return stores.GetAgentRuntimeBinding(ctx, tenantID, agentID)
	}
	return a.Store.GetAgentBinding(ctx, tenantID, agentID)
}

func (a API) bindingByID(ctx context.Context, id uuid.UUID) (domain.Binding, bool) {
	store, ok := a.Store.(bindingGetter)
	if !ok {
		return domain.Binding{}, false
	}
	binding, err := store.GetBinding(ctx, id)
	if err != nil {
		return domain.Binding{}, false
	}
	return binding, true
}

// bindingSupportsModelSelection probes the pinned runtime's declared
// features.modelSelection without waking a harness. Unavailable, unprobed or
// malformed capabilities are treated as unsupported.
func (a API) bindingSupportsModelSelection(ctx context.Context, binding domain.Binding) bool {
	if a.Resolver == nil {
		return false
	}
	runtime, err := a.Resolver.Resolve(ctx, domain.Request{
		TenantID: binding.TenantID, AgentID: binding.AgentID,
		BindingID: binding.ID, HarnessID: binding.HarnessID,
	})
	if err != nil {
		return false
	}
	provider, ok := runtime.(capabilitiesRuntime)
	if !ok {
		return false
	}
	capabilities, err := provider.Capabilities(ctx)
	if err != nil {
		return false
	}
	return capabilities.Features.ModelSelection
}

// effectiveRequestModel validates and resolves the model persisted on a new
// request. The second return value is an API error message when admission must fail.
func (a API) effectiveRequestModel(ctx context.Context, binding *domain.Binding, explicit *domain.ModelRef, params domain.ModelParams) (*domain.ModelRef, string) {
	if explicit != nil {
		if !params.Contains(*explicit) {
			return nil, "model not allowed"
		}
		if binding == nil || !a.bindingSupportsModelSelection(ctx, *binding) {
			return nil, "model selection not supported"
		}
		value := *explicit
		return &value, ""
	}
	if params.DefaultModel == nil {
		return nil, ""
	}
	if binding == nil || !a.bindingSupportsModelSelection(ctx, *binding) {
		return nil, ""
	}
	value := *params.DefaultModel
	return &value, ""
}

func (a API) getAgentModels(c *gin.Context) {
	agentID, ok := pathUUID(c, "agentId")
	if !ok {
		return
	}
	agent, err := a.Store.GetAgent(c.Request.Context(), tenant(c), agentID)
	if !writeRegistryError(c, err) {
		return
	}
	params, err := a.activeModelParams(c.Request.Context(), tenant(c), agent.ID)
	if err != nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "models are unavailable"})
		return
	}
	empty := agentModelsResponse{Selectable: false, Models: []domain.ModelRef{}, Default: nil}
	if !params.Enabled() {
		c.JSON(http.StatusOK, empty)
		return
	}
	binding, err := a.agentRuntimeBinding(c.Request.Context(), tenant(c), agent.ID)
	if err != nil || !a.bindingSupportsModelSelection(c.Request.Context(), binding) {
		c.JSON(http.StatusOK, empty)
		return
	}
	models := append([]domain.ModelRef(nil), params.AllowedModels...)
	c.JSON(http.StatusOK, agentModelsResponse{
		Selectable: true,
		Models:     models,
		Default:    params.DefaultModel,
	})
}
