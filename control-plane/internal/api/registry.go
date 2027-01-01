package api

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/actor"
	"github.com/ai-hermes/vela/control-plane/internal/audit"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/gin-gonic/gin"
)

func (a API) listAgents(c *gin.Context) {
	agents, err := a.Store.ListAgents(c.Request.Context(), tenant(c))
	if writeRegistryError(c, err) {
		c.JSON(http.StatusOK, gin.H{"agents": agents})
	}
}

func (a API) getAgent(c *gin.Context) {
	id, ok := pathUUID(c, "agentId")
	if !ok {
		return
	}
	agent, err := a.Store.GetAgent(c.Request.Context(), tenant(c), id)
	if writeRegistryError(c, err) {
		c.JSON(http.StatusOK, gin.H{"agent": agent})
	}
}

func (a API) createTenant(c *gin.Context) {
	var input struct {
		ID string `json:"id"`
	}
	if decode(c, &input) != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid JSON"})
		return
	}
	input.ID = strings.TrimSpace(input.ID)
	err := a.Store.CreateTenant(c.Request.Context(), input.ID)
	if ok := writeRegistryError(c, err); ok {
		audit.Log(a.logger(), "tenant.create", audit.ResultSuccess, "tenant_id", input.ID)
		c.JSON(http.StatusCreated, gin.H{"id": input.ID})
	} else {
		audit.Log(a.logger(), "tenant.create", audit.ResultFailure, "tenant_id", input.ID, "error", audit.Error(err))
	}
}

func (a API) listTenants(c *gin.Context) {
	tenants, err := a.Store.ListTenants(c.Request.Context())
	if writeRegistryError(c, err) {
		c.JSON(http.StatusOK, gin.H{"tenants": tenants})
	}
}

func (a API) listAPIKeys(c *gin.Context) {
	tenantID := c.Param("tenantId")
	if _, err := a.Store.GetTenant(c.Request.Context(), tenantID); !writeRegistryError(c, err) {
		return
	}
	keys, err := a.Store.ListAPIKeys(c.Request.Context(), tenantID)
	if writeRegistryError(c, err) {
		c.JSON(http.StatusOK, gin.H{"keys": keys})
	}
}

func (a API) issueKey(c *gin.Context) {
	tenantID := c.Param("tenantId")
	key, err := a.Store.IssueKey(c.Request.Context(), tenantID)
	if ok := writeRegistryError(c, err); ok {
		audit.Log(a.logger(), "api_key.issue", audit.ResultSuccess, "tenant_id", tenantID, "key_id", key.ID.String())
		c.JSON(http.StatusCreated, key)
	} else {
		audit.Log(a.logger(), "api_key.issue", audit.ResultFailure, "tenant_id", tenantID, "error", audit.Error(err))
	}
}

func (a API) revokeKey(c *gin.Context) {
	tenantID := c.Param("tenantId")
	id, ok := pathUUID(c, "keyId")
	if !ok {
		audit.Log(a.logger(), "api_key.revoke", audit.ResultFailure, "tenant_id", tenantID)
		return
	}
	err := a.Store.RevokeKey(c.Request.Context(), tenantID, id)
	if ok := writeRegistryError(c, err); ok {
		audit.Log(a.logger(), "api_key.revoke", audit.ResultSuccess, "tenant_id", tenantID, "key_id", id.String())
		c.Status(http.StatusNoContent)
	} else {
		audit.Log(a.logger(), "api_key.revoke", audit.ResultFailure, "tenant_id", tenantID, "key_id", id.String(), "error", audit.Error(err))
	}
}

func (a API) registerAgent(c *gin.Context) {
	tenantID := c.Param("tenantId")
	var input domain.Registration
	if decode(c, &input) != nil || strings.TrimSpace(input.Name) == "" || len(input.Name) > 200 {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid registration"})
		return
	}
	if input.IsolationPolicy == "" {
		input.IsolationPolicy = "shared"
	}
	if input.IsolationPolicy != "shared" && input.IsolationPolicy != "dedicated" {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid isolationPolicy"})
		return
	}
	if input.ConfigSwitchOptIn && input.IsolationPolicy != "shared" {
		c.JSON(http.StatusBadRequest, gin.H{"error": "configSwitchOptIn requires shared isolationPolicy"})
		return
	}
	input.HarnessAdapter = domain.NormalizeHarnessAdapter(input.HarnessAdapter)
	if !domain.ValidHarnessAdapterName(input.HarnessAdapter) {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid harnessAdapter"})
		return
	}
	actorName := input.ActorName
	if actorName == "" {
		actorName = input.Name
	}
	if a.Prober == nil {
		audit.Log(a.logger(), "agent.register", audit.ResultFailure,
			"tenant_id", tenantID, "actor_name", actorName, "isolation_policy", input.IsolationPolicy,
			"error", "registration probe is unavailable")
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "registration probe is unavailable"})
		return
	}
	ctx, cancel := context.WithTimeout(c.Request.Context(), 30*time.Second)
	defer cancel()
	binding, err := a.Prober.Probe(ctx, input)
	if !writeRegistryError(c, err) {
		audit.Log(a.logger(), "agent.register", audit.ResultFailure,
			"tenant_id", tenantID, "actor_name", actorName, "isolation_policy", input.IsolationPolicy,
			"error", audit.Error(err))
		return
	}
	result, err := a.Store.RegisterAgent(ctx, tenantID, input, binding)
	if ok := writeRegistryError(c, err); ok {
		audit.Log(a.logger(), "agent.register", audit.ResultSuccess,
			"tenant_id", tenantID, "agent_id", result.Agent.ID.String(), "actor_name", actorName,
			"isolation_policy", result.Agent.IsolationPolicy)
		c.JSON(http.StatusCreated, result)
	} else {
		audit.Log(a.logger(), "agent.register", audit.ResultFailure,
			"tenant_id", tenantID, "actor_name", actorName, "isolation_policy", input.IsolationPolicy,
			"error", audit.Error(err))
	}
}

func (a API) listRegisteredAgents(c *gin.Context) {
	tenantID := c.Param("tenantId")
	agents, err := a.Store.ListAgents(c.Request.Context(), tenantID)
	if !writeRegistryError(c, err) {
		return
	}
	result := make([]domain.RegisteredAgent, 0, len(agents))
	for _, agent := range agents {
		binding, err := a.Store.GetAgentBinding(c.Request.Context(), tenantID, agent.ID)
		if !writeRegistryError(c, err) {
			return
		}
		result = append(result, domain.RegisteredAgent{Agent: agent, Binding: binding})
	}
	c.JSON(http.StatusOK, gin.H{"agents": result})
}

func (a API) setAgentEnabled(c *gin.Context) {
	id, ok := pathUUID(c, "agentId")
	if !ok {
		return
	}
	body, err := io.ReadAll(c.Request.Body)
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid JSON"})
		return
	}
	var raw map[string]json.RawMessage
	if err := json.Unmarshal(body, &raw); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid JSON"})
		return
	}
	if _, present := raw["isolationPolicy"]; present {
		c.JSON(http.StatusConflict, gin.H{"error": "isolationPolicy is immutable after registration"})
		return
	}
	if _, present := raw["harnessAdapter"]; present {
		c.JSON(http.StatusConflict, gin.H{"error": "harnessAdapter is immutable after registration"})
		return
	}
	var input struct {
		Enabled *bool `json:"enabled"`
	}
	decoder := json.NewDecoder(bytes.NewReader(body))
	decoder.DisallowUnknownFields()
	if decoder.Decode(&input) != nil || decoder.Decode(new(any)) != io.EOF || input.Enabled == nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "only enabled is accepted and required"})
		return
	}
	tenantID := c.Param("tenantId")
	agent, err := a.Store.SetAgentEnabled(c.Request.Context(), tenantID, id, *input.Enabled)
	event := "agent.disable"
	if *input.Enabled {
		event = "agent.enable"
	}
	if ok := writeRegistryError(c, err); ok {
		audit.Log(a.logger(), event, audit.ResultSuccess, "tenant_id", tenantID, "agent_id", id.String())
		c.JSON(http.StatusOK, gin.H{"agent": agent})
	} else {
		audit.Log(a.logger(), event, audit.ResultFailure, "tenant_id", tenantID, "agent_id", id.String(), "error", audit.Error(err))
	}
}

func (a API) listAggregateBindings(c *gin.Context) {
	id, ok := pathUUID(c, "agentId")
	if !ok {
		return
	}
	tenantID := c.Param("tenantId")
	if _, err := a.Store.GetAgent(c.Request.Context(), tenantID, id); !writeRegistryError(c, err) {
		return
	}
	bindings, err := a.Store.ListAggregateBindings(c.Request.Context(), tenantID, id)
	if writeRegistryError(c, err) {
		c.JSON(http.StatusOK, gin.H{"aggregateBindings": bindings})
	}
}

func (a API) retireAggregateBinding(c *gin.Context) {
	aggregateID := c.Param("aggregateId")
	if _, ok := parseAggregateID(&aggregateID); !ok {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid aggregateId"})
		return
	}
	agentID, ok := pathUUID(c, "agentId")
	if !ok {
		return
	}
	if a.Provisioner == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "operation unavailable"})
		return
	}
	view, err := a.Provisioner.RetireAggregate(c.Request.Context(), c.Param("tenantId"), agentID, aggregateID)
	if !a.writeAggregateAdminResult(c, err) {
		return
	}
	c.JSON(http.StatusOK, gin.H{"aggregateBinding": view})
}

func (a API) resetAggregateBinding(c *gin.Context) {
	aggregateID := c.Param("aggregateId")
	if _, ok := parseAggregateID(&aggregateID); !ok {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid aggregateId"})
		return
	}
	agentID, ok := pathUUID(c, "agentId")
	if !ok {
		return
	}
	if a.Provisioner == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "operation unavailable"})
		return
	}
	view, err := a.Provisioner.ResetAggregate(c.Request.Context(), c.Param("tenantId"), agentID, aggregateID)
	if !a.writeAggregateAdminResult(c, err) {
		return
	}
	c.JSON(http.StatusOK, gin.H{"aggregateBinding": view})
}

func (a API) suspendAggregateBinding(c *gin.Context) {
	aggregateID := c.Param("aggregateId")
	if _, ok := parseAggregateID(&aggregateID); !ok {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid aggregateId"})
		return
	}
	agentID, ok := pathUUID(c, "agentId")
	if !ok {
		return
	}
	if a.Provisioner == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "operation unavailable"})
		return
	}
	tenantID := c.Param("tenantId")
	if err := a.Provisioner.SuspendAggregate(c.Request.Context(), tenantID, agentID, aggregateID); !a.writeAggregateAdminResult(c, err) {
		return
	}
	view, err := a.Store.GetAggregateBindingView(c.Request.Context(), tenantID, agentID, aggregateID)
	if !writeRegistryError(c, err) {
		return
	}
	c.JSON(http.StatusOK, gin.H{"aggregateBinding": view})
}

func (a API) resumeAggregateBinding(c *gin.Context) {
	aggregateID := c.Param("aggregateId")
	if _, ok := parseAggregateID(&aggregateID); !ok {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid aggregateId"})
		return
	}
	agentID, ok := pathUUID(c, "agentId")
	if !ok {
		return
	}
	if a.Provisioner == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "operation unavailable"})
		return
	}
	tenantID := c.Param("tenantId")
	view, err := a.Store.GetAggregateBindingView(c.Request.Context(), tenantID, agentID, aggregateID)
	if !writeRegistryError(c, err) {
		return
	}
	switch view.State {
	case "active":
		c.JSON(http.StatusOK, gin.H{"aggregateBinding": view})
		return
	case "suspended":
		err := a.Provisioner.ResumeAggregate(c.Request.Context(), tenantID, agentID, aggregateID)
		if errors.Is(err, domain.ErrAggregateConfigSwitching) {
			err = domain.ErrAggregateNotSuspended
		}
		if !a.writeAggregateAdminResult(c, err) {
			return
		}
		view, err = a.Store.GetAggregateBindingView(c.Request.Context(), tenantID, agentID, aggregateID)
		if !writeRegistryError(c, err) {
			return
		}
		c.JSON(http.StatusOK, gin.H{"aggregateBinding": view})
	default:
		c.JSON(http.StatusConflict, gin.H{"error": domain.ErrAggregateNotSuspended.Error()})
	}
}

func (a API) writeAggregateAdminResult(c *gin.Context, err error) bool {
	if err == nil {
		return true
	}
	switch {
	case errors.Is(err, domain.ErrAggregateInFlight):
		c.JSON(http.StatusConflict, gin.H{"error": domain.ErrAggregateInFlight.Error()})
	case errors.Is(err, domain.ErrAggregateNotActive):
		c.JSON(http.StatusConflict, gin.H{"error": domain.ErrAggregateNotActive.Error()})
	case errors.Is(err, domain.ErrAggregateNotSuspended):
		c.JSON(http.StatusConflict, gin.H{"error": domain.ErrAggregateNotSuspended.Error()})
	case errors.Is(err, domain.ErrAggregateStateChanged):
		c.JSON(http.StatusConflict, gin.H{"error": domain.ErrAggregateStateChanged.Error()})
	case errors.Is(err, actor.ErrActorBusy):
		c.JSON(http.StatusConflict, gin.H{"error": "actor is busy"})
	default:
		return writeRegistryError(c, err)
	}
	return false
}
